import aiohttp
import asyncio
import json
import logging
import time
import zlib

log = logging.getLogger(__name__)

# Крупным запросам нужно время на передачу: к timeout добавляется размер / эта скорость
# (медленный Wi-Fi). Если дать меньше, передача обрывается и начинается заново, забивая канал
# Если пир пропал, лидер прервёт передачу раньше (RaftNode._send_append_entries)
MIN_BYTES_PER_SECOND = 32 * 1024
# С какого размера (байт) сжимать запрос
COMPRESS_FROM = 64 * 1024
SLOW_REPLY = 0.3  # секунд; более долгие ответы на мелкие запросы попадают в журнал
COMPRESS_LEVEL = 2  # уровень 1 в новых версиях zlib почти не сжимает случайный текст


class RpcClient:
    def __init__(self, timeout: float = 0.100, connection_lifetime: float | None = None):
        self.timeout = timeout
        self.connection_lifetime = connection_lifetime
        self._silent: dict[str, list] = {}  # адрес пира -> [когда перестал отвечать, неудачных запросов]
        self._slow_logged: dict[str, float] = {}
        self._refresh_at: dict[str, float] = {}  # адрес пира -> когда закрыть соединение
        self._session: aiohttp.ClientSession | None = None

    async def start(self):
        self._session = aiohttp.ClientSession(
            timeout=aiohttp.ClientTimeout(total=self.timeout)
        )

    async def stop(self):
        if self._session:
            await self._session.close()

    async def request_vote(self, peer_url: str, payload: dict) -> dict | None:
        return await self._post(f"{peer_url}/raft/request_vote", payload)

    async def append_entries(self, peer_url: str, payload: dict, timeout: float | None = None) -> dict | None:
        return await self._post(f"{peer_url}/raft/append_entries", payload, timeout)

    def _refresh_due(self, url: str) -> bool:
        if self.connection_lifetime is None:
            return False
        peer, now = url.partition("/raft/")[0], time.monotonic()
        if now < self._refresh_at.setdefault(peer, now + self.connection_lifetime):
            return False
        self._refresh_at[peer] = now + self.connection_lifetime
        return True

    async def _post(self, url: str, payload: dict, timeout: float | None = None) -> dict | None:
        started, raw, data = time.monotonic(), 0, b""
        try:
            data = json.dumps(payload).encode()
            raw = len(data)
            headers = {"Content-Type": "application/json"}
            if len(data) >= COMPRESS_FROM:
                # В потоке: сжатие десятка мегабайт остановило бы heartbeat'ы на сотни миллисекунд
                data = await asyncio.to_thread(zlib.compress, data, COMPRESS_LEVEL)
                headers["Content-Encoding"] = "deflate"  # aiohttp на приёме распакует сам
            if self._refresh_due(url):
                headers["Connection"] = "close"  # закроется после ответа, следующий запрос откроет новое
            total = (self.timeout if timeout is None else timeout) + len(data) / MIN_BYTES_PER_SECOND
            async with self._session.post(url, data=data, headers=headers,
                                          timeout=aiohttp.ClientTimeout(total=total)) as resp:
                if resp.status != 200:
                    log.warning("RPC %s returned %d", url, resp.status)
                    return None
                result = await resp.json()
            self._log_result(url, started, raw, len(data), None)
            return result
        except asyncio.CancelledError:
            if raw >= COMPRESS_FROM:
                self._log_large(url, started, raw, len(data), "cancelled")
            raise
        except Exception as e:
            self._log_result(url, started, raw, len(data), type(e).__name__)
            return None

    # ---------- Журнал сети: строки со словом NET ----------

    def _log_result(self, url: str, started: float, raw: int, sent: int, error: str | None) -> None:
        now = time.monotonic()
        peer = url.partition("/raft/")[0]
        if raw >= COMPRESS_FROM:
            self._log_large(url, started, raw, sent, error)
        if error is not None:
            silent = self._silent.get(peer)
            if silent is None:
                self._silent[peer] = [started, 1]
                log.warning("NET %s: no reply, %s after %.0f ms", url, error, (now - started) * 1000)
            else:
                silent[1] += 1
            return
        if (silent := self._silent.pop(peer, None)) is not None:
            log.info("NET %s: replies again after %.1fs, %d requests failed", peer, now - silent[0], silent[1])
        if raw < COMPRESS_FROM and now - started >= SLOW_REPLY and now - self._slow_logged.get(peer, 0.0) >= 1.0:
            self._slow_logged[peer] = now  # не чаще раза в секунду на пира
            log.info("NET %s: slow reply, %.0f ms", url, (now - started) * 1000)

    def _log_large(self, url: str, started: float, raw: int, sent: int, error: str | None) -> None:
        seconds = max(time.monotonic() - started, 1e-6)
        log.info("NET large send to %s: %d bytes (%d compressed) in %.2fs, %s", url, raw, sent, seconds,
                 error or f"{sent / seconds / 1e6:.2f} MB/s")
