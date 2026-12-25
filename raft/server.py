from aiohttp import web

from .config import Config
from .node import RaftNode
from .rpc_client import RpcClient
from .rpc_server import build_rpc_app
from .client_api import build_client_app  # , add_forwarded_routes - пересылка не используется
from .kv import KeyValueStore


class NodeServer:
    """Собирает ноду целиком: RaftNode + RPC-клиент + RPC-сервер + клиентский API."""

    def __init__(self, config: Config):
        self.config = config
        self.store = KeyValueStore()
        self.node = RaftNode(config, state_machine=self.store)
        self.rpc_client = RpcClient(timeout=config.rpc_timeout)
        self.node.rpc_client = self.rpc_client
        self._runners: list[web.AppRunner] = []

    async def start(self) -> None:
        await self.rpc_client.start()

        # Сервера поднимаем до старта таймеров, чтобы нода сразу могла отвечать
        # RPC-сервер (межнодовые вызовы) на основном порту
        rpc_app = build_rpc_app(self.node)
        # Маршруты для пересылки клиентских запросов лидеру не используются: фолловер отвечает 307
        # add_forwarded_routes(rpc_app, self.node)
        await self._serve(rpc_app, self.config.port, access_log=False)
        # Клиентский REST API (query, log, status) на отдельном порту
        await self._serve(build_client_app(self.node), self.config.api_port)

        await self.node.start()

    async def stop(self) -> None:
        # Сначала перестаём принимать RPC, иначе входящий heartbeat может перезапустить таймер уже остановленной ноды
        for runner in self._runners:
            await runner.cleanup()
        self._runners.clear()
        await self.node.stop()
        await self.rpc_client.stop()

    async def _serve(self, app: web.Application, port: int, access_log: bool = True) -> None:
        # Межнодовые RPC не логируем: heartbeat'ы забили бы лог
        kwargs = {"access_log_format": '%a "%r" %s %Tfs'} if access_log else {"access_log": None}
        runner = web.AppRunner(app, **kwargs)
        await runner.setup()
        self._runners.append(runner)
        await web.TCPSite(runner, self.config.host, port).start()
