from aiohttp import web
from aiohttp.web_log import AccessLogger

from .config import Config
from .node import RaftNode
from .rpc_client import RpcClient
from .rpc_server import add_rpc_routes, build_rpc_app
from .client_api import build_client_app
from .kv import KeyValueStore


class _ClientAccessLogger(AccessLogger):
    """Не логирует межнодовые RPC: heartbeat'ы забили бы лог."""

    def log(self, request, response, time) -> None:
        if not request.path.startswith("/raft/"):
            super().log(request, response, time)


class NodeServer:
    """Собирает ноду целиком: RaftNode + RPC-клиент + RPC-сервер + клиентский API."""

    def __init__(self, config: Config):
        self.config = config
        self.store = KeyValueStore()
        self.node = RaftNode(config, state_machine=self.store)
        self.rpc_client = RpcClient(timeout=config.rpc_timeout,
                                    connection_lifetime=config.rpc_connection_lifetime)
        self.node.rpc_client = self.rpc_client
        self._runners: list[web.AppRunner] = []

    async def start(self) -> None:
        await self.rpc_client.start()

        # Сервера поднимаем до старта таймеров, чтобы нода сразу могла отвечать
        client_app = build_client_app(self.node)
        if self.config.api_port == self.config.port:
            # Один порт на всё: межнодовые RPC (/raft/*) и клиентский REST API в одном приложении
            add_rpc_routes(client_app, self.node)
        else:
            # RPC-сервер (межнодовые вызовы) на основном порту, клиентский API - на отдельном
            await self._serve(build_rpc_app(self.node), self.config.port)
        await self._serve(client_app, self.config.api_port)

        await self.node.start()

    async def stop(self) -> None:
        # Сначала перестаём принимать RPC, иначе входящий heartbeat может перезапустить таймер уже остановленной ноды
        for runner in self._runners:
            await runner.cleanup()
        self._runners.clear()
        await self.node.stop()
        await self.rpc_client.stop()

    async def _serve(self, app: web.Application, port: int) -> None:
        runner = web.AppRunner(app, access_log_class=_ClientAccessLogger,
                               access_log_format='%a "%r" %s %Tfs')
        await runner.setup()
        self._runners.append(runner)
        await web.TCPSite(runner, self.config.host, port).start()
