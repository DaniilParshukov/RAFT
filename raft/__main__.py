import asyncio
import logging
import time

from .config import Config
from .server import NodeServer


async def main() -> None:
    logging.Formatter.converter = time.gmtime  # UTC, как в отчётах стенда
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s.%(msecs)03dZ [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )
    logging.getLogger("aiohttp.access").setLevel(logging.INFO)  # запросы клиентского API

    config = Config.from_env()
    server = NodeServer(config)
    await server.start()

    print(f"Node {config.node_id} listening on {config.host}:{config.port}")
    print(f"Client API on http://{config.host}:{config.api_port} (/query, /log, /status)")

    try:
        await asyncio.Event().wait()
    finally:
        await server.stop()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
