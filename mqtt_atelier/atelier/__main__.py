"""Run MQTT Atelier as a standalone server or a Home Assistant add-on."""

from __future__ import annotations

import asyncio
import logging
import os
import signal
from pathlib import Path

from aiohttp import web

from .events import EventHub
from .ha import HomeAssistant
from .mqtt_service import MQTTService
from .server import create_app
from .store import Store


async def run() -> None:
    loop = asyncio.get_running_loop()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    log = logging.getLogger("mqtt_atelier")
    data_dir = Path(os.environ.get("ATELIER_DATA_DIR") or ("/data" if Path("/data").is_dir() else Path.cwd() / "data"))
    data_dir.mkdir(parents=True, exist_ok=True)
    store = Store(data_dir / "state.json")
    option_path = Path(os.environ.get("ATELIER_OPTIONS") or data_dir / "options.json")
    await store.import_options(option_path)
    hub = EventHub()
    hub.bind(loop)
    mqtt = MQTTService(store, hub)
    mqtt.bind(loop)
    ha = HomeAssistant(store)
    await ha.start()
    app = create_app(store, hub, mqtt, ha)
    runner = web.AppRunner(app, access_log=None)
    await runner.setup()
    host = os.environ.get("ATELIER_HOST", "0.0.0.0")
    port = int(os.environ.get("ATELIER_PORT", "8765"))
    site = web.TCPSite(runner, host, port)
    await site.start()
    log.info("MQTT Atelier listening on http://%s:%s (data: %s)", host, port, data_dir)
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass
    try:
        await mqtt.start()
        await stop.wait()
    finally:
        await mqtt.shutdown()
        await ha.close()
        await runner.cleanup()


def main() -> None:
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
