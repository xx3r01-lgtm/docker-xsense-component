import asyncio
import logging
import signal

from .bridge import XSenseBridge
from .config import settings
from .publisher import MqttPublisher

logging.basicConfig(
    level=getattr(logging, settings.log_level, logging.INFO),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s",
)
# DEBUG enables only device-activity messages, without turning on verbose
# debug output from the MQTT and HTTP libraries.
if settings.debug:
    logging.getLogger("app.publisher").setLevel(logging.DEBUG)

async def main():
    output = MqttPublisher()
    bridge = XSenseBridge(output)
    loop = asyncio.get_running_loop()
    stopped = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stopped.set)
        except NotImplementedError:
            pass

    while not stopped.is_set():
        try:
            await asyncio.to_thread(output.start)
            break
        except Exception:
            logging.exception("Output MQTT broker unavailable; retrying in 10 seconds")
            await asyncio.sleep(10)

    task = asyncio.create_task(bridge.run(), name="xsense-bridge")
    try:
        await stopped.wait()
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        await bridge.stop()
        output.stop()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
