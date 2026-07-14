import asyncio
import re
import logging
from typing import Callable, Awaitable, List
from .kafka_config import KafkaConfig
from .consumer import EntityConsumer, MessageHandler

logger = logging.getLogger(__name__)

class AsyncMessageHandler(MessageHandler):
    """Adapter to run async handlers in the sync consumer loop."""
    def __init__(self, async_handler: Callable[[str, str, str, dict], Awaitable[None]], loop: asyncio.AbstractEventLoop):
        self.async_handler = async_handler
        self.loop = loop

    def handle(self, topic: str, message: dict) -> bool:
        # Expected topic format: method.org.connector.entity
        # e.g., in.ayata.fluentcommerce.orders
        parts = topic.split('.')
        
        method = parts[0] if len(parts) >= 1 else "unknown"
        destination = parts[2] if len(parts) >= 3 else "unknown"
        entity = parts[3] if len(parts) >= 4 else topic

        try:
            future = asyncio.run_coroutine_threadsafe(
                self.async_handler(method, destination, entity, message), 
                self.loop
            )
            future.result() # Wait for completion
            return True
        except Exception as e:
            logger.error(f"Error in async handler for {topic}: {e}")
            return False

class KafkaManager:
    """
    Manages the Kafka consumer lifecycle.
    """
    def __init__(self, message_handler: Callable[[str, str, dict], Awaitable[None]]):
        self.message_handler = message_handler
        self.config = KafkaConfig()
        # Match all 'out' topics in BOTH schemes (#1):
        #   legacy:    out.{org}.{connector}.{entity}
        #   connector: out.{connector}
        self.topic_pattern = r"^out\..+"
        self.consumer_service = EntityConsumer(
            service_name="data_writer",
            group_id=self.config.group_id,
            config=self.config
        )
        
    async def run(self):
        """Start the consumer in a separate thread to avoid blocking the asyncio loop."""
        # Replay sanity check (#3): 'earliest' + live destinations is almost never intended.
        if self.config.auto_offset_reset == "earliest" and not self.config.allow_replay:
            logger.warning(
                "KAFKA_CONSUMER_AUTO_OFFSET_RESET=earliest with KAFKA_ALLOW_REPLAY=false. "
                "The replay guard will seek fresh partitions to END, but you should set "
                "auto_offset_reset=latest for live writers to avoid confusion."
            )

        # Backpressure: gate consumption on the Celery write-queue depth so a flood
        # stays buffered in Kafka instead of exploding Redis/Celery.
        if self.config.backpressure_max_pending > 0:
            try:
                import os
                import redis as _redis
                # Read the depth of the Celery WRITE queue, which is a list in the Celery
                # BROKER Redis DB. Use CELERY_BROKER_URL explicitly — not get_redis(), which
                # may resolve REDIS_URL to a different DB and silently always return 0.
                broker_url = os.getenv("CELERY_BROKER_URL", "redis://127.0.0.1:6379/0")
                _bp_redis = _redis.Redis.from_url(
                    broker_url, socket_connect_timeout=2, socket_timeout=2
                )
                queue = self.config.backpressure_queue

                def _pending() -> int:
                    return int(_bp_redis.llen(queue) or 0)

                self.consumer_service.set_backpressure(
                    _pending,
                    self.config.backpressure_max_pending,
                    self.config.backpressure_resume_pending,
                )
                logger.info(
                    f"Backpressure enabled on queue '{queue}' "
                    f"(pause>={self.config.backpressure_max_pending}, "
                    f"resume<={self.config.backpressure_resume_pending})"
                )
            except Exception as e:
                logger.warning(f"Backpressure not enabled: {e}")

        loop = asyncio.get_running_loop()
        
        # Register the handler
        adapter = AsyncMessageHandler(self.message_handler, loop)
        self.consumer_service.set_default_handler(adapter)
        
        # Subscribe
        logger.info(f"Subscribing to pattern: {self.topic_pattern}")
        self.consumer_service.subscribe_to_pattern(self.topic_pattern)
        
        # Run blocking start in executor
        await loop.run_in_executor(None, self.consumer_service.start)

    def stop_all(self):
        """Stop the consumer."""
        self.consumer_service.stop()