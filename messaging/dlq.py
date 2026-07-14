"""
Dead-letter queue publisher (#2).

The writer's consumer enqueues to Celery; when the handler raises (bad message,
missing template resolution, enqueue failure) the partition previously blocked on
an uncommitted offset. This publisher routes such messages to a dead-letter topic
with error context so the partition can advance and the message can be replayed.

The writer has no provisioning step, so this module best-effort-creates the DLQ
topic on first use.
"""
import json
import logging
from datetime import datetime, timezone
from time import sleep
from typing import Optional, Any

from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable

from .kafka_config import KafkaConfig

logger = logging.getLogger(__name__)


def _safe_json(obj):
    try:
        return str(obj)
    except Exception:
        return "<unserializable>"


class DLQPublisher:
    """Publishes failed messages to a dead-letter topic."""

    def __init__(self, service: str, config: Optional[KafkaConfig] = None):
        self.service = service
        self.config = config or KafkaConfig()
        self.topic = self.config.dlq_topic
        self.enabled = self.config.dlq_enabled
        self._producer: Optional[KafkaProducer] = None
        self._ensured = False

    def _common_kwargs(self) -> dict:
        kwargs = dict(bootstrap_servers=self.config.bootstrap_servers)
        if self.config.security_protocol:
            kwargs["security_protocol"] = self.config.security_protocol
        if self.config.sasl_username:
            kwargs.update(
                sasl_mechanism=self.config.sasl_mechanisms,
                sasl_plain_username=self.config.sasl_username,
                sasl_plain_password=self.config.sasl_password,
            )
        if self.config.ssl_ca_location:
            kwargs["ssl_cafile"] = self.config.ssl_ca_location
        return kwargs

    def _ensure_topic(self):
        """Best-effort create of the DLQ topic (writer has no provisioning step)."""
        if self._ensured:
            return
        self._ensured = True
        try:
            from kafka.admin import KafkaAdminClient, NewTopic
            from kafka.errors import TopicAlreadyExistsError
            admin = KafkaAdminClient(client_id="dlq-topic-manager", **self._common_kwargs())
            try:
                admin.create_topics([NewTopic(name=self.topic, num_partitions=3, replication_factor=1)])
                logger.info(f"DLQ topic created: {self.topic}")
            except TopicAlreadyExistsError:
                pass
            finally:
                admin.close()
        except Exception as e:
            logger.warning(f"DLQ topic ensure skipped/failed ({self.topic}): {e}")

    def _get_producer(self) -> Optional[KafkaProducer]:
        if self._producer is not None:
            return self._producer
        self._ensure_topic()
        # Some installed kafka-python builds don't support enable_idempotence; add it
        # only when available (DLQ duplicates are harmless). acks=all is the key guarantee.
        prod_kwargs = dict(
            value_serializer=lambda v: json.dumps(v, default=_safe_json).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
            acks="all",
            retries=5,
            compression_type=self.config.producer_compression_type,
            api_version_auto_timeout_ms=10000,  # tolerate slow broker metadata handshake
            **self._common_kwargs(),
        )
        if "enable_idempotence" in KafkaProducer.DEFAULT_CONFIG:
            prod_kwargs["enable_idempotence"] = True
            prod_kwargs["max_in_flight_requests_per_connection"] = 1
        for attempt in range(1, self.config.connection_retries + 1):
            try:
                self._producer = KafkaProducer(**prod_kwargs)
                logger.info(f"DLQ producer connected (topic={self.topic})")
                return self._producer
            except NoBrokersAvailable:
                if attempt < self.config.connection_retries:
                    sleep(self.config.connection_retry_delay)
                else:
                    logger.error("DLQ producer could not connect to brokers")
                    return None
        return None

    def send(
        self,
        original_topic: str,
        message: Any,
        error: str,
        error_class: str = "",
        partition: Optional[int] = None,
        offset: Optional[int] = None,
        attempts: int = 1,
        key: Optional[str] = None,
    ) -> bool:
        """Publish one failed message to the DLQ. Returns True on enqueue."""
        if not self.enabled:
            logger.warning(f"DLQ disabled; dropping failed message from {original_topic}: {error}")
            return False
        producer = self._get_producer()
        if producer is None:
            logger.error(f"DLQ unavailable; could not record failed message from {original_topic}")
            return False
        envelope = {
            "service": self.service,
            "original_topic": original_topic,
            "partition": partition,
            "offset": offset,
            "error": error,
            "error_class": error_class,
            "attempts": attempts,
            "failed_at": datetime.now(timezone.utc).isoformat(),
            "original_message": message,
        }
        try:
            producer.send(self.topic, key=key, value=envelope)
            producer.flush(timeout=30)
            logger.info(f"DLQ: routed message from {original_topic} (offset={offset}) to {self.topic}")
            return True
        except Exception as e:
            logger.error(f"DLQ: failed to publish to {self.topic}: {e}")
            return False

    def close(self):
        if self._producer is not None:
            try:
                self._producer.flush(timeout=10)
                self._producer.close()
            except Exception:
                pass
            self._producer = None
