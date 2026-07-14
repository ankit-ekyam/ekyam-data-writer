import json
import logging
import os
import re
import threading
from abc import ABC, abstractmethod
from typing import Callable, Dict, List, Optional, Any
from time import sleep
from kafka import KafkaConsumer, TopicPartition, OffsetAndMetadata, ConsumerRebalanceListener
from kafka.errors import KafkaError, NoBrokersAvailable
from kafka.coordinator.assignors.sticky.sticky_assignor import StickyPartitionAssignor
from kafka.coordinator.assignors.range import RangePartitionAssignor
from kafka.coordinator.assignors.roundrobin import RoundRobinPartitionAssignor
from .kafka_config import KafkaConfig
from .dlq import DLQPublisher
from models.mongo_repository import MongoRepository
from workflow_tracking import update_entity_and_notify
from ekyam_logging import get_logger, set_log_context, clear_log_context

logger = logging.getLogger(__name__)
log = get_logger(__name__)


class OffsetRebalanceListener(ConsumerRebalanceListener):
    """Seeks to committed offsets on assignment to prevent re-reading.

    Replay guard (#3): when a partition has NO committed offset (a fresh consumer
    group), we DO NOT fall back to auto_offset_reset — that is the dangerous path
    that, with 'earliest', re-sends the entire history to live destination APIs.
    Instead we seek to the END (skip history), UNLESS KAFKA_ALLOW_REPLAY=true.
    """

    def __init__(self, consumer: KafkaConsumer):
        self._consumer = consumer

    def on_partitions_revoked(self, revoked):
        # Commit current offsets before partitions are revoked
        try:
            self._consumer.commit()
            logger.info(f"Committed offsets before revoke for: {revoked}")
        except Exception as e:
            logger.error(f"Error committing on revoke: {e}")

    def on_partitions_assigned(self, assigned):
        allow_replay = os.getenv("KAFKA_ALLOW_REPLAY", "false").lower() == "true"
        for tp in assigned:
            # Contain per-partition errors: an offset-fetch/seek failure for one partition
            # must NOT abort positioning for the rest, and must NOT skip data. On error we
            # leave the partition to normal auto_offset_reset positioning.
            try:
                committed = self._consumer.committed(tp)
                if committed is not None:
                    self._consumer.seek(tp, committed)
                    logger.info(f"[KAFKA-OPT] writer replay-guard: {tp.topic} p{tp.partition} "
                                f"RESUME from committed offset {committed}")
                elif allow_replay:
                    logger.warning(
                        f"[KAFKA-OPT] writer replay-guard: {tp.topic} p{tp.partition} no committed offset, "
                        f"KAFKA_ALLOW_REPLAY=true → REPLAY history (can re-send to destination)"
                    )
                else:
                    # Fresh partition + replay disabled → skip history, never re-send.
                    self._consumer.seek_to_end(tp)
                    logger.warning(
                        f"[KAFKA-OPT] writer replay-guard: {tp.topic} p{tp.partition} no committed offset "
                        f"→ SEEK_TO_END (history skipped, no accidental re-send). Set KAFKA_ALLOW_REPLAY=true to backfill."
                    )
            except Exception as e:
                logger.error(
                    f"Replay-guard: error positioning {tp.topic} partition={tp.partition}: {e}; "
                    f"falling back to auto_offset_reset for this partition"
                )

class MessageHandler(ABC):
    """Abstract base class for message handlers."""
    
    @abstractmethod
    def handle(self, topic: str, message: dict) -> bool:
        """
        Handle a message.
        
        Args:
            topic: Topic the message was received from
            message: Parsed Kafka message (dict)
            
        Returns:
            True if handled successfully, False otherwise
        """
        pass

class EntityConsumer:
    """
    Kafka consumer for entity data with flexible subscription strategies.
    
    Features:
    - Topic pattern subscription (for multi-entity consumption)
    - Explicit topic subscription
    - Graceful shutdown handling
    - Dead letter queue support
    - Configurable message handlers
    """
    
    def __init__(
        self,
        service_name: str,
        group_id: str,
        config: Optional[KafkaConfig] = None
    ):
        """
        Initialize the consumer.
        
        Args:
            service_name: Name of the service using this consumer
            group_id: Kafka consumer group ID
            config: Kafka configuration
        """
        self.service_name = service_name
        self.group_id = group_id
        self.config = config or KafkaConfig()
        self.consumer: Optional[KafkaConsumer] = None
        self.handlers: Dict[str, MessageHandler] = {}
        self.default_handler: Optional[MessageHandler] = None
        self.running = False
        self._shutdown_event = threading.Event()
        self.subscription: Optional[Dict[str, Any]] = None  # Store subscription for reconnect
        self._dlq_publisher: Optional[DLQPublisher] = None
        # Backpressure: callable returning current pending-work depth, + watermarks.
        self._pending_fn: Optional[Callable[[], int]] = None
        self._bp_high: int = 0
        self._bp_low: int = 0

    def _dlq(self) -> DLQPublisher:
        """Lazily create the dead-letter publisher (#2)."""
        if self._dlq_publisher is None:
            self._dlq_publisher = DLQPublisher(service=self.service_name, config=self.config)
        return self._dlq_publisher

    def set_backpressure(self, pending_fn: Callable[[], int], high: int, low: int):
        """Enable backpressure: pause consumption when pending_fn() >= high until it
        falls to <= low. Keeps the backlog in Kafka instead of flooding Celery/Redis."""
        self._pending_fn = pending_fn
        self._bp_high = high
        self._bp_low = low

    def _maybe_backpressure(self):
        """Pause partitions while downstream work depth is over the high watermark."""
        if not self._pending_fn or self._bp_high <= 0:
            return
        try:
            pending = self._pending_fn()
        except Exception:
            return  # fail-open: never block consumption on a metrics error
        if pending < self._bp_high:
            return
        assigned = self.consumer.assignment()
        if not assigned:
            return
        self.consumer.pause(*assigned)
        logger.warning(
            f"[KAFKA-OPT] writer backpressure: PAUSE — pending={pending} >= high={self._bp_high}; "
            f"paused {len(assigned)} partition(s), backlog held durably in Kafka"
        )
        while self.running and not self._shutdown_event.is_set():
            self.consumer.poll(timeout_ms=0)  # heartbeat only (partitions paused)
            sleep(1)
            try:
                pending = self._pending_fn()
            except Exception:
                break
            if pending <= self._bp_low:
                break
        paused = self.consumer.paused()
        if paused:
            self.consumer.resume(*paused)
        logger.info(f"[KAFKA-OPT] writer backpressure: RESUME — pending={pending} <= low={self._bp_low}")

    def _create_consumer(
        self,
        topics: Optional[List[str]] = None,
        pattern: Optional[str] = None
    ) -> KafkaConsumer:
        """Create Kafka consumer with retry logic."""
        for attempt in range(1, self.config.connection_retries + 1):
            try:
                # Prepare consumer arguments
                consumer_kwargs = {
                    'bootstrap_servers': self.config.bootstrap_servers,
                    'security_protocol': self.config.security_protocol,
                    'group_id': self.group_id,
                    'enable_auto_commit': self.config.enable_auto_commit,
                    'auto_offset_reset': self.config.auto_offset_reset,
                    'max_poll_records': self.config.max_poll_records,
                    'session_timeout_ms': self.config.session_timeout_ms,
                    'heartbeat_interval_ms': self.config.heartbeat_interval_ms,
                    'max_poll_interval_ms': self.config.max_poll_interval_ms,
                    # 'api_version': (2, 5, 0),
                    'metadata_max_age_ms': 30000,
                    # Gap 10: prefer sticky, but advertise Range + RoundRobin too so this
                    # member stays protocol-compatible with non-sticky members already in
                    # the group (rolling deploy / shared group). Avoids
                    # InconsistentGroupProtocolError [23]; Sticky wins once all upgraded.
                    'partition_assignment_strategy': [
                        StickyPartitionAssignor,
                        RangePartitionAssignor,
                        RoundRobinPartitionAssignor,
                    ],
                    'group_instance_id': (self.config.group_instance_id or None),
                    'value_deserializer': lambda v: json.loads(v.decode("utf-8"))
                }

                # Add SASL/SSL configurations if available
                if self.config.sasl_username:
                    consumer_kwargs.update({
                        'sasl_mechanism': self.config.sasl_mechanisms,
                        'sasl_plain_username': self.config.sasl_username,
                        'sasl_plain_password': self.config.sasl_password
                    })
                
                if self.config.ssl_ca_location:
                    consumer_kwargs['ssl_cafile'] = self.config.ssl_ca_location

                consumer = KafkaConsumer(**consumer_kwargs)
                listener = OffsetRebalanceListener(consumer)

                # Subscribe to topics or pattern
                if pattern:
                    consumer.subscribe(pattern=re.compile(pattern), listener=listener)
                    logger.info(f"Subscribed to pattern: {pattern}")
                elif topics:
                    consumer.subscribe(topics=topics, listener=listener)
                    logger.info(f"Subscribed to topics: {topics}")
                else:
                    raise ValueError("Either topics or pattern must be provided")
                
                logger.info(f"Kafka consumer connected on attempt {attempt}")
                return consumer
                
            except NoBrokersAvailable as e:
                logger.warning(
                    f"No brokers available (attempt {attempt}/{self.config.connection_retries})"
                )
                if attempt < self.config.connection_retries:
                    sleep(self.config.connection_retry_delay)
                else:
                    raise
        
        raise NoBrokersAvailable("Failed to connect to Kafka brokers")
    
    def register_handler(self, topic_pattern: str, handler: MessageHandler):
        """Register a handler for a specific topic pattern."""
        self.handlers[topic_pattern] = handler
    
    def set_default_handler(self, handler: MessageHandler):
        """Set the default handler for unmatched topics."""
        self.default_handler = handler
    
    def _get_handler(self, topic: str) -> Optional[MessageHandler]:
        """Get the appropriate handler for a topic."""
        # Try exact match first
        if topic in self.handlers:
            return self.handlers[topic]
        
        # Try pattern match
        for pattern, handler in self.handlers.items():
            if re.match(pattern, topic):
                return handler
        
        # Fall back to default
        return self.default_handler
    
    def _handle_message(self, topic: str, raw_value: dict) -> bool:
        """Process a single message."""
        try:
            handler = self._get_handler(topic)

            if handler:
                return handler.handle(topic, raw_value)
            else:
                logger.warning(f"No handler found for topic: {topic}")
                return False

        except Exception as e:
            # Message handling failed before/around dispatch — a real dead-letter.
            # Stamp whatever org context we can recover from the payload so the
            # failure is org-tagged, then capture it with stack + DLQ tag.
            metadata = raw_value.get("metadata", {}) if isinstance(raw_value, dict) else {}
            run_id = metadata.get("workflow_run_id")
            entity_id = metadata.get("entity_id")
            org_id = metadata.get("org_id")
            try:
                set_log_context(
                    org_id=org_id,
                    org_name=metadata.get("org_name"),
                    correlation_id=metadata.get("correlation_id"),
                    workflow_run_id=run_id,
                )
                log.exception(
                    "message handler failed",
                    extra={"topic": topic, "entity_id": entity_id, "to_dlq": "dlq.writer"},
                )
                # Try to mark the entity FAILED so it doesn't stay in PROCESSING
                if run_id and entity_id and org_id:
                    repo = MongoRepository()
                    client_details = repo.get_client_db_name(org_id)
                    db_name = client_details.get("client_db_name")
                    if db_name:
                        update_entity_and_notify(
                            db_name=db_name, run_id=run_id, entity_id=entity_id,
                            status="FAILED", current_step="writer",
                            error=f"data_writer: Message handler raised: {str(e)}"
                        )
            except Exception:
                log.exception(
                    "failed to record dead-lettered message as FAILED",
                    extra={"topic": topic, "to_dlq": "dlq.writer"},
                )
            finally:
                clear_log_context()
            return False
    
    def subscribe_to_topics(self, topics: List[str]):
        """Subscribe to specific topics."""
        self.subscription = {'type': 'topics', 'value': topics}
        self.consumer = self._create_consumer(topics=topics)
    
    def subscribe_to_pattern(self, pattern: str):
        """Subscribe to topics matching a pattern."""
        self.subscription = {'type': 'pattern', 'value': pattern}
        self.consumer = self._create_consumer(pattern=pattern)
    
    def subscribe_to_method(
        self,
        method: str,
        org_name: Optional[str] = None,
        connector_name: Optional[str] = None,
        entity_name: Optional[str] = None
    ):
        """
        Subscribe to topics for a specific method with optional filters.
        
        Args:
            method: Processing method (e.g., "in", "out")
            org_name: Optional organization name filter
            connector_name: Optional connector name filter
            entity_name: Optional entity name filter
        """
        # Build pattern
        org_pattern = org_name or "[^.]+"
        connector_pattern = connector_name or "[^.]+"
        entity_pattern = entity_name or "[^.]+"
        
        pattern = f"^(out)\\.{org_pattern}\\.{connector_pattern}\\.{entity_pattern}$"
        self.subscribe_to_pattern(pattern)
    
    def _reconnect(self):
        """Attempt to reconnect the consumer using saved subscription."""
        if not self.subscription:
            logger.error("Cannot reconnect: No subscription found")
            return

        logger.info("Attempting to reconnect consumer...")
        try:
            if self.consumer:
                try:
                    self.consumer.close()
                except:
                    pass
            
            if self.subscription['type'] == 'pattern':
                self.consumer = self._create_consumer(pattern=self.subscription['value'])
            else:
                self.consumer = self._create_consumer(topics=self.subscription['value'])
                
            logger.info("Reconnection successful")
        except Exception as e:
            logger.error(f"Reconnection failed: {e}")
            raise


    def start(self):
        """Start consuming messages (blocking)."""
        if not self.consumer:
            raise RuntimeError("Consumer not initialized. Call subscribe_* first.")

        self.running = True
        logger.info(f"Starting consumer for group: {self.group_id}")
        logger.info(f"[KAFKA-OPT] writer STARTUP: group={self.group_id} "
                    f"allow_replay={getattr(self.config, 'allow_replay', False)} "
                    f"commit_every={getattr(self.config, 'commit_every', 1)} "
                    f"backpressure_high={getattr(self.config, 'backpressure_max_pending', 0)} "
                    f"dlq={getattr(self.config, 'dlq_topic', 'dlq.writer')} "
                    f"static_member={getattr(self.config, 'group_instance_id', '') or 'dynamic'}")

        poll_count = 0
        while self.running and not self._shutdown_event.is_set():
            try:
                # Ensure consumer is connected
                if not self.consumer:
                    self._reconnect()

                # Backpressure: hold the backlog in Kafka if Celery is saturated.
                self._maybe_backpressure()

                # Poll messages
                records = self.consumer.poll(timeout_ms=1000)
                poll_count += 1

                if records:
                    total_messages = sum(len(msgs) for msgs in records.values())
                    logger.info(f"Poll returned {total_messages} messages")
                elif poll_count % 10 == 0:
                    logger.debug(f"No messages received (poll count: {poll_count})")

                # Process each partition with batch commits (Gap 9)
                commit_every = max(getattr(self.config, "commit_every", 1), 1)
                for topic_partition, messages in records.items():
                    topic = topic_partition.topic
                    tp = TopicPartition(topic, topic_partition.partition)
                    processed = 0
                    pending_offset = None  # next offset to commit, not yet committed

                    for msg in messages:
                        safe = True
                        try:
                            success = self._handle_message(topic, msg.value)
                            if not success:
                                # Terminal failure → DLQ (#2) so the partition can advance.
                                safe = self._dlq().send(
                                    original_topic=topic, message=msg.value,
                                    error="handler returned failure",
                                    error_class="HandlerFailure",
                                    partition=msg.partition, offset=msg.offset,
                                )
                                logger.warning(
                                    f"[KAFKA-OPT] writer DLQ: msg from {topic} p{msg.partition} "
                                    f"offset={msg.offset} → {self.config.dlq_topic} "
                                    f"({'sent' if safe else 'FAILED — will retry'})"
                                )
                        except Exception as msg_err:
                            logger.error(
                                f"Error processing message from {topic} partition {msg.partition}: {msg_err}"
                            )
                            try:
                                safe = self._dlq().send(
                                    original_topic=topic, message=getattr(msg, "value", None),
                                    error=str(msg_err), error_class=type(msg_err).__name__,
                                    partition=msg.partition, offset=msg.offset,
                                )
                            except Exception as dlq_err:
                                logger.error(f"DLQ failed for {topic} offset {msg.offset}: {dlq_err}")
                                safe = False

                        if not safe:
                            # Could not DLQ (broker down) → do NOT advance past this
                            # message. Commit prior progress; retry it next poll.
                            break

                        pending_offset = msg.offset + 1
                        processed += 1
                        if processed % commit_every == 0:
                            self.consumer.commit({tp: OffsetAndMetadata(offset=pending_offset, metadata="", leader_epoch=-1)})
                            logger.info(f"[KAFKA-OPT] writer batch-commit: {topic} p{tp.partition} "
                                        f"offset={pending_offset} (every {commit_every} msgs)")
                            pending_offset = None

                    # Final commit for this partition's poll batch (Gap 9).
                    if pending_offset is not None:
                        self.consumer.commit({tp: OffsetAndMetadata(offset=pending_offset, metadata="", leader_epoch=-1)})
                        logger.info(f"[KAFKA-OPT] writer batch-commit (flush): {topic} p{tp.partition} "
                                    f"offset={pending_offset}")
                    if processed:
                        logger.info(f"[KAFKA-OPT] writer delivered: {processed} record(s) → destination "
                                    f"({topic} p{tp.partition})")

            except (OSError, KafkaError) as e:
                logger.error(f"Connection error in consumer loop: {e}")
                logger.info("Waiting 5 seconds before attempting reconnect...")
                sleep(5)
                try:
                    self._reconnect()
                except Exception as re_e:
                    logger.error(f"Failed to recover connection: {re_e}")
                    sleep(5)

            except Exception as e:
                logger.error(f"Unexpected error in consumer loop: {e}")
                sleep(1)

        # Gracefully close consumer when stopping
        self.close()

    
    def stop(self):
        """Signal the consumer to stop."""
        logger.info("Stopping consumer...")
        self.running = False
        self._shutdown_event.set()
    
    def close(self):
        """Close the consumer connection."""
        if self.consumer:
            try:
                self.consumer.commit()
                logger.info("Final offset commit before close")
            except Exception as e:
                logger.error(f"Error committing offsets on close: {e}")
            try:
                self.consumer.close()
                logger.info("Kafka consumer closed")
            except Exception as e:
                logger.error(f"Error closing consumer: {e}")