import os
from typing import Dict, Any
from dataclasses import dataclass, field

@dataclass
class KafkaConfig:
    """Kafka configuration dataclass for confluent-kafka."""
    
    # Core connection settings
    bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "")
    )
    security_protocol: str = field(
        default_factory=lambda: os.getenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    )
    sasl_mechanisms: str = field(
        default_factory=lambda: os.getenv("KAFKA_SASL_MECHANISM", "PLAIN")
    )
    sasl_username: str = field(
        default_factory=lambda: os.getenv("KAFKA_SASL_USERNAME", "")
    )
    sasl_password: str = field(
        default_factory=lambda: os.getenv("KAFKA_SASL_PASSWORD", "")
    )
    ssl_ca_location: str = field(
        default_factory=lambda: os.getenv("KAFKA_SSL_CA_LOCATION", "")
    )
    
    # Consumer settings
    group_id: str = field(
        default_factory=lambda: os.getenv("KAFKA_GROUP_ID", "data-writer-consumer-group-test")
    )
    enable_auto_commit: bool = field(
        default_factory=lambda: os.getenv("KAFKA_CONSUMER_ENABLE_AUTO_COMMIT", "False").lower() == "true"
    )
    auto_offset_reset: str = field(
        default_factory=lambda: os.getenv("KAFKA_CONSUMER_AUTO_OFFSET_RESET", "latest")
    )
    max_poll_records: int = field(
        default_factory=lambda: int(os.getenv("KAFKA_CONSUMER_MAX_POLL_RECORDS", "500"))
    )
    session_timeout_ms: int = field(
        default_factory=lambda: int(os.getenv("KAFKA_CONSUMER_SESSION_TIMEOUT_MS", "30000"))
    )
    heartbeat_interval_ms: int = field(
        default_factory=lambda: int(os.getenv("KAFKA_CONSUMER_HEARTBEAT_INTERVAL_MS", "3000"))
    )
    max_poll_interval_ms: int = field(
        default_factory=lambda: int(os.getenv("KAFKA_CONSUMER_MAX_POLL_INTERVAL_MS", "300000"))
    )
    # Static membership (Gap 10): unique+stable per instance (e.g. pod name).
    # Empty => dynamic membership.
    group_instance_id: str = field(
        default_factory=lambda: os.getenv("KAFKA_GROUP_INSTANCE_ID", "")
    )
    # Batch commit (Gap 9): commit at most once per this many processed messages
    # (plus once per poll batch). Default 1 = commit-per-message (old behavior,
    # non-breaking). Raise (e.g. 100) for throughput.
    commit_every: int = field(
        default_factory=lambda: int(os.getenv("KAFKA_CONSUMER_COMMIT_EVERY", "1"))
    )
    # Backpressure: pause Kafka consumption when the Celery write queue is deep, so
    # the backlog stays durably in Kafka instead of exploding Redis/Celery during a
    # flood. 0 = disabled. Pauses at MAX_PENDING, resumes at RESUME_PENDING.
    backpressure_max_pending: int = field(
        default_factory=lambda: int(os.getenv("KAFKA_BACKPRESSURE_MAX_PENDING", "50000"))
    )
    backpressure_resume_pending: int = field(
        default_factory=lambda: int(os.getenv("KAFKA_BACKPRESSURE_RESUME_PENDING", "20000"))
    )
    backpressure_queue: str = field(
        default_factory=lambda: os.getenv("KAFKA_BACKPRESSURE_QUEUE", "writer.write")
    )

    # Retry settings (Application level)
    connection_retries: int = field(
        default_factory=lambda: int(os.getenv("KAFKA_CONNECTION_RETRIES", "5"))
    )
    connection_retry_delay: int = field(
        default_factory=lambda: int(os.getenv("KAFKA_CONNECTION_RETRY_DELAY", "5"))
    )

    # Replay guard (#3): a fresh group never re-sends history to live destinations
    # unless this is explicitly enabled (e.g. a deliberate backfill on a dev cluster).
    allow_replay: bool = field(
        default_factory=lambda: os.getenv("KAFKA_ALLOW_REPLAY", "false").lower() == "true"
    )

    # Dead-letter queue (#2)
    dlq_enabled: bool = field(
        default_factory=lambda: os.getenv("KAFKA_DLQ_ENABLED", "true").lower() == "true"
    )
    dlq_topic: str = field(
        default_factory=lambda: os.getenv("KAFKA_DLQ_TOPIC", "dlq.writer")
    )
    # Only used when idempotence is OFF; with idempotence ON, kafka-python forces 1.
    producer_max_in_flight: int = field(
        default_factory=lambda: int(os.getenv("KAFKA_PRODUCER_MAX_IN_FLIGHT", "1"))
    )
    producer_compression_type: str = field(
        default_factory=lambda: os.getenv("KAFKA_PRODUCER_COMPRESSION", "gzip")
    )

    def get_consumer_config(self) -> Dict[str, Any]:
        """Returns the configuration dictionary for confluent_kafka.Consumer."""
        conf = {
            'bootstrap.servers': self.bootstrap_servers,
            'security.protocol': self.security_protocol,
            'group.id': self.group_id,
            'enable.auto.commit': self.enable_auto_commit,
            'auto.offset.reset': self.auto_offset_reset,
        }
        
        # Add SASL/SSL configs if needed
        if self.sasl_username and self.sasl_password:
             conf.update({
                'sasl.mechanisms': self.sasl_mechanisms,
                'sasl.username': self.sasl_username,
                'sasl.password': self.sasl_password,
            })
            
        if self.ssl_ca_location:
            conf['ssl.ca.location'] = self.ssl_ca_location
            
        return conf

@dataclass
class TopicName:
    """Helper class for generating consistent topic names."""
    
    method: str
    org_name: str
    connector_name: str
    entity_name: str
    
    def __str__(self) -> str:
        return f"{self.method}.{self.org_name}.{self.connector_name}.{self.entity_name}"
    
    @classmethod
    def in_method(cls, org_name: str, connector_name: str, entity_name: str) -> "TopicName":
        """Create an 'in' method topic name."""
        return cls("in", org_name.lower(), connector_name.lower(), entity_name.lower())
    
    @classmethod
    def out_method(cls, org_name: str, connector_name: str, entity_name: str) -> "TopicName":
        """Create an 'out' method topic name."""
        return cls("out", org_name.lower(), connector_name.lower(), entity_name.lower())