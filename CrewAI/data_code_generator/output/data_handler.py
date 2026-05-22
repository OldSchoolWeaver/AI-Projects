```python
import json
import logging
import time
from typing import List, Dict, Any, Optional
from datetime import datetime, timezone
from collections import defaultdict
import hashlib
import traceback

from confluent_kafka import Consumer, Producer, KafkaError, KafkaException
from confluent_kafka.admin import AdminClient, NewTopic
import snowflake.connector
from snowflake.connector.errors import ProgrammingError
from jsonschema import validate, ValidationError, Draft7Validator
from jsonschema.exceptions import SchemaError


class DataHandler:
    """
    Production-grade DataHandler for Apache Airflow DAG to process DSAR events.
    Handles Kafka ingestion, JSON parsing/validation, and acknowledgement/monitoring.
    """

    def __init__(self, config: Dict[str, Any]) -> None:
        """
        Initialize DataHandler with configuration settings.
        
        Args:
            config: Dictionary containing Kafka, Snowflake, and logging configuration
        """
        self.config = config
        self.logger = None
        self.setup_logging()
        
        # Kafka configuration
        self.kafka_config = config.get('kafka', {})
        self.kafka_topic = self.kafka_config.get('topic', 'dsar-events')
        self.kafka_ack_topic = self.kafka_config.get('ack_topic', 'dsar-acknowledgements')
        self.kafka_dlq_topic = self.kafka_config.get('dlq_topic', 'dsar-dead-letter-queue')
        self.kafka_group_id = self.kafka_config.get('group_id', 'dsar-consumer-group')
        self.batch_size = self.kafka_config.get('batch_size', 100)
        self.max_retries = self.kafka_config.get('max_retries', 3)
        
        # Snowflake configuration
        self.snowflake_config = config.get('snowflake', {})
        self.raw_table = self.snowflake_config.get('raw_table', 'dsar_raw_events')
        self.curated_table = self.snowflake_config.get('curated_table', 'dsar_curated_events')
        
        # Metrics tracking
        self.metrics = {
            'total_processed': 0,
            'total_success': 0,
            'total_failures': 0,
            'processing_times': [],
            'batch_id': self._generate_batch_id()
        }
        
        # Schema for validation
        self.dsar_schema = {
            "type": "object",
            "properties": {
                "request_id": {"type": "string", "minLength": 1},
                "request_type": {"type": "string", "enum": ["access", "deletion", "portability", "rectification"]},
                "user_id": {"type": "string", "minLength": 1},
                "email": {"type": "string", "format": "email"},
                "platform": {"type": "string", "minLength": 1},
                "game_id": {"type": "string"},
                "timestamp": {"type": "string"},
                "metadata": {"type": "object"}
            },
            "required": ["request_id", "request_type", "user_id", "email"]
        }
        
        self.logger.info("DataHandler initialized successfully", extra={
            'batch_id': self.metrics['batch_id'],
            'kafka_topic': self.kafka_topic,
            'raw_table': self.raw_table
        })

    def setup_logging(self) -> None:
        """
        Configure structured logging for monitoring and debugging.
        """
        log_config = self.config.get('logging', {})
        log_level = log_config.get('level', 'INFO')
        log_format = log_config.get('format', 
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s - %(extra)s')
        
        # Create custom logger
        self.logger = logging.getLogger('DataHandler')
        self.logger.setLevel(getattr(logging, log_level))
        
        # Remove existing handlers
        self.logger.handlers = []
        
        # Console handler
        console_handler = logging.StreamHandler()
        console_handler.setLevel(getattr(logging, log_level))
        
        # Custom formatter for structured logging
        formatter = logging.Formatter(
            '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
            datefmt='%Y-%m-%d %H:%M:%S'
        )
        console_handler.setFormatter(formatter)
        self.logger.addHandler(console_handler)
        
        # File handler if specified
        log_file = log_config.get('file')
        if log_file:
            file_handler = logging.FileHandler(log_file)
            file_handler.setLevel(getattr(logging, log_level))
            file_handler.setFormatter(formatter)
            self.logger.addHandler(file_handler)

    def _generate_batch_id(self) -> str:
        """Generate unique batch ID for tracking."""
        timestamp = datetime.now(timezone.utc).isoformat()
        return f"batch_{hashlib.md5(timestamp.encode()).hexdigest()[:12]}"

    def _get_kafka_consumer(self) -> Consumer:
        """
        Create and configure Kafka consumer with proper settings.
        
        Returns:
            Configured Kafka Consumer instance
        """
        consumer_config = {
            'bootstrap.servers': self.kafka_config.get('bootstrap_servers', 'localhost:9092'),
            'group.id': self.kafka_group_id,
            'auto.offset.reset': self.kafka_config.get('auto_offset_reset', 'earliest'),
            'enable.auto.commit': False,  # Manual commit for better control
            'max.poll.interval.ms': self.kafka_config.get('max_poll_interval_ms', 300000),
            'session.timeout.ms': self.kafka_config.get('session_timeout_ms', 10000),
            'api.version.request': True,
            'security.protocol': self.kafka_config.get('security_protocol', 'PLAINTEXT')
        }
        
        # Add SASL authentication if configured
        if self.kafka_config.get('sasl_mechanism'):
            consumer_config.update({
                'sasl.mechanism': self.kafka_config.get('sasl_mechanism'),
                'sasl.username': self.kafka_config.get('sasl_username'),
                'sasl.password': self.kafka_config.get('sasl_password')
            })
        
        return Consumer(consumer_config)

    def _get_kafka_producer(self) -> Producer:
        """
        Create and configure Kafka producer.
        
        Returns:
            Configured Kafka Producer instance
        """
        producer_config = {
            'bootstrap.servers': self.kafka_config.get('bootstrap_servers', 'localhost:9092'),
            'acks': 'all',
            'retries': self.max_retries,
            'compression.type': 'snappy',
            'security.protocol': self.kafka_config.get('security_protocol', 'PLAINTEXT')
        }
        
        # Add SASL authentication if configured
        if self.kafka_config.get('sasl_mechanism'):
            producer_config.update({
                'sasl.mechanism': self.kafka_config.get('sasl_mechanism'),
                'sasl.username': self.kafka_config.get('sasl_username'),
                'sasl.password': self.kafka_config.get('sasl_password')
            })
        
        return Producer(producer_config)

    def _get_snowflake_connection(self):
        """
        Create Snowflake connection.
        
        Returns:
            Snowflake connection object
        """
        return snowflake.connector.connect(
            user=self.snowflake_config.get('user'),
            password=self.snowflake_config.get('password'),
            account=self.snowflake_config.get('account'),
            warehouse=self.snowflake_config.get('warehouse'),
            database=self.snowflake_config.get('database'),
            schema=self.snowflake_config.get('schema'),
            role=self.snowflake_config.get('role')
        )

    def _create_raw_table_if_not_exists(self, conn) -> None:
        """
        Create Snowflake raw table if it doesn't exist.
        
        Args:
            conn: Snowflake connection object
        """
        create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {self.raw_table} (
            event_id VARCHAR(255) PRIMARY KEY,
            raw_payload VARIANT,
            kafka_topic VARCHAR(255),
            kafka_partition INTEGER,
            kafka_offset BIGINT,
            batch_id VARCHAR(255),
            ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            checksum VARCHAR(64),
            retry_count INTEGER DEFAULT 0
        )
        """
        
        cursor = conn.cursor()
        try:
            cursor.execute(create_table_sql)
            self.logger.info(f"Raw table {self.raw_table} ensured to exist")
        except ProgrammingError as e:
            self.logger.error(f"Error creating raw table: {str(e)}")
            raise
        finally:
            cursor.close()

    def _create_curated_table_if_not_exists(self, conn) -> None:
        """
        Create Snowflake curated table if it doesn't exist.
        
        Args:
            conn: Snowflake connection object
        """
        create_table_sql = f"""
        CREATE TABLE IF NOT EXISTS {self.curated_table} (
            request_id VARCHAR(255) PRIMARY KEY,
            request_type VARCHAR(50),
            user_id VARCHAR(255),
            email VARCHAR(255),
            platform VARCHAR(100),
            game_id VARCHAR(100),
            request_timestamp TIMESTAMP_NTZ,
            metadata VARIANT,
            batch_id VARCHAR(255),
            processing_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
            source_event_id VARCHAR(255)
        )
        """
        
        cursor = conn.cursor()
        try:
            cursor.execute(create_table_sql)
            self.logger.info(f"Curated table {self.curated_table} ensured to exist")
        except ProgrammingError as e:
            self.logger.error(f"Error creating curated table: {str(e)}")
            raise
        finally:
            cursor.close()

    def _compute_checksum(self, payload: str) -> str:
        """
        Compute checksum for payload to ensure idempotency.
        
        Args:
            payload: JSON payload string
            
        Returns:
            SHA256 checksum
        """
        return hashlib.sha256(payload.encode()).hexdigest()

    def _is_duplicate(self, conn, checksum: str) -> bool:
        """
        Check if event already exists in Snowflake based on checksum.
        
        Args:
            conn: Snowflake connection object
            checksum: Payload checksum
            
        Returns:
            True if duplicate, False otherwise
        """
        cursor = conn.cursor()
        try:
            query = f"SELECT COUNT(*) FROM {self.raw_table} WHERE checksum = %s"
            cursor.execute(query, (checksum,))
            count = cursor.fetchone()[0]
            return count > 0
        finally:
            cursor.close()

    def _send_to_dead_letter_queue(self, producer: Producer, message: Dict[str, Any], 
                                   error: str) -> None:
        """
        Send failed message to dead letter queue.
        
        Args:
            producer: Kafka producer
            message: Original message
            error: Error description
        """
        dlq_payload = {
            'original_message': message,
            'error': error,
            'timestamp': datetime.now(timezone.utc).isoformat(),
            'batch_id': self.metrics['batch_id']
        }
        
        try:
            producer.produce(
                self.kafka_dlq_topic,
                key=message.get('request_id', 'unknown').encode('utf-8'),
                value=json.dumps(dlq_payload).encode('utf-8')
            )
            producer.flush()
            self.logger.warning(f"Sent message to DLQ: {message.get('request_id')}", extra={
                'error': error,
                'dlq_topic': self.kafka_dlq_topic
            })
        except Exception as e:
            self.logger.error(f"Failed to send message to DLQ: {str(e)}")

    def fetch_from_kafka(self) -> None:
        """
        Fetch DSAR events from Kafka topics with offset management,
        retry handling, and failure recovery.
        """
        start_time = time.time()
        consumer = None
        conn = None
        producer = None
        
        try:
            self.logger.info("Starting Kafka ingestion", extra={
                'topic': self.kafka_topic,
                'batch_id': self.metrics['batch_id']
            })
            
            # Initialize Kafka consumer and producer
            consumer = self._get_kafka_consumer()
            producer = self._get_kafka_producer()
            consumer.subscribe([self.kafka_topic])
            
            # Initialize Snowflake connection
            conn = self._get_snowflake_connection()
            self._create_raw_table_if_not_exists(conn)
            
            # Batch processing
            batch = []
            message_metadata = []
            
            while True:
                msg = consumer.poll(timeout=self.kafka_config.get('poll_timeout', 1.0))
                
                if msg is None:
                    if batch:
                        self._process_batch(conn, batch, message_metadata, consumer)
                        batch = []
                        message_metadata = []
                    break
                
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        self.logger.info(f"Reached end of partition {msg.partition()}")
                        continue
                    else:
                        self.logger.error(f"Kafka error: {msg.error()}")
                        raise KafkaException(msg.error())
                
                # Process message
                try:
                    payload = msg.value().decode('utf-8')
                    batch.append(payload)
                    message_metadata.append({
                        'topic': msg.topic(),
                        'partition': msg.partition(),
                        'offset': msg.offset(),
                        'key': msg.key().decode('utf-8') if msg.key() else None
                    })
                    
                    # Process batch when it reaches batch_size
                    if len(batch) >= self.batch_size:
                        self._process_batch(conn, batch, message_metadata, consumer)
                        batch = []
                        message_metadata = []
                        
                except Exception as e:
                    self.logger.error(f"Error processing message: {str(e)}", extra={
                        'partition': msg.partition(),
                        'offset': msg.offset()
                    })
                    # Send to DLQ
                    try:
                        self._send_to_dead_letter_queue(producer, {'raw': msg.value().decode('utf-8')}, str(e))
                    except:
                        pass
                    self.metrics['total_failures'] += 1
            
            processing_time = time.time() - start_time
            self.metrics['processing_times'].append(processing_time)
            
            self.logger.info("Kafka ingestion completed successfully", extra={
                'processing_time': processing_time,
                'total_processed': self.metrics['total_processed'],
                'batch_id': self.metrics['batch_id']
            })
            
        except Exception as e:
            self.logger.error(f"Fatal error in Kafka ingestion: {str(e)}", extra={
                'traceback': traceback.format_exc()
            })
            raise
        finally:
            if consumer:
                consumer.close()
            if conn:
                conn.