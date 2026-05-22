### FILE: output/kafka_ingestion.py
import json
import logging
from typing import List, Dict, Optional
from datetime import datetime
import hashlib


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class KafkaIngestion:
    """
    Handles ingestion of DSAR events from Kafka topics and persistence to Snowflake staging table.
    """
    
    def __init__(self, config: dict):
        """
        Initializes the Kafka consumer with configuration settings.
        
        Args:
            config: Configuration dictionary for Kafka settings containing:
                - kafka_bootstrap_servers
                - kafka_topic
                - kafka_group_id
                - snowflake_connection_params
                - staging_table_name
        """
        self.config = config
        self.kafka_bootstrap_servers = config.get('kafka_bootstrap_servers')
        self.kafka_topic = config.get('kafka_topic')
        self.kafka_group_id = config.get('kafka_group_id')
        self.snowflake_config = config.get('snowflake_connection_params', {})
        self.staging_table = config.get('staging_table_name', 'raw_dsar_events')
        self.consumer = None
        self.snowflake_conn = None
        self._processed_event_hashes = set()
        
        logger.info(f"KafkaIngestion initialized for topic: {self.kafka_topic}")
    
    def _initialize_consumer(self):
        """Initialize Kafka consumer lazily."""
        if self.consumer is None:
            try:
                from kafka import KafkaConsumer
                self.consumer = KafkaConsumer(
                    self.kafka_topic,
                    bootstrap_servers=self.kafka_bootstrap_servers,
                    group_id=self.kafka_group_id,
                    auto_offset_reset='earliest',
                    enable_auto_commit=False,
                    value_deserializer=lambda x: json.loads(x.decode('utf-8'))
                )
                logger.info("Kafka consumer initialized successfully")
            except Exception as e:
                logger.error(f"Failed to initialize Kafka consumer: {str(e)}")
                raise
    
    def _initialize_snowflake_connection(self):
        """Initialize Snowflake connection lazily."""
        if self.snowflake_conn is None:
            try:
                import snowflake.connector
                self.snowflake_conn = snowflake.connector.connect(
                    **self.snowflake_config
                )
                logger.info("Snowflake connection initialized successfully")
            except Exception as e:
                logger.error(f"Failed to initialize Snowflake connection: {str(e)}")
                raise
    
    def consume_events(self) -> List[Dict]:
        """
        Consumes events from the Kafka topic.
        
        Returns:
            List of raw event dictionaries.
        """
        self._initialize_consumer()
        events = []
        
        try:
            # Poll for messages with timeout
            msg_pack = self.consumer.poll(timeout_ms=5000, max_records=100)
            
            for topic_partition, messages in msg_pack.items():
                for message in messages:
                    event = {
                        'offset': message.offset,
                        'partition': message.partition,
                        'timestamp': message.timestamp,
                        'key': message.key.decode('utf-8') if message.key else None,
                        'value': message.value,
                        'topic': message.topic
                    }
                    events.append(event)
            
            logger.info(f"Consumed {len(events)} events from Kafka")
            return events
            
        except Exception as e:
            logger.error(f"Error consuming events from Kafka: {str(e)}")
            raise
    
    def persist_events(self, events: List[Dict]):
        """
        Persists raw Kafka payloads into the Snowflake staging table.
        
        Args:
            events: List of event dictionaries to be persisted.
        """
        if not events:
            logger.info("No events to persist")
            return
        
        self._initialize_snowflake_connection()
        
        try:
            cursor = self.snowflake_conn.cursor()
            
            # Create staging table if it doesn't exist
            create_table_sql = f"""
            CREATE TABLE IF NOT EXISTS {self.staging_table} (
                event_id VARCHAR(255),
                event_hash VARCHAR(64),
                kafka_offset NUMBER,
                kafka_partition NUMBER,
                kafka_timestamp TIMESTAMP_NTZ,
                kafka_key VARCHAR(255),
                raw_payload VARIANT,
                ingestion_timestamp TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
                processing_status VARCHAR(50) DEFAULT 'PENDING',
                PRIMARY KEY (event_hash)
            )
            """
            cursor.execute(create_table_sql)
            
            # Insert events
            insert_sql = f"""
            INSERT INTO {self.staging_table} 
            (event_id, event_hash, kafka_offset, kafka_partition, kafka_timestamp, kafka_key, raw_payload)
            VALUES (%s, %s, %s, %s, %s, %s, PARSE_JSON(%s))
            """
            
            inserted_count = 0
            duplicate_count = 0
            
            for event in events:
                if not self.is_event_duplicate(event):
                    event_data = (
                        event['value'].get('event_id', event.get('key')),
                        self._generate_event_hash(event),
                        event['offset'],
                        event['partition'],
                        datetime.fromtimestamp(event['timestamp'] / 1000.0),
                        event['key'],
                        json.dumps(event['value'])
                    )
                    
                    try:
                        cursor.execute(insert_sql, event_data)
                        inserted_count += 1
                        self.log_event(event, 'success')
                    except Exception as e:
                        logger.warning(f"Failed to insert event: {str(e)}")
                        self.log_event(event, 'failure')
                else:
                    duplicate_count += 1
                    self.log_event(event, 'duplicate')
            
            self.snowflake_conn.commit()
            cursor.close()
            
            logger.info(f"Persisted {inserted_count} events, skipped {duplicate_count} duplicates")
            
        except Exception as e:
            logger.error(f"Error persisting events to Snowflake: {str(e)}")
            if self.snowflake_conn:
                self.snowflake_conn.rollback()
            raise
    
    def is_event_duplicate(self, event: Dict) -> bool:
        """
        Checks if the event is a duplicate.
        
        Args:
            event: Event dictionary to be checked.
            
        Returns:
            Boolean indicating if the event is a duplicate.
        """
        event_hash = self._generate_event_hash(event)
        
        # Check in-memory cache first
        if event_hash in self._processed_event_hashes:
            return True
        
        # Check in Snowflake
        try:
            if self.snowflake_conn:
                cursor = self.snowflake_conn.cursor()
                check_sql = f"""
                SELECT COUNT(*) FROM {self.staging_table}
                WHERE event_hash = %s
                """
                cursor.execute(check_sql, (event_hash,))
                result = cursor.fetchone()
                cursor.close()
                
                if result and result[0] > 0:
                    self._processed_event_hashes.add(event_hash)
                    return True
        except Exception as e:
            logger.warning(f"Error checking for duplicate: {str(e)}")
        
        self._processed_event_hashes.add(event_hash)
        return False
    
    def _generate_event_hash(self, event: Dict) -> str:
        """
        Generates a unique hash for an event based on key attributes.
        
        Args:
            event: Event dictionary.
            
        Returns:
            SHA256 hash string.
        """
        hash_string = f"{event['topic']}:{event['partition']}:{event['offset']}"
        return hashlib.sha256(hash_string.encode()).hexdigest()
    
    def log_event(self, event: Dict, status: str):
        """
        Logs information about the event processing.
        
        Args:
            event: Event dictionary.
            status: Status string (e.g., success, failure, duplicate).
        """
        event_id = event['value'].get('event_id', 'unknown') if 'value' in event else 'unknown'
        logger.info(
            f"Event processing - ID: {event_id}, "
            f"Offset: {event.get('offset')}, "
            f"Partition: {event.get('partition')}, "
            f"Status: {status}"
        )
    
    def close(self):
        """Close Kafka consumer and Snowflake connections."""
        if self.consumer:
            self.consumer.close()
            logger.info("Kafka consumer closed")
        
        if self.snowflake_conn:
            self.snowflake_conn.close()
            logger.info("Snowflake connection closed")

### FILE: output/json_parser.py
import json
import logging
from typing import List, Dict, Optional, Any
from datetime import datetime
import re


logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


class JsonParser:
    """
    Reads, parses, and validates raw DSAR payloads from Snowflake staging table.
    Transforms them into clean structured schema for curated table.
    """
    
    def __init__(self, config: dict):
        """
        Initializes the JSON parser with configuration settings.
        
        Args:
            config: Configuration dictionary containing:
                - snowflake_connection_params
                - staging_table_name
                - curated_table_name
                - validation_schema
        """
        self.config = config
        self.snowflake_config = config.get('snowflake_connection_params', {})
        self.staging_table = config.get('staging_table_name', 'raw_dsar_events')
        self.curated_table = config.get('curated_table_name', 'curated_dsar_events')
        self.validation_schema = config.get('validation_schema', self._default_schema())
        self.snowflake_conn = None
        
        logger.info("JsonParser initialized")
    
    def _default_schema(self) -> Dict:
        """
        Returns default validation schema for DSAR events.
        
        Returns:
            Dictionary defining required fields and their types.
        """
        return {
            'required_fields': [
                'event_id',
                'event_type',
                'timestamp',
                'user_id',
                'request_type'
            ],
            'optional_fields': [
                'email',
                'phone',
                'metadata',
                'status'
            ],
            'field_types': {
                'event_id': str,
                'event_type': str,
                'timestamp': (str, int, float),
                'user_id': str,
                'request_type': str,
                'email': str,
                'phone': str,
                'metadata': dict,
                'status': str
            }
        }
    
    def _initialize_snowflake_connection(self):
        """Initialize Snowflake connection lazily."""
        if self.snowflake_conn is None:
            try:
                import snowflake.connector
                self.snowflake_conn = snowflake.connector.connect(
                    **self.snowflake_config
                )
                logger.info("Snowflake connection initialized successfully")
            except Exception as e:
                logger.error(f"Failed to initialize Snowflake connection: {str(e)}")
                raise
    
    def fetch_raw_payloads(self) -> List[Dict]:
        """
        Fetches raw payloads from the Snowflake staging table.
        
        Returns:
            List of raw event dictionaries.
        """
        self._initialize_snowflake_connection()
        
        try:
            cursor = self.snowflake_conn.cursor()
            
            fetch_sql = f"""
            SELECT 
                event_id,
                event_hash,
                kafka_offset,
                kafka_partition,
                kafka_timestamp,
                raw_payload,
                ingestion_timestamp
            FROM {self.staging_table}
            WHERE processing_status = 'PENDING'
            ORDER BY ingestion_timestamp
            LIMIT 1000
            """
            
            cursor.execute(fetch_sql)
            results = cursor.fetchall()
            
            events = []
            for row in results:
                event = {
                    'event_id': row[0],
                    'event_hash': row[1],
                    'kafka_offset': row[2],
                    'kafka_partition': row[3],
                    'kafka_timestamp': row[4],
                    'raw_payload': json.loads(row[5]) if isinstance(row[5], str) else row[5],
                    'ingestion_timestamp': row[6]
                }
                events.append(event)
            
            cursor.close()
            logger.info(f"Fetched {len(events)} raw payloads from staging table")
            return events
            
        except Exception as e:
            logger.error(f"Error fetching raw payloads: {str(e)}")
            raise
    
    def validate_event(self, event: Dict) -> bool:
        """
        Validates the raw event payload against the expected schema.
        
        Args:
            event: Raw event dictionary.
            
        Returns:
            Boolean indicating if the event is valid.
        """
        try:
            raw_payload = event.get('raw_payload', {})
            
            # Check required fields
            for field in self.validation_schema['required_fields']:
                if field not in raw_payload:
                    logger.warning(f"Missing required field: {field} in event {event.get('event_id')}")
                    return False
                
                if raw_payload[field] is None or raw_payload[field] == '':
                    logger.warning(f"Empty required field: {field} in event {event.get('event_id')}")
                    return False
            
            # Validate field types
            for field, expected_type in self.validation_schema['field_types'].items():
                if field in raw_payload and raw_payload[field] is not None:
                    if not isinstance(raw_payload[field], expected_type):
                        logger.warning(
                            f"Invalid type for field {field} in event {event.get('event_id')}: "
                            f"expected {expected_type}, got {type(raw_payload[field])}"
                        )
                        return False
            
            # Validate email format if present
            if 'email' in raw_payload and raw_payload['email']:
                if not self._validate_email(raw_payload['email']):
                    logger.warning(f"Invalid email format in event {event.get('event_id')}")
                    return False
            
            # Validate timestamp format
            if not self._validate_timestamp(raw_payload.get('timestamp')):
                logger.warning(f"Invalid timestamp format in event {event.get('event_id')}")
                return False
            
            logger.debug(f"Event {event.get('event_id')} validated successfully")
            return True
            
        except Exception as e:
            logger.error(f"Error validating event {event.get('event_id')}: {str(e)}")
            return False
    
    def _validate_email(self, email: str) -> bool:
        """Validates email format."""
        email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
        return re.match(email_pattern, email) is not None
    
    def _validate_timestamp(self, timestamp: Any) -> bool:
        """Validates timestamp format."""
        if isinstance(