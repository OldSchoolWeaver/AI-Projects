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