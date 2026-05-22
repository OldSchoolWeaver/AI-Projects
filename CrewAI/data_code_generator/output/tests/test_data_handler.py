### FILE: output/tests/test_kafka_ingestion.py
import pytest
from unittest.mock import Mock, MagicMock, patch, call
from datetime import datetime
import json
import hashlib
from kafka_ingestion import KafkaIngestion


@pytest.fixture
def mock_config():
    """Fixture providing valid configuration for KafkaIngestion."""
    return {
        'kafka_bootstrap_servers': 'localhost:9092',
        'kafka_topic': 'dsar-events',
        'kafka_group_id': 'dsar-consumer-group',
        'snowflake_connection_params': {
            'account': 'test_account',
            'user': 'test_user',
            'password': 'test_password',
            'database': 'test_db',
            'schema': 'test_schema',
            'warehouse': 'test_warehouse'
        },
        'staging_table_name': 'raw_dsar_events'
    }


@pytest.fixture
def kafka_ingestion(mock_config):
    """Fixture providing KafkaIngestion instance."""
    return KafkaIngestion(mock_config)


@pytest.fixture
def sample_kafka_message():
    """Fixture providing sample Kafka message."""
    message = Mock()
    message.offset = 123
    message.partition = 0
    message.timestamp = 1609459200000
    message.key = b'test-key'
    message.topic = 'dsar-events'
    message.value = {
        'event_id': 'evt-123',
        'event_type': 'DSAR_REQUEST',
        'timestamp': '2021-01-01T00:00:00Z',
        'user_id': 'user-456',
        'request_type': 'access'
    }
    return message


@pytest.fixture
def sample_event():
    """Fixture providing sample event dictionary."""
    return {
        'offset': 123,
        'partition': 0,
        'timestamp': 1609459200000,
        'key': 'test-key',
        'value': {
            'event_id': 'evt-123',
            'event_type': 'DSAR_REQUEST',
            'timestamp': '2021-01-01T00:00:00Z',
            'user_id': 'user-456',
            'request_type': 'access'
        },
        'topic': 'dsar-events'
    }


class TestKafkaIngestionInit:
    """Test suite for KafkaIngestion initialization."""
    
    def test_init_with_valid_config(self, mock_config):
        """Test initialization with valid configuration."""
        ingestion = KafkaIngestion(mock_config)
        
        assert ingestion.config == mock_config
        assert ingestion.kafka_bootstrap_servers == 'localhost:9092'
        assert ingestion.kafka_topic == 'dsar-events'
        assert ingestion.kafka_group_id == 'dsar-consumer-group'
        assert ingestion.snowflake_config == mock_config['snowflake_connection_params']
        assert ingestion.staging_table == 'raw_dsar_events'
        assert ingestion.consumer is None
        assert ingestion.snowflake_conn is None
        assert isinstance(ingestion._processed_event_hashes, set)
        assert len(ingestion._processed_event_hashes) == 0
    
    def test_init_with_missing_optional_config(self):
        """Test initialization with missing optional configuration values."""
        minimal_config = {
            'kafka_bootstrap_servers': 'localhost:9092',
            'kafka_topic': 'test-topic',
            'kafka_group_id': 'test-group'
        }
        ingestion = KafkaIngestion(minimal_config)
        
        assert ingestion.snowflake_config == {}
        assert ingestion.staging_table == 'raw_dsar_events'
    
    def test_init_with_custom_staging_table(self, mock_config):
        """Test initialization with custom staging table name."""
        mock_config['staging_table_name'] = 'custom_staging_table'
        ingestion = KafkaIngestion(mock_config)
        
        assert ingestion.staging_table == 'custom_staging_table'


class TestKafkaConsumerInitialization:
    """Test suite for Kafka consumer initialization."""
    
    @patch('kafka_ingestion.KafkaConsumer')
    def test_initialize_consumer_success(self, mock_kafka_consumer, kafka_ingestion):
        """Test successful Kafka consumer initialization."""
        mock_consumer_instance = Mock()
        mock_kafka_consumer.return_value = mock_consumer_instance
        
        kafka_ingestion._initialize_consumer()
        
        assert kafka_ingestion.consumer == mock_consumer_instance
        mock_kafka_consumer.assert_called_once_with(
            'dsar-events',
            bootstrap_servers='localhost:9092',
            group_id='dsar-consumer-group',
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            value_deserializer=pytest.any(lambda x: callable(x))
        )
    
    @patch('kafka_ingestion.KafkaConsumer')
    def test_initialize_consumer_only_once(self, mock_kafka_consumer, kafka_ingestion):
        """Test that consumer is only initialized once."""
        mock_consumer_instance = Mock()
        mock_kafka_consumer.return_value = mock_consumer_instance
        
        kafka_ingestion._initialize_consumer()
        kafka_ingestion._initialize_consumer()
        
        assert mock_kafka_consumer.call_count == 1
    
    @patch('kafka_ingestion.KafkaConsumer')
    def test_initialize_consumer_failure(self, mock_kafka_consumer, kafka_ingestion):
        """Test Kafka consumer initialization failure."""
        mock_kafka_consumer.side_effect = Exception('Connection failed')
        
        with pytest.raises(Exception) as exc_info:
            kafka_ingestion._initialize_consumer()
        
        assert 'Connection failed' in str(exc_info.value)
        assert kafka_ingestion.consumer is None


class TestSnowflakeConnectionInitialization:
    """Test suite for Snowflake connection initialization."""
    
    @patch('kafka_ingestion.snowflake.connector.connect')
    def test_initialize_snowflake_connection_success(self, mock_connect, kafka_ingestion):
        """Test successful Snowflake connection initialization."""
        mock_conn = Mock()
        mock_connect.return_value = mock_conn
        
        kafka_ingestion._initialize_snowflake_connection()
        
        assert kafka_ingestion.snowflake_conn == mock_conn
        mock_connect.assert_called_once_with(**kafka_ingestion.snowflake_config)
    
    @patch('kafka_ingestion.snowflake.connector.connect')
    def test_initialize_snowflake_connection_only_once(self, mock_connect, kafka_ingestion):
        """Test that Snowflake connection is only initialized once."""
        mock_conn = Mock()
        mock_connect.return_value = mock_conn
        
        kafka_ingestion._initialize_snowflake_connection()
        kafka_ingestion._initialize_snowflake_connection()
        
        assert mock_connect.call_count == 1
    
    @patch('kafka_ingestion.snowflake.connector.connect')
    def test_initialize_snowflake_connection_failure(self, mock_connect, kafka_ingestion):
        """Test Snowflake connection initialization failure."""
        mock_connect.side_effect = Exception('Database connection failed')
        
        with pytest.raises(Exception) as exc_info:
            kafka_ingestion._initialize_snowflake_connection()
        
        assert 'Database connection failed' in str(exc_info.value)
        assert kafka_ingestion.snowflake_conn is None


class TestConsumeEvents:
    """Test suite for consuming events from Kafka."""
    
    @patch('kafka_ingestion.KafkaConsumer')
    def test_consume_events_success(self, mock_kafka_consumer, kafka_ingestion, sample_kafka_message):
        """Test successful event consumption from Kafka."""
        mock_consumer_instance = Mock()
        mock_kafka_consumer.return_value = mock_consumer_instance
        
        mock_consumer_instance.poll.return_value = {
            ('dsar-events', 0): [sample_kafka_message]
        }
        
        events = kafka_ingestion.consume_events()
        
        assert len(events) == 1
        assert events[0]['offset'] == 123
        assert events[0]['partition'] == 0
        assert events[0]['timestamp'] == 1609459200000
        assert events[0]['key'] == 'test-key'
        assert events[0]['value'] == sample_kafka_message.value
        assert events[0]['topic'] == 'dsar-events'
        
        mock_consumer_instance.poll.assert_called_once_with(timeout_ms=5000, max_records=100)
    
    @patch('kafka_ingestion.KafkaConsumer')
    def test_consume_events_multiple_messages(self, mock_kafka_consumer, kafka_ingestion):
        """Test consuming multiple messages from Kafka."""
        mock_consumer_instance = Mock()
        mock_kafka_consumer.return_value = mock_consumer_instance
        
        messages = []
        for i in range(5):
            msg = Mock()
            msg.offset = i
            msg.partition = 0
            msg.timestamp = 1609459200000 + i
            msg.key = f'key-{i}'.encode('utf-8')
            msg.topic = 'dsar-events'
            msg.value = {'event_id': f'evt-{i}'}
            messages.append(msg)
        
        mock_consumer_instance.poll.return_value = {
            ('dsar-events', 0): messages
        }
        
        events = kafka_ingestion.consume_events()
        
        assert len(events) == 5
        for i, event in enumerate(events):
            assert event['offset'] == i
            assert event['key'] == f'key-{i}'
    
    @patch('kafka_ingestion.KafkaConsumer')
    def test_consume_events_empty_poll(self, mock_kafka_consumer, kafka_ingestion):
        """Test consuming when no messages are available."""
        mock_consumer_instance = Mock()
        mock_kafka_consumer.return_value = mock_consumer_instance
        mock_consumer_instance.poll.return_value = {}
        
        events = kafka_ingestion.consume_events()
        
        assert events == []
    
    @patch('kafka_ingestion.KafkaConsumer')
    def test_consume_events_null_key(self, mock_kafka_consumer, kafka_ingestion):
        """Test consuming event with null key."""
        mock_consumer_instance = Mock()
        mock_kafka_consumer.return_value = mock_consumer_instance
        
        message = Mock()
        message.offset = 123
        message.partition = 0
        message.timestamp = 1609459200000
        message.key = None
        message.topic = 'dsar-events'
        message.value = {'event_id': 'evt-123'}
        
        mock_consumer_instance.poll.return_value = {
            ('dsar-events', 0): [message]
        }
        
        events = kafka_ingestion.consume_events()
        
        assert len(events) == 1
        assert events[0]['key'] is None
    
    @patch('kafka_ingestion.KafkaConsumer')
    def test_consume_events_error(self, mock_kafka_consumer, kafka_ingestion):
        """Test error handling during event consumption."""
        mock_consumer_instance = Mock()
        mock_kafka_consumer.return_value = mock_consumer_instance
        mock_consumer_instance.poll.side_effect = Exception('Poll failed')
        
        with pytest.raises(Exception) as exc_info:
            kafka_ingestion.consume_events()
        
        assert 'Poll failed' in str(exc_info.value)


class TestPersistEvents:
    """Test suite for persisting events to Snowflake."""
    
    @patch('kafka_ingestion.snowflake.connector.connect')
    def test_persist_events_success(self, mock_connect, kafka_ingestion, sample_event):
        """Test successful persistence of events to Snowflake."""
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cursor
        
        kafka_ingestion.persist_events([sample_event])
        
        assert mock_cursor.execute.call_count == 2
        mock_conn.commit.assert_called_once()
        mock_cursor.close.assert_called_once()
    
    @patch('kafka_ingestion.snowflake.connector.connect')
    def test_persist_events_empty_list(self, mock_connect, kafka_ingestion):
        """Test persisting empty list of events."""
        mock_conn = Mock()
        mock_connect.return_value = mock_conn
        
        kafka_ingestion.persist_events([])
        
        mock_conn.cursor.assert_not_called()
    
    @patch('kafka_ingestion.snowflake.connector.connect')
    def test_persist_events_create_table(self, mock_connect, kafka_ingestion, sample_event):
        """Test that staging table is created if it doesn't exist."""
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cursor
        
        kafka_ingestion.persist_events([sample_event])
        
        create_table_call = mock_cursor.execute.call_args_list[0][0][0]
        assert 'CREATE TABLE IF NOT EXISTS' in create_table_call
        assert 'raw_dsar_events' in create_table_call
    
    @patch('kafka_ingestion.snowflake.connector.connect')
    def test_persist_events_multiple(self, mock_connect, kafka_ingestion):
        """Test persisting multiple events."""
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cursor
        
        events = [
            {
                'offset': i,
                'partition': 0,
                'timestamp': 1609459200000 + i,
                'key': f'key-{i}',
                'value': {'event_id': f'evt-{i}'},
                'topic': 'dsar-events'
            }
            for i in range(3)
        ]
        
        kafka_ingestion.persist_events(events)
        
        assert mock_cursor.execute.call_count == 4
        mock_conn.commit.assert_called_once()
    
    @patch('kafka_ingestion.snowflake.connector.connect')
    def test_persist_events_with_duplicates(self, mock_connect, kafka_ingestion, sample_event):
        """Test persisting events with duplicate detection."""
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cursor
        
        kafka_ingestion.is_event_duplicate = Mock(side_effect=[False, True, False])
        
        events = [sample_event.copy() for _ in range(3)]
        kafka_ingestion.persist_events(events)
        
        insert_calls = [call for call in mock_cursor.execute.call_args_list if 'INSERT' in str(call)]
        assert len(insert_calls) == 2
    
    @patch('kafka_ingestion.snowflake.connector.connect')
    def test_persist_events_insert_failure(self, mock_connect, kafka_ingestion, sample_event):
        """Test handling of individual insert failures."""
        mock_conn = Mock()
        mock_cursor = Mock()
        mock_connect.return_value = mock_conn
        mock_conn.cursor.return_value = mock_cursor
        
        mock_cursor.execute.side_effect =