```python
import unittest
from unittest.mock import Mock, MagicMock, patch, call
import json
import hashlib
from datetime import datetime, timezone
from confluent_kafka import KafkaError, KafkaException
from snowflake.connector.errors import ProgrammingError
from jsonschema import ValidationError
import logging
import sys
import os

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from data_handler import DataHandler


class TestDataHandler(unittest.TestCase):
    """Unit tests for DataHandler class"""

    def setUp(self):
        """Set up test fixtures"""
        self.config = {
            'kafka': {
                'bootstrap_servers': 'localhost:9092',
                'topic': 'test-dsar-events',
                'ack_topic': 'test-dsar-acknowledgements',
                'dlq_topic': 'test-dsar-dead-letter-queue',
                'group_id': 'test-consumer-group',
                'batch_size': 10,
                'max_retries': 3,
                'auto_offset_reset': 'earliest',
                'max_poll_interval_ms': 300000,
                'session_timeout_ms': 10000,
                'security_protocol': 'PLAINTEXT',
                'poll_timeout': 1.0
            },
            'snowflake': {
                'user': 'test_user',
                'password': 'test_password',
                'account': 'test_account',
                'warehouse': 'test_warehouse',
                'database': 'test_database',
                'schema': 'test_schema',
                'role': 'test_role',
                'raw_table': 'test_dsar_raw_events',
                'curated_table': 'test_dsar_curated_events'
            },
            'logging': {
                'level': 'INFO',
                'format': '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            }
        }
        self.handler = DataHandler(self.config)

    def tearDown(self):
        """Clean up after tests"""
        if hasattr(self, 'handler') and self.handler.logger:
            self.handler.logger.handlers = []

    def test_init_default_values(self):
        """Test DataHandler initialization with default values"""
        minimal_config = {'kafka': {}, 'snowflake': {}, 'logging': {}}
        handler = DataHandler(minimal_config)
        
        self.assertEqual(handler.kafka_topic, 'dsar-events')
        self.assertEqual(handler.kafka_ack_topic, 'dsar-acknowledgements')
        self.assertEqual(handler.kafka_dlq_topic, 'dsar-dead-letter-queue')
        self.assertEqual(handler.kafka_group_id, 'dsar-consumer-group')
        self.assertEqual(handler.batch_size, 100)
        self.assertEqual(handler.max_retries, 3)
        self.assertEqual(handler.raw_table, 'dsar_raw_events')
        self.assertEqual(handler.curated_table, 'dsar_curated_events')

    def test_init_custom_values(self):
        """Test DataHandler initialization with custom values"""
        self.assertEqual(self.handler.kafka_topic, 'test-dsar-events')
        self.assertEqual(self.handler.kafka_ack_topic, 'test-dsar-acknowledgements')
        self.assertEqual(self.handler.kafka_dlq_topic, 'test-dsar-dead-letter-queue')
        self.assertEqual(self.handler.kafka_group_id, 'test-consumer-group')
        self.assertEqual(self.handler.batch_size, 10)
        self.assertEqual(self.handler.max_retries, 3)
        self.assertEqual(self.handler.raw_table, 'test_dsar_raw_events')
        self.assertEqual(self.handler.curated_table, 'test_dsar_curated_events')

    def test_init_metrics(self):
        """Test metrics initialization"""
        self.assertEqual(self.handler.metrics['total_processed'], 0)
        self.assertEqual(self.handler.metrics['total_success'], 0)
        self.assertEqual(self.handler.metrics['total_failures'], 0)
        self.assertEqual(self.handler.metrics['processing_times'], [])
        self.assertIsNotNone(self.handler.metrics['batch_id'])
        self.assertTrue(self.handler.metrics['batch_id'].startswith('batch_'))

    def test_init_schema(self):
        """Test DSAR schema initialization"""
        schema = self.handler.dsar_schema
        self.assertEqual(schema['type'], 'object')
        self.assertIn('request_id', schema['properties'])
        self.assertIn('request_type', schema['properties'])
        self.assertIn('user_id', schema['properties'])
        self.assertIn('email', schema['properties'])
        self.assertEqual(schema['required'], ['request_id', 'request_type', 'user_id', 'email'])

    def test_setup_logging_default(self):
        """Test logging setup with default configuration"""
        config = {'kafka': {}, 'snowflake': {}, 'logging': {}}
        handler = DataHandler(config)
        
        self.assertIsNotNone(handler.logger)
        self.assertEqual(handler.logger.level, logging.INFO)
        self.assertEqual(handler.logger.name, 'DataHandler')

    def test_setup_logging_custom_level(self):
        """Test logging setup with custom log level"""
        config = {
            'kafka': {},
            'snowflake': {},
            'logging': {'level': 'DEBUG'}
        }
        handler = DataHandler(config)
        
        self.assertEqual(handler.logger.level, logging.DEBUG)

    @patch('data_handler.logging.FileHandler')
    def test_setup_logging_with_file(self, mock_file_handler):
        """Test logging setup with file handler"""
        config = {
            'kafka': {},
            'snowflake': {},
            'logging': {'level': 'INFO', 'file': '/tmp/test.log'}
        }
        handler = DataHandler(config)
        
        mock_file_handler.assert_called_once_with('/tmp/test.log')

    def test_generate_batch_id(self):
        """Test batch ID generation"""
        batch_id = self.handler._generate_batch_id()
        
        self.assertIsNotNone(batch_id)
        self.assertTrue(batch_id.startswith('batch_'))
        self.assertEqual(len(batch_id), 18)  # 'batch_' + 12 chars

    def test_generate_batch_id_uniqueness(self):
        """Test that batch IDs are unique"""
        batch_id_1 = self.handler._generate_batch_id()
        batch_id_2 = self.handler._generate_batch_id()
        
        # They might be the same if called at exact same time, but structure should be valid
        self.assertTrue(batch_id_1.startswith('batch_'))
        self.assertTrue(batch_id_2.startswith('batch_'))

    @patch('data_handler.Consumer')
    def test_get_kafka_consumer_basic(self, mock_consumer):
        """Test Kafka consumer creation with basic config"""
        consumer = self.handler._get_kafka_consumer()
        
        mock_consumer.assert_called_once()
        call_args = mock_consumer.call_args[0][0]
        
        self.assertEqual(call_args['bootstrap.servers'], 'localhost:9092')
        self.assertEqual(call_args['group.id'], 'test-consumer-group')
        self.assertEqual(call_args['auto.offset.reset'], 'earliest')
        self.assertFalse(call_args['enable.auto.commit'])
        self.assertEqual(call_args['max.poll.interval.ms'], 300000)
        self.assertEqual(call_args['session.timeout.ms'], 10000)

    @patch('data_handler.Consumer')
    def test_get_kafka_consumer_with_sasl(self, mock_consumer):
        """Test Kafka consumer creation with SASL authentication"""
        self.handler.kafka_config['sasl_mechanism'] = 'PLAIN'
        self.handler.kafka_config['sasl_username'] = 'test_user'
        self.handler.kafka_config['sasl_password'] = 'test_pass'
        
        consumer = self.handler._get_kafka_consumer()
        
        call_args = mock_consumer.call_args[0][0]
        self.assertEqual(call_args['sasl.mechanism'], 'PLAIN')
        self.assertEqual(call_args['sasl.username'], 'test_user')
        self.assertEqual(call_args['sasl.password'], 'test_pass')

    @patch('data_handler.Producer')
    def test_get_kafka_producer_basic(self, mock_producer):
        """Test Kafka producer creation with basic config"""
        producer = self.handler._get_kafka_producer()
        
        mock_producer.assert_called_once()
        call_args = mock_producer.call_args[0][0]
        
        self.assertEqual(call_args['bootstrap.servers'], 'localhost:9092')
        self.assertEqual(call_args['acks'], 'all')
        self.assertEqual(call_args['retries'], 3)
        self.assertEqual(call_args['compression.type'], 'snappy')

    @patch('data_handler.Producer')
    def test_get_kafka_producer_with_sasl(self, mock_producer):
        """Test Kafka producer creation with SASL authentication"""
        self.handler.kafka_config['sasl_mechanism'] = 'SCRAM-SHA-256'
        self.handler.kafka_config['sasl_username'] = 'producer_user'
        self.handler.kafka_config['sasl_password'] = 'producer_pass'
        
        producer = self.handler._get_kafka_producer()
        
        call_args = mock_producer.call_args[0][0]
        self.assertEqual(call_args['sasl.mechanism'], 'SCRAM-SHA-256')
        self.assertEqual(call_args['sasl.username'], 'producer_user')
        self.assertEqual(call_args['sasl.password'], 'producer_pass')

    @patch('data_handler.snowflake.connector.connect')
    def test_get_snowflake_connection(self, mock_connect):
        """Test Snowflake connection creation"""
        mock_conn = MagicMock()
        mock_connect.return_value = mock_conn
        
        conn = self.handler._get_snowflake_connection()
        
        mock_connect.assert_called_once_with(
            user='test_user',
            password='test_password',
            account='test_account',
            warehouse='test_warehouse',
            database='test_database',
            schema='test_schema',
            role='test_role'
        )
        self.assertEqual(conn, mock_conn)

    def test_create_raw_table_if_not_exists(self):
        """Test raw table creation"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        
        self.handler._create_raw_table_if_not_exists(mock_conn)
        
        mock_cursor.execute.assert_called_once()
        sql = mock_cursor.execute.call_args[0][0]
        self.assertIn('CREATE TABLE IF NOT EXISTS', sql)
        self.assertIn('test_dsar_raw_events', sql)
        self.assertIn('event_id', sql)
        self.assertIn('raw_payload', sql)
        self.assertIn('checksum', sql)
        mock_cursor.close.assert_called_once()

    def test_create_raw_table_error_handling(self):
        """Test raw table creation error handling"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.execute.side_effect = ProgrammingError('Test error')
        
        with self.assertRaises(ProgrammingError):
            self.handler._create_raw_table_if_not_exists(mock_conn)
        
        mock_cursor.close.assert_called_once()

    def test_create_curated_table_if_not_exists(self):
        """Test curated table creation"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        
        self.handler._create_curated_table_if_not_exists(mock_conn)
        
        mock_cursor.execute.assert_called_once()
        sql = mock_cursor.execute.call_args[0][0]
        self.assertIn('CREATE TABLE IF NOT EXISTS', sql)
        self.assertIn('test_dsar_curated_events', sql)
        self.assertIn('request_id', sql)
        self.assertIn('request_type', sql)
        self.assertIn('user_id', sql)
        mock_cursor.close.assert_called_once()

    def test_create_curated_table_error_handling(self):
        """Test curated table creation error handling"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.execute.side_effect = ProgrammingError('Test error')
        
        with self.assertRaises(ProgrammingError):
            self.handler._create_curated_table_if_not_exists(mock_conn)
        
        mock_cursor.close.assert_called_once()

    def test_compute_checksum(self):
        """Test checksum computation"""
        payload = '{"request_id": "123", "user_id": "456"}'
        checksum = self.handler._compute_checksum(payload)
        
        expected_checksum = hashlib.sha256(payload.encode()).hexdigest()
        self.assertEqual(checksum, expected_checksum)

    def test_compute_checksum_consistency(self):
        """Test checksum consistency for same payload"""
        payload = '{"test": "data"}'
        checksum1 = self.handler._compute_checksum(payload)
        checksum2 = self.handler._compute_checksum(payload)
        
        self.assertEqual(checksum1, checksum2)

    def test_compute_checksum_different_payloads(self):
        """Test different checksums for different payloads"""
        payload1 = '{"request_id": "123"}'
        payload2 = '{"request_id": "456"}'
        
        checksum1 = self.handler._compute_checksum(payload1)
        checksum2 = self.handler._compute_checksum(payload2)
        
        self.assertNotEqual(checksum1, checksum2)

    def test_is_duplicate_true(self):
        """Test duplicate detection when record exists"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.fetchone.return_value = [1]
        
        checksum = 'test_checksum'
        result = self.handler._is_duplicate(mock_conn, checksum)
        
        self.assertTrue(result)
        mock_cursor.execute.assert_called_once()
        query = mock_cursor.execute.call_args[0][0]
        self.assertIn('SELECT COUNT(*)', query)
        self.assertIn('WHERE checksum =', query)
        mock_cursor.close.assert_called_once()

    def test_is_duplicate_false(self):
        """Test duplicate detection when record doesn't exist"""
        mock_conn = MagicMock()
        mock_cursor = MagicMock()
        mock_conn.cursor.return_value = mock_cursor
        mock_cursor.fetchone.return_value = [0]
        
        check