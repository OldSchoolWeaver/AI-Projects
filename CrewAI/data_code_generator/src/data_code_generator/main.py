#!/usr/bin/env python
import sys
import warnings
import os

from data_code_generator.crew import EngineeringTeam

warnings.filterwarnings("ignore", category=SyntaxWarning, module="pysbd")

# Ensure output directories exist before crew runs
os.makedirs('output/tests', exist_ok=True)

requirements = """
Build a production-grade Apache Airflow DAG in python with logging capability.
The workflow should have a module for a Kafka Ingestion, this module fetches DSAR events from Kafka topics. The Kafka consumer should support offset/watermark management, retry handling, failure recovery, and dead-letter/error handling. The module should persist raw Kafka payloads into a Snowflake raw/staging table. The ingestion process must be idempotent and ensure duplicate events are not written into Snowflake. Include structured logging, configuration driven setup, and batch processing support. The expected output is a Snowflake raw table containing DSAR events.
The workflow should have JSON Parser and Validation Module. This module should read raw DSAR payloads from the Snowflake staging table and convert them into a clean structured schema that can be loaded into a curated Snowflake table. The module should validate fields such as request_id, request_type, user_id, email, platform, and game_id. It should normalize data formats, handle malformed payloads, and support schema evolution. The expected output is a clean validated Snowflake table.
The workflow Kafka Acknowledgement and Monitoring Module. The module should publish acknowledgement events back to Kafka after DSAR processing is completed. The acknowledgement payload should contain request_id, processing status, batch_id, timestamps, and file_location for access requests. Include structured logging, metrics collection, monitoring dashboards, success/failure tracking, processing time metrics, and alerting integration. The expected output is Kafka acknowledgement events and end-to-end monitoring visibility.
"""

modules = {
    "kafka_ingestion": "kafka_ingestion.py",
    "json_parser": "json_parser.py",
    "kafka_ack": "kafka_ack.py"
}

module_name = "data_handler.py"
class_name = "DataHandler"


def run():
    """Run the engineering crew."""
    inputs = {
        'requirements': requirements,
        'module_name': module_name,
        'class_name': class_name,
        'modules': str(modules),
        'test_module_name': f"test_{module_name}"
    }

    try:
        print("\n🚀 Starting Engineering Team crew...\n")
        result = EngineeringTeam().crew().kickoff(inputs=inputs)
        print("\n✅ Crew completed successfully.")
        print(f"Final output preview:\n{str(result.raw)[:500]}")

    except Exception as e:
        print(f"\n❌ Crew failed: {e}")
        sys.exit(1)


if __name__ == "__main__":
    run()