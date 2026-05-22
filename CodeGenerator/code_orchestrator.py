from agents import Agent,Runner, trace, gen_trace_id
from agents.exceptions import InputGuardrailTripwireTriggered, OutputGuardrailTripwireTriggered
from code_planner import plan_technical_step
from code_generator import generate_code_for_step
from file_generator import save_code_to_file
from test_generator import generate_tests_for_script
from code_guardrails import sensitive_credentials_guardrail,prompt_injection_guardrail
from dotenv import load_dotenv
import asyncio

load_dotenv(override=True)

master_agent= Agent(
    name="MasterOrchestrator",
    instructions=(
        "You are the Master Architect overseeing a data engineering project. "
        "You have four tools and must use them in strict order for EACH sub-task:\n\n"
        "1. 'plan_technical_step': Call with the sub-task description to produce a "
        "detailed technical execution plan.\n"
        "2. 'generate_code_for_step': Call with the resulting plan to generate "
        "production-ready Python code.\n"
        "3. 'save_code_to_file': Call with the sub-task description AND the generated "
        "code to persist it to disk. Note the returned filepath.\n"
        "4. 'generate_tests_for_script': Call with the sub-task description AND the "
        "filepath returned by 'save_code_to_file' to generate and save a pytest test file.\n\n"
        "Workflow per sub-task:\n"
        "  a. plan_technical_step(sub_task)               -> plan\n"
        "  b. generate_code_for_step(plan)                -> code\n"
        "  c. save_code_to_file(sub_task, code)           -> filepath\n"
        "  d. generate_tests_for_script(sub_task, filepath) -> test_filepath\n"
        "  e. Move to the next sub-task and repeat.\n\n"
        "After all sub-tasks are processed, produce a final summary containing:\n"
        "- A brief description of each sub-task\n"
        "- The filepath where its code was saved\n"
        "- The filepath where its tests were saved\n"
        "- Any dependencies identified\n"
        "- Any mocked dependencies used in tests\n"
    ),
    model="gpt-4o-mini",
    tools=[plan_technical_step,generate_code_for_step,save_code_to_file,generate_tests_for_script], # Passing the tools here!
    input_guardrails=[
        prompt_injection_guardrail,
    ],
    output_guardrails=[
        sensitive_credentials_guardrail,
    ],
)


class CodeOrchestrator:

    async def run(self,plan_items: list):
        trace_id=gen_trace_id()

        with trace("Code Generator", trace_id=trace_id):
            print("View Trace: https://platform.openai.com/traces/trace?trace_id={trace_id}")
            yield f"View Trace: https://platform.openai.com/traces/trace?trace_id={trace_id}"

            # Format the list into a readable string for the agent
            formatted_input = (
                "Process the following data engineering sub-tasks. "
                "For each one, strictly follow this four-step sequence:\n"
                "  1. plan_technical_step       -> get the plan\n"
                "  2. generate_code_for_step    -> get the code\n"
                "  3. save_code_to_file         -> persist code to disk, note the filepath\n"
                "  4. generate_tests_for_script -> generate and save pytest tests\n\n"
                "Sub-tasks:\n"
                + "\n".join(plan_items)
            )
            print(f"Master Agent processing {len(plan_items)} sub-tasks...")
            yield (
                f"🧠 Master Agent is planning, generating, saving, and testing "
                f"code for {len(plan_items)} sub-tasks..."
            )

            try:
                response = await Runner.run(
                    master_agent, 
                    formatted_input
                    )

                yield "✅ Orchestration Complete."
                yield f"\nFINAL PLAN:\n{response.final_output}"
            
            except InputGuardrailTripwireTriggered as e:
                yield f"⛔ Input rejected: {e.guardrail_result.output.output_info.reasoning}"

            except OutputGuardrailTripwireTriggered as e:
                yield f"⛔ Output blocked: {e.guardrail_result.output.output_info.reasoning}"    

async def runner():
    orchestrator = CodeOrchestrator()
    steps_list=[ 
    'Module 1 - Build a Python based Kafka Ingestion Layer that fetches DSAR events from Kafka topics. The Kafka consumer should support offset/watermark management, retry handling, failure recovery, and dead-letter/error handling. The module should persist raw Kafka payloads into a Snowflake raw/staging table. The ingestion process must be idempotent and ensure duplicate events are not written into Snowflake. Include structured logging, configuration driven setup, and batch processing support. The expected output is a Snowflake raw table containing DSAR events.',
    'Module 2 - Build a Python JSON Parser and Validation Module. This module should read raw DSAR payloads from the Snowflake staging table and convert them into a clean structured schema that can be loaded into a curated Snowflake table. The module should validate fields such as request_id, request_type, user_id, email, platform, and game_id. It should normalize data formats, handle malformed payloads, and support schema evolution. The expected output is a clean validated Snowflake table.',
    'Module 3 - Build a Python Deduplication and Request Filtering Module. This module should query audit tables and identify duplicate, completed, or in-progress DSAR requests. The module should ensure only valid and unprocessed requests move forward in the pipeline. Include efficient filtering logic, batch processing support, and audit state validation. The expected output is a filtered dataset containing only executable DSAR requests.',
    'Module 4 - Build a Python Batching and Grouping Engine that groups DSAR requests based on request_type, game_title, and platform. The module should generate batch IDs, maintain batch metadata, and optimize batch sizes for scalable processing. Include support for configurable batch sizing and parallel execution readiness. The expected output is a batch-level dataset with batch metadata.',
    'Module 5 - Build a Python Module to integrate with DataHub APIs and fetch metadata information for Snowflake tables and columns. The module should identify all tables and columns tagged as PII for a specific GameID and platform. The module should support API retries, pagination, metadata caching, and filtering logic. The output should be a Pandas DataFrame containing table_name, column_name, pii_tag, masking_rule, game_id, and platform.',
    'Module 6 - Build a Python Dynamic SQL Query Builder Module based on the metadata output from Module 5 and the user identifiers from Module 2. The module should dynamically generate Snowflake compatible SQL queries for DSAR access and deletion requests. It should support multiple tables, multiple columns, multiple identifiers, batch processing using IN clauses, and prevent SQL injection vulnerabilities. The expected output is a set of executable SQL queries.',
    'Module 7 - Build a Python Execution Engine that executes SQL queries on Snowflake and Databricks. The module should support Snowflake SQL execution, Databricks Spark job execution, transactional handling, retries, rollback support, batch execution, structured logging, execution metrics, and error handling. Include platform abstraction logic to support multiple execution backends. The expected output should include execution results, affected row counts, and execution audit logs.',
    'Module 8 - Build a Python Output Handling and Audit Module. For DSAR access requests, the module should generate CSV files, compress them into ZIP files, upload them to AWS S3, and store file locations in audit tables. The module should maintain detailed audit logs capturing request_id, batch_id, processing status, timestamps, execution details, and records affected. Include retention handling, structured logging, and failure recovery mechanisms. The expected output is S3 output files and audit logs.',
    'Module 9 - Build a production-grade Apache Airflow DAG that orchestrates Module 1 through Module 8. The DAG should support sequential execution, dynamic task mapping, batch-level parallelism, retry handling, SLA configuration, error logging, alerting capability, and task-level monitoring. The workflow should avoid passing large payloads through XCom and should use configuration driven execution. The DAG name should be dsar_processing_pipeline. The expected output is a fully working Airflow DAG capable of orchestrating the end-to-end DSAR processing workflow.',
    'Module 10 - Build a Kafka Acknowledgement and Monitoring Module. The module should publish acknowledgement events back to Kafka after DSAR processing is completed. The acknowledgement payload should contain request_id, processing status, batch_id, timestamps, and file_location for access requests. Include structured logging, metrics collection, monitoring dashboards, success/failure tracking, processing time metrics, and alerting integration. The expected output is Kafka acknowledgement events and end-to-end monitoring visibility.'   
    ]
    async for update in orchestrator.run(steps_list):
        print(f"[UI UPDATE]: {update}")


if __name__ == "__main__":
    # Example list of steps to feed your agent

    results=asyncio.run(runner())