import os
import re
from agents import Agent, Runner, function_tool
from pydantic import BaseModel, Field

INSTRUCTIONS = (
    "You are a senior Python test engineer specializing in data engineering systems. "
    "Given a Python script and its filepath, generate a comprehensive pytest test file. "
    "Requirements:\n"
    "1. Use pytest as the testing framework.\n"
    "2. Mock all external dependencies (Kafka, PostgreSQL, DataHub, APIs, env vars) "
    "using unittest.mock or pytest-mock. Never make real connections in tests.\n"
    "3. Cover these scenarios for each function/class:\n"
    "   - Happy path (expected inputs produce expected outputs)\n"
    "   - Edge cases (empty inputs, boundary values, large payloads)\n"
    "   - Failure cases (connection errors, malformed data, timeouts)\n"
    "4. Use fixtures for reusable setup (e.g., mock Kafka producer, mock DB connection).\n"
    "5. Each test must have a clear docstring explaining what it validates.\n"
    "6. Output MUST be valid Python code only — no markdown fences. "
    "Start directly with imports (e.g., import pytest)."
)


class GeneratedTests(BaseModel):
    code: str = Field(description="The generated pytest test code, without markdown formatting.")
    tested_functions: list[str] = Field(description="List of function/class names covered by the tests.")
    mocked_dependencies: list[str] = Field(description="List of external dependencies that are mocked.")


test_generator_agent = Agent(
    name="TestGeneratorAgent",
    instructions=INSTRUCTIONS,
    model="gpt-4o-mini",
    output_type=GeneratedTests,
)


def _strip_markdown(code: str) -> str:
    """Remove accidental markdown fences the model may still emit."""
    code = code.strip()
    if code.startswith("```"):
        code = "\n".join(code.splitlines()[1:])
        code = code.removesuffix("```").strip()
    return code


@function_tool
async def generate_tests_for_script(task_description: str, code_filepath: str) -> str:
    """
    Generate a pytest test file for a saved Python script. Reads the script
    from disk, generates comprehensive tests with mocked dependencies, and
    saves the test file alongside the original. Returns the test file path.
    """
    # Read the source code from disk so the agent sees the actual implementation
    if not os.path.exists(code_filepath):
        return f"Error: could not find source file at {code_filepath}"

    with open(code_filepath, "r", encoding="utf-8") as f:
        source_code = f.read()

    prompt = (
        f"Task description: {task_description}\n\n"
        f"Source file: {code_filepath}\n\n"
        f"Source code:\n{source_code}"
    )

    result = await Runner.run(test_generator_agent, prompt)
    output: GeneratedTests = result.final_output

    clean_code = _strip_markdown(output.code)

    # Derive test filename from the source filepath
    # e.g. generated/kafka_consumer.py -> generated/tests/test_kafka_consumer.py
    source_dir = os.path.dirname(code_filepath)
    source_filename = os.path.basename(code_filepath)
    test_dir = os.path.join(source_dir, "tests")
    os.makedirs(test_dir, exist_ok=True)

    test_filename = f"test_{source_filename}"
    test_filepath = os.path.join(test_dir, test_filename)

    # Handle collisions
    counter = 1
    while os.path.exists(test_filepath):
        name, ext = os.path.splitext(test_filename)
        test_filepath = os.path.join(test_dir, f"{name}_{counter}{ext}")
        counter += 1

    with open(test_filepath, "w", encoding="utf-8") as f:
        f.write(clean_code)

    print(f"  [Test Saved]: {test_filepath}")
    print(f"  [Functions Tested]: {', '.join(output.tested_functions)}")
    print(f"  [Mocked Dependencies]: {', '.join(output.mocked_dependencies)}")

    return test_filepath