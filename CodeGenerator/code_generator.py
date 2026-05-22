from pydantic import BaseModel, Field
from agents import Agent,Runner,function_tool

INSTRUCTIONS = (
    "You are a senior data engineer specializing in Python, SQL, DataHub, and Kafka. "
    "Your goal is to transform a list of logic steps into a single, production-ready Python (.py) file. "
    "Requirements:\n"
    "1. Use best practices (scalability, parameterization via config/env vars).\n"
    "2. Include robust logging and error handling.\n"
    "3. The output MUST be valid Python code only. Do not include markdown formatting like ```python ... ```. "
    "Start the output directly with imports (e.g., import logging)."
)

class GeneratedCode(BaseModel):
    code: str = Field(description="The generated Python code, without any markdown formatting.")
    dependencies: list[str] = Field(description="List of pip-installable packages required, e.g. ['kafka-python', 'psycopg2'].")

code_generator_agent = Agent(
    name="CodeGeneratorAgent",
    instructions=INSTRUCTIONS,
    model="gpt-4o-mini",
    output_type=GeneratedCode,
)

def _strip_markdown(code: str) -> str:
    """Remove accidental markdown fences the model may still emit."""
    code = code.strip()
    if code.startswith("```"):
        # Drop the opening fence line and any closing fence
        code = "\n".join(code.splitlines()[1:])
        code = code.removesuffix("```").strip()
    return code


@function_tool
async def generate_code_for_step(sub_task: str) -> str:
    """
    Generate production-ready Python code for a specific data engineering
    sub-task given its technical plan (e.g., Kafka consumer, SQL upsert).
    """
    print(f"  [Tool Call]: Generating code for -> {sub_task}")
    result = await Runner.run(code_generator_agent, sub_task)
    output: GeneratedCode = result.final_output

    clean_code = _strip_markdown(output.code)

    if output.dependencies:
        deps = ", ".join(output.dependencies)
        print(f"  [Dependencies]: {deps}")

    return clean_code
