import os
import re
from agents import Agent, Runner, function_tool
from pydantic import BaseModel, Field

INSTRUCTIONS = (
    "You are a file naming specialist. Given a description of a data engineering task, "
    "generate a concise, lowercase, snake_case Python filename (without the .py extension). "
    "Examples: 'kafka_consumer', 'datahub_schema_mapper', 'postgres_upsert_sink'. "
    "Return only the filename, nothing else."
)


class FileName(BaseModel):
    name: str = Field(description="Snake_case filename without .py extension.")


file_namer_agent = Agent(
    name="FileNamerAgent",
    instructions=INSTRUCTIONS,
    model="gpt-4o-mini",
    output_type=FileName,
)


@function_tool
async def save_code_to_file(task_description: str, code: str) -> str:
    """
    Save generated Python code to a .py file. The filename is automatically
    derived from the task description. Returns the path of the saved file.
    """
    # Ask the agent for a clean filename
    result = await Runner.run(file_namer_agent, task_description)
    filename = result.final_output.name

    # Sanitize just in case the model adds an extension or spaces
    filename = re.sub(r"[^\w]", "_", filename).strip("_")
    filename = filename.removesuffix("_py")

    output_dir = "generated"
    os.makedirs(output_dir, exist_ok=True)
    filepath = os.path.join(output_dir, f"{filename}.py")

    # Handle filename collisions
    counter = 1
    while os.path.exists(filepath):
        filepath = os.path.join(output_dir, f"{filename}_{counter}.py")
        counter += 1

    with open(filepath, "w", encoding="utf-8") as f:
        f.write(code)

    print(f"  [File Saved]: {filepath}")
    return filepath