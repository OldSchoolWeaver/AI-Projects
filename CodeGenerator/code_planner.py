from pydantic import BaseModel, Field
from agents import Agent,Runner,function_tool

INSTRUCTIONS = f"You are a senior data enginner. Given a task, come up with a set of steps to generate code to complete the task. \
.output a precise, step-by-step technical execution plan.. Be as precise as possible. "


class PlannedStep(BaseModel):
    step_number: int = Field(description="The order of this step in the plan.")
    description: str = Field(description="A precise technical description of the step.")

class PlannedItem(BaseModel):
    steps: list[PlannedStep] = Field(description="Ordered list of technical steps for the plan.")

code_planner_agent = Agent(
    name="CodePlannerAgent",
    instructions=INSTRUCTIONS,
    model="gpt-4o-mini",
    output_type=PlannedItem,
)

@function_tool  # Add this decorator
async def plan_technical_step(sub_task:str) -> str:
    """
    Use this tool to generate a detailed technical plan for a specific 
    data engineering sub-task (e.g., Kafka connection, SQL schema).
    """
    print(f"  [Tool Call]: Planning step -> {sub_task}")
    result = await Runner.run(code_planner_agent, sub_task)
    steps = result.final_output.steps
    return "\n".join(f"{s.step_number}. {s.description}" for s in steps)


