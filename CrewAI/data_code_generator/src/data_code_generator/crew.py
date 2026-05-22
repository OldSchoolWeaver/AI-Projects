import os
import re
from crewai import Agent, Crew, Process, Task
from crewai.project import CrewBase, agent, crew, task
 
 
def save_task_output(filename: str, fallback_dir: str = "output"):
    """Returns a callback that saves task output to disk, parsing ### FILE: blocks if present."""
    def callback(task_output):
        raw = task_output.raw if hasattr(task_output, 'raw') else str(task_output)
 
        # Try to parse ### FILE: blocks first
        pattern = r'### FILE: (.+?)\n(.*?)(?=### FILE: |\Z)'
        matches = re.findall(pattern, raw, re.DOTALL)
 
        if matches:
            for filepath, content in matches:
                filepath = filepath.strip()
                os.makedirs(os.path.dirname(filepath) or fallback_dir, exist_ok=True)
                with open(filepath, 'w') as f:
                    f.write(content.strip())
                print(f"✅ Saved: {filepath}")
        else:
            # No FILE blocks — save raw output directly
            os.makedirs(fallback_dir, exist_ok=True)
            filepath = os.path.join(fallback_dir, filename)
            with open(filepath, 'w') as f:
                f.write(raw.strip())
            print(f"✅ Saved: {filepath}")
 
    return callback


@CrewBase
class EngineeringTeam():
    """EngineeringTeam crew"""
 
    agents_config = 'config/agents.yaml'
    tasks_config = 'config/tasks.yaml'
 
    @agent
    def engineering_lead(self) -> Agent:
        return Agent(
            config=self.agents_config['engineering_lead'],
            verbose=True,
        )
 
    @agent
    def data_engineer(self) -> Agent:
        return Agent(
            config=self.agents_config['data_engineer'],
            verbose=True,
            allow_code_execution=True,
            code_execution_mode="safe",
            max_execution_time=500,
            max_retry_limit=3
        )
 
    @agent
    def test_engineer(self) -> Agent:
        return Agent(
            config=self.agents_config['test_engineer'],
            verbose=True,
            allow_code_execution=True,
            code_execution_mode="safe",
            max_execution_time=500,
            max_retry_limit=3
        )
 
    @task
    def design_task(self) -> Task:
        return Task(
            config=self.tasks_config['design_task'],
            callback=save_task_output("data_handler_design.md", "output")
        )
 
    @task
    def code_task(self) -> Task:
        return Task(
            config=self.tasks_config['code_task'],
            callback=save_task_output("data_handler.py", "output")
        )
 
    @task
    def test_task(self) -> Task:
        return Task(
            config=self.tasks_config['test_task'],
            callback=save_task_output("test_data_handler.py", "output/tests")
        )
 
    @crew
    def crew(self) -> Crew:
        return Crew(
            agents=self.agents,
            tasks=self.tasks,
            process=Process.sequential,
            verbose=True,
            max_rpm=10,
        )