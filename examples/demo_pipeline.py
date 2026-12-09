"""Run the packaged end-to-end demonstration."""
from dataops_engine.demo import build_demo
from dataops_engine import PipelineExecutor

if __name__ == "__main__":
    result = PipelineExecutor(max_workers=3).run(
        build_demo(), snapshot_path="data/output/latest_run.json"
    )
    print(f"Pipeline: {result.dag_name}")
    print(f"Status: {result.status.value}")
    print(f"Outputs: {result.outputs}")
    print("Task states:", {name: state.value for name, state in result.task_statuses.items()})
