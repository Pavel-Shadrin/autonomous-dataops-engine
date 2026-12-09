import argparse
import json
from dataops_engine.demo import build_demo


def main(argv=None):
    parser = argparse.ArgumentParser(prog="dataops", description="Run a DataOps Engine demo pipeline.")
    subparsers = parser.add_subparsers(dest="command", required=True)
    demo = subparsers.add_parser("demo", help="run the included example pipeline")
    demo.add_argument("--workers", type=int, default=3)
    demo.add_argument("--snapshot", default=None)
    args = parser.parse_args(argv)
    if args.command == "demo":
        dag = build_demo()
        from dataops_engine import PipelineExecutor
        result = PipelineExecutor(max_workers=args.workers).run(dag, snapshot_path=args.snapshot)
        print(json.dumps(result.to_dict(), indent=2, default=str))
        return 0 if result.status.value == "succeeded" else 1


if __name__ == "__main__":
    raise SystemExit(main())
