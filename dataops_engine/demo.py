from dataops_engine import DAG, Task, PipelineExecutor


def load_source(_context):
    return [
        {"id": 1, "region": "north", "amount": 120},
        {"id": 2, "region": "south", "amount": 80},
        {"id": 3, "region": "north", "amount": 150},
        {"id": 4, "region": "west", "amount": 90},
    ]


def validate_source(context):
    rows = context.result("load_source")
    if not rows or any(row["amount"] < 0 for row in rows):
        raise ValueError("Source data failed validation")
    return {"rows_checked": len(rows), "valid": True}


def aggregate_by_region(context):
    rows = context.result("load_source")
    totals = {}
    for row in rows:
        totals[row["region"]] = totals.get(row["region"], 0) + row["amount"]
    return totals


def build_report(context):
    totals = context.result("aggregate_by_region")
    validation = context.result("validate_source")
    return {
        "validation": validation,
        "regional_totals": totals,
        "grand_total": sum(totals.values()),
    }


def build_demo():
    dag = DAG("regional_sales_pipeline")
    dag.add_task(Task("load_source", load_source, tags=("ingestion",)))
    dag.add_task(Task("validate_source", validate_source, dependencies=("load_source",),
                      tags=("quality",)))
    dag.add_task(Task("aggregate_by_region", aggregate_by_region,
                      dependencies=("load_source",), tags=("transformation",)))
    dag.add_task(Task("build_report", build_report,
                      dependencies=("validate_source", "aggregate_by_region"),
                      tags=("reporting",)))
    return dag


