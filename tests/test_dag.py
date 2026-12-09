import pytest
from dataops_engine import DAG, Task


def noop(_):
    return None


def test_topological_order_respects_dependencies():
    dag = DAG("x")
    dag.add_task(Task("a", noop))
    dag.add_task(Task("b", noop, dependencies=("a",)))
    dag.add_task(Task("c", noop, dependencies=("a",)))
    dag.add_task(Task("d", noop, dependencies=("b", "c")))
    order = dag.topological_order()
    assert order.index("a") < order.index("b")
    assert order.index("a") < order.index("c")
    assert order.index("b") < order.index("d")
    assert order.index("c") < order.index("d")


def test_unknown_dependency_rejected():
    dag = DAG("x")
    dag.add_task(Task("b", noop, dependencies=("missing",)))
    with pytest.raises(ValueError, match="unknown dependencies"):
        dag.validate()


def test_cycle_rejected():
    dag = DAG("cycle")
    dag.add_task(Task("a", noop, dependencies=("b",)))
    dag.add_task(Task("b", noop, dependencies=("a",)))
    with pytest.raises(ValueError, match="cycle"):
        dag.validate()


def test_duplicate_task_rejected():
    dag = DAG("x")
    dag.add_task(Task("a", noop))
    with pytest.raises(ValueError, match="Duplicate"):
        dag.add_task(Task("a", noop))


def test_self_dependency_rejected():
    with pytest.raises(ValueError, match="itself"):
        Task("a", noop, dependencies=("a",))
