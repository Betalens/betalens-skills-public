"""A reviewed GPU continuation must not restart or silently replace its dataset."""
import importlib.util
from pathlib import Path
import sys
from types import SimpleNamespace

import pytest

from factor_runtime.image_trend.artifacts import write_json

TOOLS = Path(__file__).parents[1] / "scripts/database_acceptance"
sys.path.insert(0, str(TOOLS))
spec = importlib.util.spec_from_file_location("image_trend_handoff", TOOLS / "resume_image_trend_after_dataset.py")
handoff = importlib.util.module_from_spec(spec)
spec.loader.exec_module(handoff)


def producer(tmp_path, state="running"):
    path = tmp_path / "producer.json"
    write_json(path, {"pid": 7, "started_at": "start", "source_hash": "source", "state": state})
    return path


def test_waits_for_publication_and_runs_guards_each_time(tmp_path):
    dataset = tmp_path / "dataset"
    events = []
    handoff.wait_for_dataset(dataset, producer(tmp_path), {"pid": 7},
        check=lambda: events.append("check"), heartbeat=lambda: events.append("heartbeat"),
        sleep=lambda _: dataset.mkdir(), alive=lambda _: True)
    assert events == ["check", "heartbeat", "check"]


@pytest.mark.parametrize("state,alive,error", [
    ("running", False, "exited before publication"),
    ("failed", True, "failed before publication"),
])
def test_abandoned_producer_never_causes_a_rebuild(tmp_path, state, alive, error):
    dataset = tmp_path / "dataset"
    with pytest.raises(RuntimeError, match=error):
        handoff.wait_for_dataset(dataset, producer(tmp_path, state), {"pid": 7},
            check=lambda: None, heartbeat=lambda: None, alive=lambda _: alive)
    assert not dataset.exists()


def test_source_drift_blocks_even_a_published_dataset(tmp_path):
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    def changed():
        raise RuntimeError("reviewed source changed")
    with pytest.raises(RuntimeError, match="reviewed source"):
        handoff.wait_for_dataset(dataset, producer(tmp_path), {"pid": 7},
            check=changed, heartbeat=lambda: None)


def test_replaced_producer_is_rejected(tmp_path):
    path = producer(tmp_path)
    def replace(_):
        write_json(path, {"pid": 8, "started_at": "new", "source_hash": "source", "state": "running"})
    with pytest.raises(RuntimeError, match="identity changed"):
        handoff.wait_for_dataset(tmp_path / "dataset", path, {"pid": 7},
            check=lambda: None, heartbeat=lambda: None, sleep=replace, alive=lambda _: True)


def test_published_dataset_survives_the_old_workflow_source_guard(tmp_path):
    dataset = tmp_path / "dataset"
    dataset.mkdir()
    handoff.wait_for_dataset(dataset, producer(tmp_path, "failed"), None,
        check=lambda: None, heartbeat=lambda: None, alive=lambda _: False)


def test_continuation_cannot_wait_for_a_different_runtime_directory(tmp_path, monkeypatch):
    from factor_runtime.image_trend import artifacts
    producer_status = producer(tmp_path)
    (tmp_path / "workflow_config.yaml").write_text("research:\n  dataset_dir: /producer/dataset\n")
    output = tmp_path / "new_output"
    monkeypatch.setattr(artifacts, "load_config", lambda *a: {"research": {
        "checkpoint_dir": str(output / "checkpoints"), "dataset_dir": str(tmp_path / "wrong/dataset")}})
    with pytest.raises(ValueError, match="producer's frozen config"):
        handoff.resume(SimpleNamespace(config=str(tmp_path / "new.yaml"), producer_status=str(producer_status)))
    assert not output.exists()
