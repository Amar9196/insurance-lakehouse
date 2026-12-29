"""The batch job (bronze -> silver -> gold -> dq_gate) runs end to end on the dev workspace."""
from acceptance.helpers import run_result, task_states


def test_batch_job_succeeds(batch_run):
    assert run_result(batch_run) == "SUCCESS", batch_run.state


def test_every_batch_task_succeeds(batch_run):
    states = task_states(batch_run)
    assert set(states) == {"bronze", "silver", "gold", "dq_gate"}
    assert states == dict.fromkeys(states, "SUCCESS")
