"""Tests of the job state machine"""

import pytest

from DIRACCommon.WorkloadManagementSystem.Client import JobStatus


@pytest.mark.parametrize("candidate", [s for s in JobStatus.JOB_STATES if s != JobStatus.DELETED])
def test_deleted_is_terminal(candidate):
    """No status update can move a job out of Deleted"""
    res = JobStatus.JobsStateMachine(JobStatus.DELETED).getNextState(candidate)
    assert res["OK"], res
    assert res["Value"] == JobStatus.DELETED


@pytest.mark.parametrize("status", [JobStatus.DONE, JobStatus.FAILED, JobStatus.KILLED])
def test_final_states_can_be_deleted(status):
    res = JobStatus.JobsStateMachine(status).getNextState(JobStatus.DELETED)
    assert res["OK"], res
    assert res["Value"] == JobStatus.DELETED
