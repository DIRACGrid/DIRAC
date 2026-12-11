""" unit test (pytest) of JobAdministration module
"""

from unittest.mock import MagicMock

import pytest

# sut
from DIRAC.WorkloadManagementSystem.DB.StatusUtils import kill_delete_jobs


@pytest.mark.parametrize(
    "jobIDs_list, right",
    [
        ([], "Kill"),
        ([], "Delete"),
        (1, "Kill"),
        ([1, 2], "Kill"),
    ],
)
def test___kill_delete_jobs(mocker, jobIDs_list, right):
    # Mock ObjectLoader to return mock DB instances
    mockJobDB = MagicMock()
    mockTaskQueueDB = MagicMock()
    mockPilotAgentsDB = MagicMock()
    mockStorageManagementDB = MagicMock()

    def mock_load_object(module_path, class_name):
        mocks = {
            "JobDB": mockJobDB,
            "TaskQueueDB": mockTaskQueueDB,
            "PilotAgentsDB": mockPilotAgentsDB,
            "StorageManagementDB": mockStorageManagementDB,
        }
        return {"OK": True, "Value": lambda: mocks[class_name]}

    mocker.patch(
        "DIRAC.WorkloadManagementSystem.DB.StatusUtils.ObjectLoader.loadObject",
        side_effect=mock_load_object,
    )

    res = kill_delete_jobs(right, jobIDs_list)
    assert res["OK"]


def test_kill_delete_jobs_bulk():
    """Kill and delete are done with one call per DB operation, not one per job"""
    mockJobDB = MagicMock()
    mockTaskQueueDB = MagicMock()
    mockStorageManagementDB = MagicMock()
    mockJobDB.getJobsAttributes.return_value = {
        "OK": True,
        "Value": {
            1: {"Status": "Running"},
            2: {"Status": "Waiting"},
            3: {"Status": "Done"},
            4: {"Status": "Staging"},
        },
    }

    res = kill_delete_jobs(
        "Delete",
        [1, 2, 3, 4],
        jobdb=mockJobDB,
        taskqueuedb=mockTaskQueueDB,
        storagemanagementdb=mockStorageManagementDB,
    )

    assert res["OK"]
    assert sorted(res["Value"]) == [2, 3]
    mockJobDB.setJobsCommand.assert_called_once_with([1, 2, 4], "Kill")
    assert mockJobDB.setJobAttributes.call_count == 2
    killCall, deleteCall = mockJobDB.setJobAttributes.call_args_list
    assert killCall.args == ([1, 2, 4], ["Status", "MinorStatus"], ["Killed", "Marked for termination"])
    assert deleteCall.args == ([2, 3], ["Status", "MinorStatus"], ["Deleted", "Checking accounting"])
    assert mockTaskQueueDB.deleteJobs.call_count == 2
    mockStorageManagementDB.killTasksBySourceTaskID.assert_called_once_with([4])


def _mockDBs(states):
    mockJobDB = MagicMock()
    mockJobDB.getJobsAttributes.return_value = {
        "OK": True,
        "Value": {jobID: {"Status": status} for jobID, status in states.items()},
    }
    mockJobDB.setJobsCommand.return_value = {"OK": True, "Value": 0}
    mockJobDB.setJobAttributes.return_value = {"OK": True, "Value": 0}
    mockTaskQueueDB = MagicMock()
    mockTaskQueueDB.deleteJobs.return_value = {"OK": True, "Value": []}
    return mockJobDB, mockTaskQueueDB


def test_kill_delete_jobs_skips_deleted_and_final_jobs():
    """Deleted jobs are never killed again; Done jobs cannot be killed"""
    mockJobDB, mockTaskQueueDB = _mockDBs({1: "Deleted", 2: "Done", 3: "Running"})

    res = kill_delete_jobs("Kill", [1, 2, 3], jobdb=mockJobDB, taskqueuedb=mockTaskQueueDB)

    assert res["OK"]
    assert res["Value"] == [3]
    mockJobDB.setJobsCommand.assert_called_once_with([3], "Kill")


def test_kill_delete_jobs_chunks(mocker):
    """Jobs are processed in sorted chunks, so a failure only affects its own chunk"""
    mocker.patch("DIRAC.WorkloadManagementSystem.DB.StatusUtils.BULK_CHUNK_SIZE", 2)
    mockJobDB, mockTaskQueueDB = _mockDBs({5: "Running", 1: "Running", 4: "Running", 2: "Running", 3: "Running"})
    mockJobDB.setJobsCommand.side_effect = lambda jobIDs, command: (
        {"OK": False, "Message": "boom"} if 3 in jobIDs else {"OK": True, "Value": len(jobIDs)}
    )

    res = kill_delete_jobs("Kill", [5, 1, 4, 2, 3], jobdb=mockJobDB, taskqueuedb=mockTaskQueueDB)

    assert not res["OK"]
    assert res["FailedJobIDs"] == [3, 4]
    assert [c.args[0] for c in mockJobDB.setJobsCommand.call_args_list] == [[1, 2], [3, 4], [5]]
    assert [c.args[0] for c in mockJobDB.setJobAttributes.call_args_list] == [[1, 2], [5]]


@pytest.mark.parametrize("right", ["Kill", "Delete"])
def test_kill_delete_jobs_status_update_failure(right):
    """A failed status update is reported, not hidden behind S_OK"""
    mockJobDB, mockTaskQueueDB = _mockDBs({1: "Running", 2: "Done"})
    mockJobDB.setJobAttributes.return_value = {"OK": False, "Message": "deadlock"}

    res = kill_delete_jobs(right, [1, 2], jobdb=mockJobDB, taskqueuedb=mockTaskQueueDB)

    assert not res["OK"]
    assert res["FailedJobIDs"] == ([1] if right == "Kill" else [1, 2])
    mockTaskQueueDB.deleteJobs.assert_not_called()
