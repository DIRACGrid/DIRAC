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
