"""Tests for the RequestFinalizationAgent callbacks"""

from unittest.mock import MagicMock

import pytest

from DIRAC import S_ERROR, S_OK
from DIRAC.StorageManagementSystem.Agent import RequestFinalizationAgent as agentModule
from DIRAC.StorageManagementSystem.Agent.RequestFinalizationAgent import RequestFinalizationAgent

JSU_CALLBACK = "updateJobFromStager@WorkloadManagement/JobStateUpdate"


@pytest.fixture
def jsuClient(mocker):
    """Mock of the JobStateUpdateClient instance used for the WMS callbacks"""
    client = MagicMock()
    client.updateJobFromStager.return_value = S_OK()
    mocker.patch.dict(agentModule.CALLBACK_CLIENTS, {"WorkloadManagement/JobStateUpdate": lambda: client})
    return client


@pytest.fixture
def rfa(mocker):
    mocker.patch.object(agentModule.AgentModule, "__init__", return_value=None)
    agent = RequestFinalizationAgent(agentModule.AGENT_NAME, agentModule.AGENT_NAME)
    agent.stagerClient = MagicMock()
    agent.stagerClient.removeTasks.return_value = S_OK()
    return agent


def test_jobStateUpdateCallbackUsesDedicatedClient(rfa, jsuClient, mocker):
    """The WMS callback must go through JobStateUpdateClient so it can be routed to DiracX"""
    bareClient = mocker.patch.object(agentModule, "Client")
    rfa.stagerClient.getTasksWithStatus.return_value = S_OK({1: ("WorkloadManagement", JSU_CALLBACK, "1234")})

    assert rfa.callbackStagedTasks()["OK"]

    bareClient.assert_not_called()
    jsuClient.updateJobFromStager.assert_called_once_with(1234, "Done")
    rfa.stagerClient.removeTasks.assert_called_once_with([1])


def test_otherCallbacksUseGenericClient(rfa, jsuClient, mocker):
    bareClient = mocker.patch.object(agentModule, "Client")
    bareClient.return_value.myCallback.return_value = S_OK()
    rfa.stagerClient.getTasksWithStatus.return_value = S_OK({1: ("Other", "myCallback@Some/Service", "abc")})

    assert rfa.callbackStagedTasks()["OK"]

    bareClient.assert_called_once_with(url="Some/Service")
    bareClient.return_value.myCallback.assert_called_once_with("abc", "Done")
    jsuClient.updateJobFromStager.assert_not_called()
    rfa.stagerClient.removeTasks.assert_called_once_with([1])


@pytest.mark.parametrize("failure", [S_ERROR("Service unavailable"), NotImplementedError("No DiracX client")])
def test_failedCallbackDoesNotBlockOtherTasks(rfa, jsuClient, failure):
    """A failing callback, whether an error or an exception, must not stop the other tasks"""

    def updateJobFromStager(jobID, status):
        if jobID == 1:
            if isinstance(failure, Exception):
                raise failure
            return failure
        return S_OK()

    jsuClient.updateJobFromStager.side_effect = updateJobFromStager
    rfa.stagerClient.getTasksWithStatus.return_value = S_OK(
        {taskID: ("WorkloadManagement", JSU_CALLBACK, str(taskID)) for taskID in (1, 2, 3)}
    )

    assert rfa.callbackStagedTasks()["OK"]

    assert jsuClient.updateJobFromStager.call_count == 3
    # The failed task is kept so that the callback is retried in the next cycle
    rfa.stagerClient.removeTasks.assert_called_once_with([2, 3])


def test_failedTasksCallback(rfa, jsuClient):
    jsuClient.updateJobFromStager.side_effect = [S_ERROR("Service unavailable"), S_OK()]
    rfa.stagerClient.getTasksWithStatus.return_value = S_OK(
        {taskID: ("WorkloadManagement", JSU_CALLBACK, str(taskID)) for taskID in (1, 2)}
    )

    assert rfa.clearFailedTasks()["OK"]

    jsuClient.updateJobFromStager.assert_any_call(2, "Failed")
    rfa.stagerClient.removeTasks.assert_called_once_with([2])
