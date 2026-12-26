"""Unit tests for ReqClient"""

from unittest.mock import MagicMock

import pytest

from DIRAC import S_OK
from DIRAC.RequestManagementSystem.Client import ReqClient as reqClientModule
from DIRAC.WorkloadManagementSystem.Client import JobMinorStatus, JobStatus

JOB_ID = 123


@pytest.fixture
def finalize(monkeypatch):
    """Finalize a Done request for a job in the given state, returning the result and the mocked JobDB"""

    def _finalize(status, minorStatus, loggingInfo=()):
        jobDB = MagicMock()
        jobDB.setJobParameter.return_value = S_OK()
        jobDB.setJobStatus.return_value = S_OK()
        jobDB.setJobApplicationStatus.return_value = S_OK()
        monitoring = MagicMock()
        monitoring.getJobSummary.return_value = S_OK({"Status": status, "MinorStatus": minorStatus})
        monitoring.getJobLoggingInfo.return_value = S_OK(list(loggingInfo))
        monkeypatch.setattr(reqClientModule, "_JobDBInteraction", lambda useCertificates: jobDB)
        monkeypatch.setattr(reqClientModule, "JobMonitoringClient", lambda **kwargs: monitoring)

        client = reqClientModule.ReqClient()
        monkeypatch.setattr(client, "getRequestStatus", lambda requestID: S_OK("Done"), raising=False)
        monkeypatch.setattr(client, "getDigest", lambda requestID: S_OK("digest"), raising=False)
        return client.finalizeRequest(1, JOB_ID), jobDB

    return _finalize


@pytest.mark.parametrize(
    "status, minorStatus",
    [
        (JobStatus.RESCHEDULED, "Input Data Resolution"),
        (JobStatus.RECEIVED, JobMinorStatus.RESCHEDULED),
        (JobStatus.SCOUTING, "Scouting"),
        (JobStatus.CHECKING, "JobScheduling"),
        (JobStatus.STAGING, "Request To Be Sent"),
        (JobStatus.WAITING, JobMinorStatus.PILOT_AGENT_SUBMISSION),
    ],
)
def test_finalizeRequest_rescheduledJob(finalize, status, minorStatus):
    """The status of a job which has been rescheduled is left untouched"""
    result, jobDB = finalize(status, minorStatus)
    assert result["OK"], result
    assert result["Value"] == ""
    jobDB.setJobParameter.assert_called_once_with(JOB_ID, "PendingRequest", "digest")
    jobDB.setJobStatus.assert_not_called()
    jobDB.setJobApplicationStatus.assert_not_called()


@pytest.mark.parametrize(
    "status, minorStatus, expected",
    [
        (JobStatus.COMPLETED, JobMinorStatus.PENDING_REQUESTS, JobStatus.DONE),
        (JobStatus.COMPLETED, JobMinorStatus.APP_ERRORS, JobStatus.FAILED),
        (JobStatus.COMPLETED, JobMinorStatus.MARKED_FOR_TERMINATION, JobStatus.KILLED),
        (JobStatus.RUNNING, "Application", ""),
        (JobStatus.FAILED, "Application Finished With Errors", ""),
    ],
)
def test_finalizeRequest(finalize, status, minorStatus, expected):
    """Jobs which have run get the "Requests done" minor status and, if Completed, their final status"""
    result, jobDB = finalize(status, minorStatus)
    assert result["OK"], result
    assert result["Value"] == expected
    jobDB.setJobStatus.assert_called_once_with(JOB_ID, expected, JobMinorStatus.REQUESTS_DONE, "RMS")


@pytest.mark.parametrize("previous", [JobStatus.RUNNING, JobStatus.SCOUTING])
def test_finalizeRequest_stalledJob(finalize, previous):
    """A Stalled job goes back to the status it had before"""
    loggingInfo = [(previous, "Application", "step 1"), (JobStatus.STALLED, "idem", "idem")]
    result, jobDB = finalize(JobStatus.STALLED, "Application", loggingInfo)
    assert result["OK"], result
    jobDB.setJobStatus.assert_called_once_with(JOB_ID, previous, JobMinorStatus.REQUESTS_DONE, "RMS")
    jobDB.setJobApplicationStatus.assert_called_once_with(JOB_ID, "step 1", "RMS")
