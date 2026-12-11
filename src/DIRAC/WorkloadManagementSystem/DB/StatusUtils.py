from DIRAC import S_ERROR, S_OK, gLogger
from DIRAC.Core.Utilities.List import breakListIntoChunks
from DIRAC.Core.Utilities.ObjectLoader import ObjectLoader
from DIRAC.WorkloadManagementSystem.Client import JobStatus
from DIRAC.WorkloadManagementSystem.Service.JobPolicy import RIGHT_DELETE, RIGHT_KILL
from DIRAC.WorkloadManagementSystem.Utilities.jobAdministration import _filterJobStateTransition

# Maximum number of jobs killed or deleted with a single set of statements
BULK_CHUNK_SIZE = 1000


def _deleteJobs(jobIDs, force=False, *, jobdb, taskqueuedb):
    """Set the status of several jobs to "Deleted" and remove them from the TaskQueue

    :param list jobIDs: job IDs
    :return: S_OK()/S_ERROR()
    """
    result = jobdb.setJobAttributes(
        jobIDs, ["Status", "MinorStatus"], [JobStatus.DELETED, "Checking accounting"], update=True, force=force
    )
    if not result["OK"]:
        gLogger.warn("Failed to set jobs Deleted status", result["Message"])
        return result
    gLogger.verbose("Jobs deleted", str(jobIDs))

    if not (result := taskqueuedb.deleteJobs(jobIDs))["OK"]:
        gLogger.warn("Failed to delete jobs from the TaskQueue", result["Message"])

    return S_OK()


def _killJobs(jobIDs, sendKillCommand=True, force=False, *, jobdb, taskqueuedb):
    """Kill several jobs

    :param list jobIDs: job IDs
    :param bool sendKillCommand: send kill command

    :return: S_OK()/S_ERROR()
    """
    if sendKillCommand:
        if not (result := jobdb.setJobsCommand(jobIDs, "Kill"))["OK"]:
            gLogger.warn("Failed to set jobs Kill command", result["Message"])
            return result

    result = jobdb.setJobAttributes(
        jobIDs, ["Status", "MinorStatus"], [JobStatus.KILLED, "Marked for termination"], update=True, force=force
    )
    if not result["OK"]:
        gLogger.warn("Failed to set jobs Killed status", result["Message"])
        return result
    gLogger.info("Jobs marked for termination", f"(n={len(jobIDs)})")
    gLogger.verbose("Jobs marked for termination", str(jobIDs))
    if not (result := taskqueuedb.deleteJobs(jobIDs))["OK"]:
        gLogger.warn("Failed to delete jobs from the TaskQueue", result["Message"])

    return S_OK()


def kill_delete_jobs(
    right,
    validJobList,
    nonauthJobList=[],
    force=False,
    *,
    jobdb=None,
    taskqueuedb=None,
    pilotagentsdb=None,
    storagemanagementdb=None,
):
    """Kill (== set the status to "KILLED") or delete (== set the status to "DELETED") jobs as necessary

    :param str right: RIGHT_KILL or RIGHT_DELETE
    :param pilotagentsdb: unused, kept for backward compatibility

    :return: S_OK()/S_ERROR()
    """
    if jobdb is None:
        result = ObjectLoader().loadObject("WorkloadManagementSystem.DB.JobDB", "JobDB")
        if not result["OK"]:
            return result
        jobdb = result["Value"]()
    if taskqueuedb is None:
        result = ObjectLoader().loadObject("WorkloadManagementSystem.DB.TaskQueueDB", "TaskQueueDB")
        if not result["OK"]:
            return result
        taskqueuedb = result["Value"]()

    badIDs = []

    killJobList = []
    deleteJobList = []
    if validJobList:
        result = jobdb.getJobsAttributes(validJobList, ["Status"])
        if not result["OK"]:
            return result
        jobStates = result["Value"]

        # Get the jobs allowed to transition to the Killed state
        killJobList.extend(_filterJobStateTransition(jobStates, JobStatus.KILLED))

        if right == RIGHT_DELETE:
            # Get the jobs allowed to transition to the Deleted state
            deleteJobList.extend(_filterJobStateTransition(jobStates, JobStatus.DELETED))

        # Sorted chunks bound the statement sizes, limit the effect of a failure to one chunk
        # and make concurrent requests on overlapping jobs lock them in the same order
        for chunk in breakListIntoChunks(sorted(killJobList), BULK_CHUNK_SIZE):
            result = _killJobs(chunk, force=force, jobdb=jobdb, taskqueuedb=taskqueuedb)
            if not result["OK"]:
                badIDs.extend(chunk)

        for chunk in breakListIntoChunks(sorted(deleteJobList), BULK_CHUNK_SIZE):
            result = _deleteJobs(chunk, force=force, jobdb=jobdb, taskqueuedb=taskqueuedb)
            if not result["OK"]:
                badIDs.extend(chunk)

        # Look for jobs that are in the Staging state to send kill signal to the stager
        stagingJobList = [jobID for jobID, sDict in jobStates.items() if sDict["Status"] == JobStatus.STAGING]

        if stagingJobList:
            if storagemanagementdb is None:
                result = ObjectLoader().loadObject(
                    "StorageManagementSystem.DB.StorageManagementDB", "StorageManagementDB"
                )
                if not result["OK"]:
                    return result
                storagemanagementdb = result["Value"]()

            gLogger.info("Going to send killing signal to stager as well!")
            result = storagemanagementdb.killTasksBySourceTaskID(stagingJobList)
            if not result["OK"]:
                gLogger.warn("Failed to kill some Stager tasks", result["Message"])

    if nonauthJobList or badIDs:
        result = S_ERROR("Some jobs failed deletion")
        if nonauthJobList:
            gLogger.warn("Non-authorized JobIDs won't be deleted", str(nonauthJobList))
            result["NonauthorizedJobIDs"] = nonauthJobList
        if badIDs:
            gLogger.warn("JobIDs failed to be deleted", str(badIDs))
            result["FailedJobIDs"] = badIDs
        return result

    jobsList = killJobList if right == RIGHT_KILL else deleteJobList
    return S_OK(jobsList)
