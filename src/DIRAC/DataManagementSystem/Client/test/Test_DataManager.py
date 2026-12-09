"""Tests for catalog-only replica removal."""

from unittest.mock import MagicMock

import pytest

from DIRAC import S_ERROR, S_OK
from DIRAC.DataManagementSystem.Client.DataManager import DataManager


@pytest.fixture
def dataManager():
    manager = DataManager.__new__(DataManager)
    manager.log = MagicMock()
    manager.fileCatalog = MagicMock()
    manager._DataManager__removeCatalogReplica = MagicMock()
    return manager


@pytest.mark.parametrize(
    "catalogReplicas, entryRemoved",
    [
        ({"Test-SE": "protocol://storage.example/file"}, True),  # last replica
        ({"Test-SE": "protocol://storage.example/file", "Other-SE": "protocol://other.example/file"}, False),
        ({}, True),  # already a dangling LFN
    ],
)
def test_removeReplicaFromCatalogLastReplica(dataManager, catalogReplicas, entryRemoved):
    lfn = "/vo/file"
    dataManager.fileCatalog.getReplicas.return_value = S_OK({"Successful": {lfn: catalogReplicas}, "Failed": {}})
    dataManager._DataManager__removeCatalogReplica.return_value = S_OK({"Successful": {lfn: True}, "Failed": {}})
    dataManager.fileCatalog.removeFile.return_value = S_OK({"Successful": {lfn: True}, "Failed": {}})

    result = dataManager.removeReplicaFromCatalog("Test-SE", lfn)

    assert result == S_OK({"Successful": {lfn: True}, "Failed": {}})
    dataManager.fileCatalog.getReplicas.assert_called_once_with([lfn], allStatus=True)
    if entryRemoved:
        dataManager.fileCatalog.removeFile.assert_called_once_with([lfn])
    else:
        dataManager.fileCatalog.removeFile.assert_not_called()


def test_removeReplicaFromCatalogNoReplicaAtSE(dataManager):
    lfn = "/vo/file"
    dataManager.fileCatalog.getReplicas.return_value = S_OK(
        {"Successful": {lfn: {"Other-SE": "protocol://other.example/file"}}, "Failed": {}}
    )

    result = dataManager.removeReplicaFromCatalog("Test-SE", lfn)

    assert result == S_OK({"Successful": {}, "Failed": {lfn: "No replica at Test-SE"}})
    dataManager._DataManager__removeCatalogReplica.assert_not_called()
    dataManager.fileCatalog.removeFile.assert_not_called()


@pytest.mark.parametrize(
    "cleanupResult",
    [S_ERROR("Catalog unavailable"), S_OK({"Successful": {}, "Failed": {"/vo/file": "Permission denied"}})],
)
def test_removeReplicaFromCatalogCleanupFailure(dataManager, cleanupResult):
    lfn = "/vo/file"
    dataManager.fileCatalog.getReplicas.return_value = S_OK(
        {"Successful": {lfn: {"Test-SE": "protocol://storage.example/file"}}, "Failed": {}}
    )
    dataManager._DataManager__removeCatalogReplica.return_value = S_OK({"Successful": {lfn: True}, "Failed": {}})
    dataManager.fileCatalog.removeFile.return_value = cleanupResult

    result = dataManager.removeReplicaFromCatalog("Test-SE", lfn)

    assert result["OK"]
    assert lfn in result["Value"]["Failed"]
    assert lfn not in result["Value"]["Successful"]


def test_removeReplicaFromCatalogLastReplicaRemovalFailure(dataManager):
    """A failed removal of the last replica must not trigger cleanup of the (still-existing) entry."""
    lfn = "/vo/file"
    dataManager.fileCatalog.getReplicas.return_value = S_OK(
        {"Successful": {lfn: {"Test-SE": "protocol://storage.example/file"}}, "Failed": {}}
    )
    dataManager._DataManager__removeCatalogReplica.return_value = S_OK(
        {"Successful": {}, "Failed": {lfn: "Permission denied"}}
    )

    result = dataManager.removeReplicaFromCatalog("Test-SE", lfn)

    assert result == S_OK({"Successful": {}, "Failed": {lfn: "Permission denied"}})
    dataManager.fileCatalog.removeFile.assert_not_called()
