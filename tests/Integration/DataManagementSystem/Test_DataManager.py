"""This module contains tests for the DataManager client.

The tests upload files, remove them, replicate them, check metadata calls, and cleanDirectory

Requirements:

* Running FileCatalog instance, containing an LFN folder '/Jenkins', writable by the jenkins_user proxy
* Two running StorageElements SE-1 and SE-2
* A jenkins_user proxy

"""
import os
import tempfile
import time
import sys

import pytest

import DIRAC

DIRAC.initialize()  # Initialize configuration

from DIRAC.DataManagementSystem.Client.DataManager import DataManager
from DIRAC.Resources.Catalog.FileCatalog import FileCatalog
from DIRAC.Core.Utilities.File import makeGuid
from DIRAC.Core.Utilities.ReturnValues import returnSingleResult
from DIRAC.Core.Security.ProxyInfo import getProxyInfo
from DIRAC.ConfigurationSystem.Client.Helpers.Registry import getVOForGroup


@pytest.fixture(scope="module")
def dm():
    return DataManager()


@pytest.fixture(scope="module")
def fc():
    return FileCatalog()


try:
    res = getProxyInfo()
    if not res["OK"]:
        raise Exception(res["Message"])

    proxyInfo = res["Value"]
    username = proxyInfo["username"]
    vo = getVOForGroup(proxyInfo["group"])

    if not vo:
        raise ValueError("Proxy has no VO")

    DESTINATION_PATH = f"/{vo}/test/unit-test/DataManager/"

except Exception as e:  # pylint: disable=broad-except
    print(repr(e))
    sys.exit(2)


@pytest.fixture
def tempFile():
    """Create unique temprary file, will be cleaned up at the end."""
    theTemp = tempfile.NamedTemporaryFile("w")
    theTemp.write(str(time.time()))
    theTemp.seek(0)  # write the characters to file
    yield theTemp.name
    theTemp.close()


def assertResult(res, lfn, sub="Successful"):
    """Check if lfn is in Successful or Failed, given by sub."""
    assert res["OK"], res.get("Message", "All OK")
    assert sub in res["Value"]
    assert lfn in res["Value"][sub]
    assert res["Value"][sub][lfn]


def assertIsDir(isDir, trueOrFalse):
    """Check if directory exists or not."""
    assert isDir["OK"], isDir.get("Message", "ALL OK")
    single = returnSingleResult(isDir)
    assert single["OK"], str(single)
    assert single["Value"] is trueOrFalse


def test_putAndRegister(dm, tempFile):
    print(
        "\n\n#########################################################"
        "################\n\n\t\t\tPut and register test\n"
    )
    lfn = os.path.join(DESTINATION_PATH, f"putAndRegister/testFile.{time.time()}")
    diracSE = "SE-1"
    putRes = dm.putAndRegister(lfn, tempFile, diracSE)
    removeRes = dm.removeFile(lfn)

    # Check that the put was successful
    assertResult(putRes, lfn)
    # Check that the removal was successful
    assertResult(removeRes, lfn)


def test_putAndRegisterReplicate(dm, tempFile):
    print(
        "\n\n#########################################################" "################\n\n\t\t\tReplication test\n"
    )
    lfn = os.path.join(DESTINATION_PATH, f"putAndRegisterReplicate/testFile.{time.time()}")
    diracSE = "SE-1"
    putRes = dm.putAndRegister(lfn, tempFile, diracSE)
    replicateRes = dm.replicateAndRegister(lfn, "SE-2")  # ,sourceSE='',destPath='',localCache='')
    removeRes = dm.removeFile(lfn)

    # Check that the put was successful
    assertResult(putRes, lfn)
    # Check that the replicate was successful
    assertResult(replicateRes, lfn)
    # Check that the removal was successful
    assertResult(removeRes, lfn)


def test_putAndRegisterGetReplicaMetadata(dm, tempFile):
    print(
        "\n\n#########################################################" "################\n\n\t\t\tGet metadata test\n"
    )
    lfn = os.path.join(DESTINATION_PATH, f"putAndRegisterGetReplicaMetadata/testFile.{time.time()}")
    diracSE = "SE-1"
    putRes = dm.putAndRegister(lfn, tempFile, diracSE)
    metadataRes = dm.getReplicaMetadata(lfn, diracSE)
    removeRes = dm.removeFile(lfn)

    # Check that the put was successful
    assertResult(putRes, lfn)
    # Check that the metadata query was successful
    assertResult(metadataRes, lfn)
    metadataDict = metadataRes["Value"]["Successful"][lfn]
    for key in ["Cached", "Migrated", "Size"]:
        assert key in metadataDict
    # Check that the removal was successful
    assertResult(removeRes, lfn)


def test_putAndRegsiterGetAccessUrl(dm, tempFile):
    print(
        "\n\n#########################################################"
        "################\n\n\t\t\tGet Access Url test\n"
    )
    lfn = os.path.join(DESTINATION_PATH, f"putAndRegisterGetAccessUrl/testFile.{time.time()}")
    diracSE = "SE-1"
    putRes = dm.putAndRegister(lfn, tempFile, diracSE)
    getAccessUrlRes = dm.getReplicaAccessUrl(lfn, diracSE)
    print(getAccessUrlRes)
    removeRes = dm.removeFile(lfn)
    assertResult(putRes, lfn)
    assertResult(getAccessUrlRes, lfn)
    assertResult(removeRes, lfn)


def test_putAndRegisterRemoveReplica(dm, tempFile):
    print(
        "\n\n#########################################################"
        "################\n\n\t\t\tRemove replica test\n"
    )
    lfn = os.path.join(DESTINATION_PATH, f"putAndRegisterRemoveReplica/testFile.{time.time()}")
    diracSE = "SE-1"
    putRes = dm.putAndRegister(lfn, tempFile, diracSE)
    removeReplicaRes = dm.removeReplica(diracSE, lfn)
    removeRes = dm.removeFile(lfn)

    # Check that the put was successful
    assertResult(putRes, lfn)
    # Check that the replica removal failed, because it is the only copy
    assertResult(removeReplicaRes, lfn, sub="Failed")
    # Check that the removal was successful
    assertResult(removeRes, lfn)


def test_putAndRegisterRemoveReplicaFromCatalogLastReplica(dm, tempFile, fc):
    print(
        "\n\n#########################################################"
        "################\n\n\t\t\tRemove catalog-only last replica test\n"
    )
    lfn = os.path.join(DESTINATION_PATH, f"putAndRegisterRemoveReplicaFromCatalogLastReplica/testFile.{time.time()}")
    diracSE = "SE-1"
    putRes = dm.putAndRegister(lfn, tempFile, diracSE)
    removeReplicaRes = dm.removeReplicaFromCatalog(diracSE, lfn)

    # Check that the put was successful
    assertResult(putRes, lfn)
    # Removing the last catalog replica must also remove the now-dangling LFN entry
    assertResult(removeReplicaRes, lfn)
    existsRes = fc.exists(lfn)
    assert existsRes["OK"], existsRes.get("Message", "All OK")
    assert returnSingleResult(existsRes)["Value"] is False


@pytest.mark.parametrize("checkSum", [None, "fakeCks"])
def test_registerFile(dm, tempFile, checkSum):
    lfn = os.path.join(DESTINATION_PATH, f"registerFile/testFile.{time.time()}")
    physicalFile = f"srm://host:port/srm/managerv2?SFN=/sa/path{lfn}"
    fileSize = 10000
    storageElementName = "SE-1"
    fileGuid = makeGuid()
    fileTuple = (lfn, physicalFile, fileSize, storageElementName, fileGuid, checkSum)
    registerRes = dm.registerFile(fileTuple)
    removeFileRes = dm.removeFile(lfn)

    assertResult(registerRes, lfn)
    assertResult(removeFileRes, lfn)


@pytest.mark.parametrize("checkSum", [None, "fakeCks"])
def test_registerReplica(dm, tempFile, checkSum):
    print(
        "\n\n#########################################################"
        "################\n\n\t\t\tRegister replica test\n"
    )
    lfn = os.path.join(DESTINATION_PATH, f"registerReplica/testFile.{time.time()}")
    physicalFile = f"srm://host:port/srm/managerv2?SFN=/sa/path{lfn}"
    fileSize = 10000
    storageElementName = "SE-1"
    fileGuid = makeGuid()
    fileTuple = (lfn, physicalFile, fileSize, storageElementName, fileGuid, checkSum)
    registerRes = dm.registerFile(fileTuple)
    seName = "SE-1"
    replicaTuple = (lfn, physicalFile, seName)
    registerReplicaRes = dm.registerReplica(replicaTuple)
    removeFileRes = dm.removeFile(lfn)

    assertResult(registerRes, lfn)
    assertResult(registerReplicaRes, lfn)
    assertResult(removeFileRes, lfn)


def test_putAndRegisterGet(dm, tempFile):
    print("\n\n#########################################################" "################\n\n\t\t\tGet file test\n")
    lfn = os.path.join(DESTINATION_PATH, f"putAndRegisterGet/testFile.{time.time()}")
    diracSE = "SE-1"
    putRes = dm.putAndRegister(lfn, tempFile, diracSE)
    getRes = dm.getFile(lfn)
    removeRes = dm.removeFile(lfn)
    localFilePath = os.path.join(os.getcwd(), os.path.basename(lfn))
    if os.path.exists(localFilePath):
        os.remove(localFilePath)

    assertResult(putRes, lfn)
    assertResult(getRes, lfn)
    assert getRes["Value"]["Successful"][lfn] == localFilePath
    assertResult(removeRes, lfn)


def test_cleanDirectory(dm, tempFile, fc):
    lfn = os.path.join(DESTINATION_PATH, f"cleanDirectory/testFile.{time.time()}")
    diracSE = "SE-1"
    putRes = dm.putAndRegister(lfn, tempFile, diracSE)
    assertResult(putRes, lfn)
    removeRes = dm.removeFile(lfn)
    assertResult(removeRes, lfn)

    folderLFN = os.path.dirname(lfn)
    assertIsDir(fc.isDirectory(folderLFN), True)
    cleanRes = dm.cleanLogicalDirectory(folderLFN)
    assert cleanRes["OK"], cleanRes.get("Message", "All OK")
    assertIsDir(fc.isDirectory(folderLFN), False)

    baseFolder = f"/{vo}/test"
    assertIsDir(fc.isDirectory(baseFolder), True)
    cleanRes = dm.cleanLogicalDirectory(baseFolder)
    assert cleanRes["OK"], cleanRes.get("Message", "All OK")
    assertIsDir(fc.isDirectory(baseFolder), False)
