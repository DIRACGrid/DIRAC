"""Unit tests for the HS23 table lookup"""

import pathlib

import pytest

from DIRAC.WorkloadManagementSystem.Client import HS23Table
from DIRAC.WorkloadManagementSystem.Client.HS23Table import (
    _getCPUInfo,
    _loadTable,
    getHS23Score,
    lookupScore,
    normalizeCpuModel,
)

CPUINFO = """processor	: 0
model name	: AMD EPYC 7302 16-Core Processor
physical id	: 0
core id	: 0
processor	: 1
model name	: AMD EPYC 7302 16-Core Processor
physical id	: 0
core id	: 1
"""

# two logical CPUs sharing one physical core (SMT enabled)
CPUINFO_SMT = """processor	: 0
model name	: AMD EPYC 7302 16-Core Processor
physical id	: 0
core id	: 0
processor	: 1
model name	: AMD EPYC 7302 16-Core Processor
physical id	: 0
core id	: 0
"""


@pytest.fixture
def table():
    """The bundled table snapshot"""
    result = _loadTable()
    assert result["OK"], result["Message"]
    return result["Value"]


def test_normalizeCpuModel():
    # names match when they agree apart from spaces, vendor words, the clock
    # frequency and the number of cores
    names = [
        "Intel(R) Xeon(R) CPU E5-2630 v3 @ 2.40GHz",
        "INTEL(R) XEON(R) CPU E5-2630 V3 @ 2.40 GHZ",
        "Intel Xeon E5-2630v3",
    ]
    assert {normalizeCpuModel(name) for name in names} == {"E5-2630V3"}
    assert normalizeCpuModel("AMD EPYC 7302 16-Core Processor") == normalizeCpuModel("AMD EPYC 7302") == "EPYC7302"
    # "E5-2670 0" is the first version of the E5-2670
    assert normalizeCpuModel("Intel(R) Xeon(R) CPU E5-2670 0 @ 2.60GHz") == "E5-2670"
    for name in ["AMD EPYC 7551P 32-Core Processor", "AMDEPYC7551P32-CoreProcessor", "AMD EPYC 7551P"]:
        assert normalizeCpuModel(name) == "EPYC7551P"
    for name in names + ["AMD EPYC 7302 16-Core Processor", "E5-2630V3", "EPYC7302"]:
        assert normalizeCpuModel(normalizeCpuModel(name)) == normalizeCpuModel(name)  # idempotent


def test_bundledTable(table):
    """The snapshot bundled with this release is sane: keys are normalized, scores plausible"""
    assert len(table["sources"]) >= 2
    assert all(
        source["url"].startswith("https://") and source["hash"].startswith("sha256:") for source in table["sources"]
    )
    assert table["data_as_of"]
    assert len(table["models"]) > 100
    assert list(table["models"]) == sorted(table["models"])  # the models are keyed by name, sorted
    nEntries = 0
    for modelName, modelEntries in table["models"].items():
        assert normalizeCpuModel(modelName) == modelName  # normalization is idempotent
        nEntries += len(modelEntries)
        for entry in modelEntries:
            # the normalization of the generator, in DIRACGrid/management, is the same as this one
            assert normalizeCpuModel(entry["original"]) == modelName
            assert entry["source"] in HS23Table.SOURCE_PREFERENCE
            assert entry["smt"] in (0, 1, None)  # unknown only in the HS06 tables
            assert 1.0 < entry["score_per_core"] < 200.0
            assert entry["measurements"] >= 0 and entry["rows"] >= 1
    sources = {entry["source"] for modelEntries in table["models"].values() for entry in modelEntries}
    assert sources == set(HS23Table.SOURCE_PREFERENCE)
    assert nEntries > 200


def test_lookupScore(table):
    result = lookupScore(table["models"], "AMD EPYC 7302 16-Core Processor", True)
    assert 1.0 < result["Score"] < 200.0
    assert result["Model"] == "EPYC7302"
    assert result["SMT"] is True
    assert result["Source"] == "HS23"


def test_lookupScore_hs06(table):
    # a model only measured with HS06: the HS06 score counts one to one as HS23
    result = lookupScore(table["models"], "AMD Opteron 6272", False)
    assert 1.0 < result["Score"] < 200.0
    assert result["Source"] == "HS06"
    assert result["SMT"] is False
    # an HS06 entry with unknown SMT state is a last resort
    result = lookupScore(table["models"], "AMD Opteron 6272", True)
    assert 1.0 < result["Score"] < 200.0
    assert result["Source"] == "HS06"


def test_lookupScore_hs23PreferredToHS06(table):
    # a model of both tables: the HS23 result is preferred at equal SMT state
    result = lookupScore(table["models"], "Intel(R) Xeon(R) CPU E5-2630 v4 @ 2.20GHz", True)
    assert result["Source"] == "HS23"


def test_lookupScore_hs23PreferredToJobprobes(table):
    # a model of both HS23 files: the dedicated benchmark is preferred to the job probes
    models = {
        "EPYC7302": [
            {"original": "AMD EPYC 7302", "smt": 1, "source": "HS23-jobprobes", "score_per_core": 17.0},
            {"original": "AMD EPYC 7302", "smt": 1, "source": "HS23", "score_per_core": 15.3},
            {"original": "AMD EPYC 7302", "smt": 0, "source": "HS23", "score_per_core": 23.9},
        ]
    }
    result = lookupScore(models, "AMD EPYC 7302 16-Core Processor", True)
    assert result["Source"] == "HS23"
    assert result["Score"] == 15.3
    assert lookupScore(table["models"], "AMD EPYC 7302 16-Core Processor", True)["Source"] == "HS23"


def test_lookupScore_jobprobes(table):
    # the job probes are the fallback for the models (at the node's SMT state) missing from the
    # dedicated benchmarks, preferred to the legacy HS06 results
    models = {
        "E5-2620V4": [
            {"original": "E5-2620 v4", "smt": 1, "source": "HS06", "score_per_core": 11.6},
            {"original": "E5-2620 v4", "smt": 1, "source": "HS23-jobprobes", "score_per_core": 10.4},
        ]
    }
    result = lookupScore(models, "Intel(R) Xeon(R) CPU E5-2620 v4 @ 2.10GHz", True)
    assert result["Source"] == "HS23-jobprobes"
    assert result["Score"] == 10.4
    # a dedicated benchmark with SMT disabled is not used for a node with SMT enabled
    result = lookupScore(table["models"], "Intel(R) Xeon(R) CPU E5520 @ 2.27GHz", True)
    assert result["Source"] == "HS23-jobprobes"


def test_lookupScore_normalization(table):
    # model strings from /proc/cpuinfo, matched against the table's inconsistent formats
    result = lookupScore(table["models"], "INTEL(R) XEON(R) GOLD 6530", False)
    assert 1.0 < result["Score"] < 200.0
    result = lookupScore(table["models"], "Intel(R) Xeon(R) CPU E5520 @ 2.27GHz", False)
    assert 1.0 < result["Score"] < 200.0
    # the name variants of a model are one entry
    result = lookupScore(table["models"], "Intel(R)Xeon(R)CPUE5-2630v4@2.20GHz", True)
    assert 1.0 < result["Score"] < 200.0


def test_lookupScore_alias(table, mocker):
    # an alias maps a model name absent from the table onto one that is present
    mocker.patch.object(HS23Table, "ALIASES", {"EPYC7302T": "EPYC7302"})
    result = lookupScore(table["models"], "AMD EPYC 7302T", True)
    assert result["Model"] == "EPYC7302"


def test_lookupScore_noMatch(table):
    with pytest.raises(LookupError):
        lookupScore(table["models"], "Intel(R) Xeon(R) Platinum 9999", False)
    with pytest.raises(LookupError):
        lookupScore(table["models"], "Nonexistent CPU", True)


def test_getCPUInfo(mocker):
    mocker.patch.object(pathlib.Path, "read_text", side_effect=[CPUINFO], autospec=True)
    result = _getCPUInfo()
    assert result["OK"]
    assert result["Value"]["Model"] == "AMD EPYC 7302 16-Core Processor"
    assert result["Value"]["PhysicalCores"] == 2


def test_getCPUInfo_noModel(mocker):
    mocker.patch.object(pathlib.Path, "read_text", side_effect=OSError("nope"), autospec=True)
    result = _getCPUInfo()
    assert not result["OK"]
    assert "/proc/cpuinfo" in result["Message"]


def test_getCPUInfo_numericModelIgnored(mocker):
    # x86 /proc/cpuinfo without "model name": the numeric "model" family id is not a model name
    cpuinfo = "processor	: 0\nvendor_id	: GenuineIntel\nmodel	: 79\n"
    mocker.patch.object(pathlib.Path, "read_text", side_effect=[cpuinfo], autospec=True)
    result = _getCPUInfo()
    assert not result["OK"]


def test_getCPUInfo_genericModel(mocker):
    # aarch64 /proc/cpuinfo uses the "Model" key
    cpuinfo = "processor	: 0\nModel	: Cortex-X925\n"
    mocker.patch.object(pathlib.Path, "read_text", side_effect=[cpuinfo], autospec=True)
    result = _getCPUInfo()
    assert result["OK"]
    assert result["Value"]["Model"] == "Cortex-X925"


def test_getNodeInfo(mocker):
    mocker.patch.object(pathlib.Path, "read_text", side_effect=[CPUINFO, "0"], autospec=True)
    mocker.patch("os.cpu_count", return_value=2)
    result = HS23Table.getNodeInfo()
    assert result["OK"]
    assert result["Value"]["Model"] == "AMD EPYC 7302 16-Core Processor"
    assert result["Value"]["SMT"] is False
    assert result["Value"]["LogicalCPUs"] == 2


def test_getNodeInfo_smtFromCoreCounts(mocker):
    # no /sys/devices/system/cpu/smt/active: SMT derived from the physical core count in /proc/cpuinfo
    mocker.patch.object(pathlib.Path, "read_text", side_effect=[CPUINFO_SMT, OSError("nope")], autospec=True)
    mocker.patch("os.cpu_count", return_value=2)
    result = HS23Table.getNodeInfo()
    assert result["OK"]
    assert result["Value"]["SMT"] is True


def test_getHS23Score(table):
    result = getHS23Score(nodeInfo={"Model": "AMD EPYC 7302 16-Core Processor", "SMT": True, "LogicalCPUs": 64})
    assert result["OK"]
    assert 1.0 < result["Value"]["Score"] < 200.0
    assert result["Value"]["SMT"] is True


def test_getHS23Score_unknownSMT(table):
    result = getHS23Score(nodeInfo={"Model": "AMD EPYC 7302 16-Core Processor", "SMT": None, "LogicalCPUs": 64})
    assert not result["OK"]
    assert "SMT" in result["Message"]


def test_loadTable_missing(mocker):
    mocker.patch.object(HS23Table, "DATA_FILE", pathlib.Path("/nonexistent/HS23scores.csv"))
    result = _loadTable()
    assert not result["OK"]
