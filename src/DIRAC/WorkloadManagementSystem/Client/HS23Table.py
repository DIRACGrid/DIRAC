"""HS23 (HEPScore23) score lookup from the table bundled with DIRACCommon.

The HEPiX Benchmarking Working Group publishes the HS23 scores of benchmarked
servers as CSV tables (one row per server characterization: CPU model, SMT
state, power policy, etc.), plus legacy HS06 result pages whose scores count
one to one as HS23 (the WLCG convention). A pre-aggregated snapshot of these
results ships with DIRACCommon as
``DIRACCommon/WorkloadManagementSystem/Client/data/HS23scores.csv``: one row
per (normalized CPU model, SMT state, source) after a provenance header (the
results of virtual machines are excluded), refreshed by a nightly CI job. The
sources are ``HS23`` (the dedicated benchmarks of ``HS23scores.csv``),
``HS23-jobprobes`` (the benchmarking jobs in WLCG job slots of
``jobprobes_withHS23.csv``) and ``HS06`` (the legacy pages).

This module lets a pilot find the per-logical-core HS23 score of the worker
node it runs on by table lookup, instead of running a benchmark at bootstrap:
HEPScore23 itself is a container-based suite far too heavy for a pilot, while
DB12 (the historical alternative) is a rough proxy with known inaccuracies on
modern hardware.

The value returned by :func:`_lookupScore` is the ``score_per_core`` of the
entry matching the node, i.e. the ``# Meas``-weighted mean of ``Score/Ncores``
over all the table rows for that key, computed when the snapshot was generated.
When several entries match, the sources are preferred in the order of
:data:`SOURCE_PREFERENCE`, and an entry with unknown SMT state (only in the HS06
tables) is a last resort.
"""

import csv
import os
import re
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import DIRACCommon

from DIRAC import S_ERROR, S_OK, gLogger

#: The pre-aggregated snapshot bundled with DIRACCommon
DATA_FILE = Path(DIRACCommon.__file__).parent / "WorkloadManagementSystem" / "Client" / "data" / "HS23scores.csv"

#: The sources of the table, most preferred first: the dedicated benchmarks, then the
#: job probes for the models they miss (the job probes run on shared production nodes and
#: score a model differently), then the legacy HS06 results
SOURCE_PREFERENCE = ("HS23", "HS23-jobprobes", "HS06")

#: CPU model strings in the table do not always match what /proc/cpuinfo
#: reports. Keys and values are normalized model names (as returned by
#: :func:`normalizeCpuModel`). Extend as new mismatches are discovered.
ALIASES: dict[str, str] = {}

_LOG = gLogger.getSubLogger("HS23Table")


@dataclass(frozen=True)
class Entry:  # pylint: disable=too-many-instance-attributes,invalid-name
    """One row of the bundled HS23 table snapshot: the aggregated result for a
    (normalized CPU model, SMT state, source).

    ``score_per_core`` is the ``# Meas``-weighted mean of ``Score/Ncores`` over
    the original table rows for this key; ``measurements`` and ``rows`` count
    the measurements and rows it was aggregated from; ``first_date`` and
    ``last_date`` span them.

    The field names mirror the CSV column names, which use snake_case (the
    generator's convention), not the camelCase of the rest of the module.
    """

    original: str
    smt: int | None
    source: str
    score_per_core: float
    measurements: int
    rows: int
    first_date: str
    last_date: str


def normalizeCpuModel(model: str) -> str:
    """Normalize a CPU model string for matching.

    Names match when they agree apart from spaces, vendor words, the clock
    frequency and the number of cores, e.g. ``Intel(R) Xeon(R) CPU E5-2630 v4
    @ 2.20GHz``, ``Intel Xeon E5-2630v4`` and their space-less variant are one
    key. Must stay in sync with the generator in the DIRACGrid/management
    repository.
    """
    # The number of cores of AMD models, e.g. "AMD EPYC 7302 16-Core Processor"
    key = re.sub(r"\s+\d+-CORE\b", "", str(model).upper())
    key = re.sub(r"\s+", "", key)
    key = re.sub(r"\(R\)|\(TM\)|@.*$|CPU|PROCESSOR|INTEL|XEON|AMD", "", key)
    # Without spaces the number of cores follows the model number, e.g. "EPYC7551P32-CORE"
    key = re.sub(r"(\d{4}[A-Z]*)\d{1,3}-CORE$", r"\1", key)
    key = re.sub(r"\d+-CORE$", "", key)
    # "E5-2670 0" is the first version of the E5-2670
    key = re.sub(r"^(E5-\d{4}[A-Z]?)0$", r"\1", key)
    return key.strip("-")


def _getCPUInfo() -> dict:
    """Read the CPU model and the number of physical cores from /proc/cpuinfo.

    ``model name`` is the x86 key; other architectures use ``Model``. The number
    of physical cores is the number of unique (``physical id``, ``core id``)
    pairs, 0 when the kernel does not expose them.

    :return: S_OK({"Model", "PhysicalCores"}), S_ERROR if the CPU model
             cannot be determined
    """
    try:
        cpuinfo = Path("/proc/cpuinfo").read_text()
    except OSError as err:
        return S_ERROR(f"Cannot read /proc/cpuinfo: {err}")

    modelName = None
    genericModel = None
    physicalId = None
    coreIds = set()
    for line in cpuinfo.splitlines():
        field, sep, value = line.partition(":")
        if not sep:
            continue
        field = field.strip().lower()
        value = value.strip()
        if field == "model name" and value:
            modelName = value
        elif field == "model" and value and not value.isdigit():
            # "model : 79" on x86 is a numeric family id, not a usable model name
            genericModel = genericModel or value
        elif field == "physical id" and value:
            physicalId = value
        elif field == "core id" and value:
            coreIds.add((physicalId, value))

    model = modelName or genericModel
    if not model:
        return S_ERROR("Cannot determine the CPU model from /proc/cpuinfo")
    return S_OK({"Model": model, "PhysicalCores": len(coreIds)})


def getNodeInfo() -> dict:
    """Detect the CPU model, the SMT state and the number of online logical CPUs.

    The pilot is considered to see the whole node, whatever subset of it its slot
    will use. The CPU model and the physical core count come from /proc/cpuinfo
    (see :func:`_getCPUInfo`); the logical CPU count from ``os.cpu_count()``, i.e. the
    whole node regardless of the slot's affinity mask.

    :return: S_OK({"Model", "SMT", "LogicalCPUs"}), S_ERROR if the CPU model
             cannot be determined. ``SMT`` is None if it cannot be determined.
    """
    result = _getCPUInfo()
    if not result["OK"]:
        return result
    model = result["Value"]["Model"]
    physicalCores = result["Value"]["PhysicalCores"]

    logicalCPUs = os.cpu_count() or 0

    # SMT state: explicit when the kernel exposes it, else derived from the
    # number of physical cores vs logical CPUs
    smt = None
    try:
        smt = Path("/sys/devices/system/cpu/smt/active").read_text().strip() == "1"
    except OSError:
        if physicalCores and logicalCPUs:
            smt = logicalCPUs > physicalCores

    return S_OK({"Model": model, "SMT": smt, "LogicalCPUs": logicalCPUs})


def loadTable() -> dict:
    """Load the bundled table snapshot (CSV: provenance header, then one row per entry).

    :return: S_OK(table dict with ``sources``, ``data_as_of`` and ``models``),
             S_ERROR if the file is missing or unparsable
    """
    try:
        lines = DATA_FILE.read_text().splitlines()
        if not lines or not lines[0].startswith("# HEPiX benchmark results of "):
            raise ValueError("missing provenance header")
        dataAsOf = lines[0].removeprefix("# HEPiX benchmark results of ")
        sources = []
        rows = []
        for line in lines[1:]:
            if line.startswith("# "):
                url, _, sourceHash = line[2:].rpartition(" ")
                sources.append({"url": url, "hash": sourceHash})
            elif line.strip():
                rows.append(line)
        models: dict[str, list[Entry]] = {}
        for row in csv.DictReader(rows):
            models.setdefault(row["cpu"], []).append(
                Entry(
                    original=row["original"],
                    smt=int(row["smt"]) if row["smt"] else None,
                    source=row["source"],
                    score_per_core=float(row["score_per_core"]),
                    measurements=int(row["measurements"]),
                    rows=int(row["rows"]),
                    first_date=row["first_date"],
                    last_date=row["last_date"],
                )
            )
        if not models:
            raise ValueError("empty table")
    except (OSError, KeyError, ValueError) as err:  # csv errors are ValueErrors
        return S_ERROR(f"Cannot load the HS23 table snapshot {DATA_FILE}: {err}")
    return S_OK({"sources": sources, "data_as_of": dataAsOf, "models": models})


def _lookupScore(models: dict[str, Sequence[Entry]], model: str, smt: bool | None) -> dict:
    """Find the per-core HS23 score for a CPU model and SMT state.

    The table is keyed by normalized model name; as a safety net against any
    drift between the generator's normalization and this one, the original
    model strings are matched as a second pass. When several entries of a model
    match, the sources are preferred in the order of :data:`SOURCE_PREFERENCE`,
    and an entry with unknown SMT state (only in the HS06 tables) is a last resort.

    :param models: the models of the table as bundled by :func:`loadTable`
    :param model: CPU model string, e.g. from /proc/cpuinfo
    :param smt: whether SMT/HT is enabled on the node
    :return: dict with ``Score``, ``Model``, ``SMT`` and ``Source``
    """
    key = normalizeCpuModel(model)
    key = ALIASES.get(key, key)

    def _match(modelEntries: Sequence[Entry]) -> list[Entry]:
        exactSmt = [entry for entry in modelEntries if entry.smt == int(smt)]
        unknownSmt = [entry for entry in modelEntries if entry.smt is None]
        # exact SMT match first, then the sources in order of preference
        for group in (exactSmt, unknownSmt):
            for source in SOURCE_PREFERENCE:
                if match := [entry for entry in group if entry.source == source]:
                    return match
        return []

    matches = _match(models.get(key, []))
    if not matches:
        # safety net: re-key the models from their original model strings
        byOriginal: dict[str, list[Entry]] = {}
        for modelEntries in models.values():
            for entry in modelEntries:
                byOriginal.setdefault(normalizeCpuModel(entry.original), []).append(entry)
        matches = _match(byOriginal.get(key, []))
    if not matches:
        _LOG.warn(f"No HS23 score for {model!r} with SMT {'enabled' if smt else 'disabled'}")
        raise LookupError(f"No HS23 score for {model!r} with SMT {'enabled' if smt else 'disabled'}")

    return {
        "Score": matches[0].score_per_core,
        "Model": key,
        "SMT": smt,
        "Source": matches[0].source,
    }


def getHS23Score(nodeInfo: dict | None = None) -> dict:
    """Look up the per-core HS23 score of this node in the bundled table.

    :param nodeInfo: node info as returned by :func:`getNodeInfo`; detected if not given
    :return: S_OK({"Score", "Model", "SMT", "Source"}), S_ERROR on any failure
    """
    if nodeInfo is None:
        result = getNodeInfo()
        if not result["OK"]:
            return result
        nodeInfo = result["Value"]

    if nodeInfo["SMT"] is None:
        return S_ERROR("Cannot determine the SMT state of the node")

    result = loadTable()
    if not result["OK"]:
        return result

    try:
        score = _lookupScore(result["Value"]["models"], nodeInfo["Model"], nodeInfo["SMT"])
    except LookupError as err:
        return S_ERROR(str(err))

    return S_OK(score)
