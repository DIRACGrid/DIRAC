"""Test of DIRAC.Core.Utilities.Os"""
import pytest

from DIRAC import S_ERROR, S_OK
from DIRAC.Core.Utilities import Os

X86_CPUINFO = (
    "processor\t: 0\nmodel name\t: AMD EPYC 7302 16-Core Processor\n\n"
    "processor\t: 1\nmodel name\t: AMD EPYC 7302 16-Core Processor\n"
)
# aarch64 kernels don't print "model name"
ARM_CPUINFO = "processor\t: 0\nCPU implementer\t: 0x41\nCPU part\t: 0xd0c\n"
ARM_LSCPU = "Architecture: aarch64\nVendor ID: ARM\n  Model name: Neoverse-N1\n  Model: 1\n"


@pytest.mark.parametrize(
    "cpuinfo, siblings, online, lscpu, expected",
    [
        (X86_CPUINFO, ["0,2", "1,3", "0,2", "1,3"], "0-3", None, "AMD EPYC 7302 16-Core Processor / SMT on / 4 CPUs"),
        (X86_CPUINFO, ["0", "1"], "0-1", None, "AMD EPYC 7302 16-Core Processor / SMT off / 2 CPUs"),
        # /sys does not describe the CPUs: only the model is known
        (X86_CPUINFO, [], None, None, "AMD EPYC 7302 16-Core Processor"),
        (ARM_CPUINFO, ["0", "1"], "0-1", ARM_LSCPU, "Neoverse-N1 / SMT off / 2 CPUs"),
        (None, [], None, None, "Unknown"),
    ],
)
def test_getCPUModel(tmp_path, monkeypatch, cpuinfo, siblings, online, lscpu, expected):
    if cpuinfo is not None:
        (tmp_path / "cpuinfo").write_text(cpuinfo)
    for cpu, threads in enumerate(siblings):
        topology = tmp_path / "sys" / f"cpu{cpu}" / "topology"
        topology.mkdir(parents=True)
        (topology / "thread_siblings_list").write_text(f"{threads}\n")
    if online is not None:
        (tmp_path / "sys" / "online").write_text(f"{online}\n")

    def systemCall(timeout, cmdSeq, env=None):
        assert env["LC_ALL"] == "C"
        if lscpu is None:
            return S_ERROR("lscpu not found")
        return S_OK((0, lscpu, ""))

    monkeypatch.setattr(Os, "systemCall", systemCall)

    assert Os.getCPUModel(tmp_path / "cpuinfo", tmp_path / "sys") == expected
