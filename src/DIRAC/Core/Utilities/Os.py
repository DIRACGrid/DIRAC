"""
   Collection of DIRAC useful operating system related modules
   by default on Error they return None
"""
import json
import os
import platform
import threading
from pathlib import Path

import DIRAC
from DIRAC.Core.Utilities import List
from DIRAC.Core.Utilities.Subprocess import systemCall

DEBUG = 0


def uniquePath(path=None):
    """
    Utility to squeeze the string containing a PATH-like value to
    leave only unique elements preserving the original order
    """
    if not isinstance(path, str):
        return None

    try:
        elements = List.uniqueElements(List.fromChar(path, ":"))
        return ":".join(elements)
    except Exception:
        return None


def getDiskSpace(path=".", exclude=None):
    """Get the free disk space in the partition containing the path.
    The disk space is reported in MBytes. Returned 0 in case of any
    error, e.g. path does not exist
    """

    if not os.path.exists(path):
        return -1
    comm = ["df", "-P", "-m", path]
    if exclude:
        comm.extend(["-x", exclude])
    resultDF = systemCall(10, comm)
    if not resultDF["OK"] or resultDF["Value"][0]:
        return -1
    output = resultDF["Value"][1].strip().splitlines()[-1]
    if output.find(" /afs") >= 0:  # AFS disk space
        resultAFS = systemCall(10, ["fs", "lq"])
        if resultAFS["OK"] and not resultAFS["Value"][0]:
            output = resultAFS["Value"][1].strip().splitlines()[-1]
            fields = output.split()
            quota = int(fields[1])
            used = int(fields[2])
            space = (quota - used) / 1024
            return int(space)
        return -1
    fields = output.split()
    try:
        value = int(fields[3])
    except Exception as error:
        print("Exception during disk space evaluation:", str(error))
        value = -1
    return value


def getDirectorySize(path):
    """Get the total size of the given directory in MB"""

    result = systemCall(10, ["du", "-s", "-m", path])
    if not result["OK"] or result["Value"][0] != 0:
        return 0
    output = result["Value"][1]
    print(output)
    return int(output.split()[0])


def sourceEnv(timeout, cmdTuple, inputEnv=None):
    """Function to source configuration files in a platform dependent way and get
    back the environment
    """

    # add appropriate extension to first element of the tuple (the command)
    envAsDict = '&& python -c "import os,sys,json; print(json.dumps(dict(os.environ)), file=sys.stderr)"'

    cmdTuple[0] += ".sh"

    # 2.- Check that it exists
    if not os.path.exists(cmdTuple[0]):
        result = DIRAC.S_ERROR(f"Missing script: {cmdTuple[0]}")
        result["stdout"] = ""
        result["stderr"] = f"Missing script: {cmdTuple[0]}"
        return result

    # Source it in a platform dependent way:
    # On Linux or Darwin use bash and source the file.
    cmdTuple.insert(0, "source")
    cmd = " ".join(cmdTuple) + envAsDict
    ret = systemCall(timeout, ["/bin/bash", "-c", cmd], env=inputEnv)

    # 3.- Now get back the result
    stdout = ""
    stderr = ""
    result = DIRAC.S_OK()
    if ret["OK"]:
        # The Command has not timeout, retrieve stdout and stderr
        stdout = ret["Value"][1]
        stderr = ret["Value"][2]
        if ret["Value"][0] == 0:
            # execution was OK
            try:
                result["outputEnv"] = json.loads(stderr.strip())
                stderr = "\n".join(stderr.split("\n")[:-2])
            except Exception:
                stdout = cmd + "\n" + stdout
                result = DIRAC.S_ERROR("Could not parse Environment dictionary from stderr")
        else:
            # execution error
            stdout = cmd + "\n" + stdout
            result = DIRAC.S_ERROR(f"Execution returns {ret['Value'][0]}")
    else:
        # Timeout
        stdout = cmd
        stderr = ret["Message"]
        result = DIRAC.S_ERROR(stderr)

    # 4.- Put stdout and stderr in result structure
    result["stdout"] = stdout
    result["stderr"] = stderr

    return result


def safe_listdir(directory, timeout=60):
    """This is a "safe" list directory,
    for lazily-loaded File Systems like CVMFS.
    There's by default a 60 seconds timeout.

    .. warning::
        There is no distinction between an empty directory, and a non existent one.
        It will return `[]` in both cases.

    :param str directory: directory to list
    :param int timeout: optional timeout, in seconds. Defaults to 60.
    """

    def listdir(directory):
        try:
            return os.listdir(directory)
        except FileNotFoundError:
            print(f"{directory} not found")
            return []

    contents = []
    t = threading.Thread(target=lambda: contents.extend(listdir(directory)))
    t.daemon = True  # don't delay program's exit
    t.start()
    t.join(timeout)
    if t.is_alive():
        return None  # timeout
    return contents


def _expandCPUList(text):
    """Number of CPUs in a kernel CPU list such as ``0-3,8``"""
    count = 0
    for part in text.strip().split(","):
        first, _, last = part.partition("-")
        if first.strip().isdigit():
            count += int(last or first) - int(first) + 1
    return count


def getCPUModel(cpuinfo="/proc/cpuinfo", sysCPU="/sys/devices/system/cpu"):
    """CPU model of this node, followed by the state of simultaneous multithreading (hyper-threading)
    and the number of online logical CPUs.

    Examples: ``AMD EPYC 7302 16-Core Processor / SMT on / 64 CPUs``, ``Neoverse-N1 / SMT off / 128 CPUs``.
    The model is the one ``lscpu`` prints. With the two other parts it identifies the node in benchmark
    tables: an aarch64 model only names the core design, so the number of CPUs is what tells two chips apart.
    These parts describe the whole node, also from inside a container or a batch slot. They are left out
    when the kernel does not expose them.

    :return: str, "Unknown" if the model cannot be found
    """
    # All the CPUs are assumed to be the same: only the first one is considered
    try:
        text = Path(cpuinfo).read_text()
    except OSError:
        text = ""
    fields = {}
    for line in text.split("\n\n")[0].splitlines():
        key, sep, value = line.partition(":")
        if sep:
            fields[key.strip()] = value.strip()

    model = fields.get("model name")
    if not model:
        # aarch64 kernels print no "model name": lscpu decodes the implementer and part codes
        # LC_ALL=C: lscpu translates its labels, "Model name" would not be found in another language
        result = systemCall(10, ["lscpu"], env=dict(os.environ, LC_ALL="C"))
        if result["OK"] and result["Value"][0] == 0:
            for line in result["Value"][1].splitlines():
                key, _, value = line.partition(":")
                if key.strip() == "Model name" and value.strip() not in ("", "-"):
                    model = value.strip()
                    break
    if not model and "CPU implementer" in fields and "CPU part" in fields:
        model = f"{platform.machine()} implementer {fields['CPU implementer']} part {fields['CPU part']}"
    if not model:
        return "Unknown"

    # SMT is on if any core runs more than one hardware thread
    try:
        files = Path(sysCPU).glob("cpu[0-9]*/topology/thread_siblings_list")
        siblings = [_expandCPUList(path.read_text()) for path in files]
    except OSError:
        siblings = []
    if siblings:
        model += f" / SMT {'on' if max(siblings) > 1 else 'off'}"

    try:
        nCPUs = _expandCPUList((Path(sysCPU) / "online").read_text())
    except OSError:
        nCPUs = 0
    if nCPUs:
        model += f" / {nCPUs} CPUs"
    return model
