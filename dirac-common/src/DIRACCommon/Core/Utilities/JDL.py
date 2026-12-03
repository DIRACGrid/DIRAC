"""Transformation classes around the JDL format."""

import os
import re

from diraccfg import CFG
from pydantic import ValidationError

from DIRACCommon.Core.Utilities.ReturnValues import S_OK, S_ERROR
from DIRACCommon.Core.Utilities import List
from DIRACCommon.Core.Utilities.ClassAd.ClassAdLight import ClassAd
from DIRACCommon.WorkloadManagementSystem.Utilities.JobModel import BaseJobDescriptionModel

ARGUMENTS = "Arguments"
BANNED_SITES = "BannedSites"
CPU_TIME = "CPUTime"
EXECUTABLE = "Executable"
EXECUTION_ENVIRONMENT = "ExecutionEnvironment"
GRID_CE = "GridCE"
INPUT_DATA = "InputData"
INPUT_DATA_POLICY = "InputDataPolicy"
INPUT_SANDBOX = "InputSandbox"
JOB_CONFIG_ARGS = "JobConfigArgs"
JOB_TYPE = "JobType"
JOB_GROUP = "JobGroup"
LOG_LEVEL = "LogLevel"
NUMBER_OF_PROCESSORS = "NumberOfProcessors"
MAX_NUMBER_OF_PROCESSORS = "MaxNumberOfProcessors"
MIN_NUMBER_OF_PROCESSORS = "MinNumberOfProcessors"
OUTPUT_DATA = "OutputData"
OUTPUT_PATH = "OutputPath"
OUTPUT_SE = "OutputSE"
PLATFORM = "Platform"
PRIORITY = "Priority"
STD_ERROR = "StdError"
STD_OUTPUT = "StdOutput"
OUTPUT_SANDBOX = "OutputSandbox"
JOB_NAME = "JobName"
SITE = "Site"
TAGS = "Tags"

OWNER = "Owner"
OWNER_GROUP = "OwnerGroup"
VO = "VirtualOrganization"

CREDENTIALS_FIELDS = {OWNER, OWNER_GROUP, VO}


# Characters that are meaningful to the JDL parser, depending on its state.
# Scanning for them with a regex (instead of walking the string one character
# at a time and growing the key/value with ``+=``) avoids a quadratic number of
# string copies for long values such as ``InputData`` with thousands of LFNs.
_KEY_DELIMITERS = re.compile(r"[;\[\]=]")
_VALUE_DELIMITERS = re.compile(r'[;\[\]"]')


def _cleanValue(value):
    value = value.strip()
    if value[0] == '"':
        # Odd indices are the parts outside of the quotes, even ones inside
        parts = value[1:].split('"')
        # Every part outside quotes which is followed by an opening quote must be a separator
        for i in range(1, len(parts) - 1, 2):
            if parts[i].strip() != ",":
                return S_ERROR("value seems a list but is not separated in commas")
        if len(parts) % 2:
            return S_ERROR('value is opened with " but is not closed')
        return S_OK(", ".join(parts[0::2]))
    return S_OK(value.replace('"', ""))


def _assignValue(key, value, cfg):
    key = key.strip()
    if len(key) == 0:
        return S_ERROR("Invalid key name")
    value = value.strip()
    if not value:
        return S_ERROR(f"No value for key {key}")
    if value[0] == "{":
        if value[-1] != "}":
            return S_ERROR("Value '%s' seems a list but does not end in '}'" % (value))
        valList = List.fromChar(value[1:-1])
        for i in range(len(valList)):
            result = _cleanValue(valList[i])
            if not result["OK"]:
                return S_ERROR(f"Var {key} : {result['Message']}")
            valList[i] = result["Value"]
            if valList[i] is None:
                return S_ERROR(f"List value '{value}' seems invalid for item {i}")
        value = ", ".join(valList)
    else:
        result = _cleanValue(value)
        if not result["OK"]:
            return S_ERROR(f"Var {key} : {result['Message']}")
        nV = result["Value"]
        if nV is None:
            return S_ERROR(f"Value '{value} seems invalid")
        value = nV
    cfg.setOption(key, value)
    return S_OK()


def _parseJDL(jdl, base):
    """Parse the JDL starting at ``base``.

    :returns: S_OK((cfg, position)) where position is relative to ``base``
    """
    jdlLen = len(jdl)
    iPos = base + 1 if jdl[base] == "[" else base
    cfg = CFG()
    key = ""
    keyStart = iPos
    valueStart = None  # None means we are reading a key
    insideLiteral = False
    while True:
        if valueStart is None:
            match = _KEY_DELIMITERS.search(jdl, iPos)
        elif insideLiteral:
            closing = jdl.find('"', iPos)
            if closing == -1:
                break
            insideLiteral = False
            iPos = closing + 1
            continue
        else:
            match = _VALUE_DELIMITERS.search(jdl, iPos)
        if match is None:
            break
        pos = match.start()
        char = jdl[pos]

        if char == '"':
            # Only searched for while reading a value
            insideLiteral = True
            iPos = pos + 1
            continue

        # Only slice once the key/value is complete: slicing the growing value
        # at every quote would make it quadratic again
        if valueStart is None:
            key = jdl[keyStart:pos]
            value = ""
        else:
            value = jdl[valueStart:pos]

        if char == "=":
            # Only searched for while reading a key
            valueStart = pos + 1
            iPos = pos + 1
        elif char == ";":
            if key.strip():
                result = _assignValue(key, value, cfg)
                if not result["OK"]:
                    return result
            key = ""
            valueStart = None
            keyStart = iPos = pos + 1
        elif char == "[":
            key = key.strip()
            if not key:
                return S_ERROR("Invalid key in JDL")
            if value.strip():
                return S_ERROR(f"Key {key} seems to have a value and open a sub JDL at the same time")
            result = _parseJDL(jdl, pos)
            if not result["OK"]:
                return result
            subCfg, subPos = result["Value"]
            cfg.createNewSection(key, contents=subCfg)
            key = ""
            valueStart = None
            insideLiteral = False
            keyStart = iPos = pos + subPos + 1
        else:  # "]"
            key = key.strip()
            if len(key) > 0:
                result = _assignValue(key, value, cfg)
                if not result["OK"]:
                    return result
            return S_OK((cfg, pos - base))

    # Reached the end of the string without closing bracket
    return S_OK((cfg, max(iPos, jdlLen) - base))


# Read once, at import time
_USE_REGEX_PARSING = os.environ.get("DIRAC_JDL_REGEX_PARSING", "false").lower() in ("yes", "true")


def loadJDLAsCFG(jdl):
    """
    Load a JDL as CFG

    The regex based parser is used if the ``DIRAC_JDL_REGEX_PARSING`` environment
    variable is ``true`` or ``yes``, otherwise the legacy one.

    :returns: S_OK((cfg, position)) where position is the index where the parsing stopped
    """
    if _USE_REGEX_PARSING:
        return _parseJDL(jdl, 0)
    return _loadJDLAsCFGLegacy(jdl)


def _loadJDLAsCFGLegacy(jdl):
    """Character by character parser, quadratic in the size of the values.

    Used unless ``DIRAC_JDL_REGEX_PARSING`` is set
    """

    def cleanValue(value):
        value = value.strip()
        if value[0] == '"':
            entries = []
            iPos = 1
            current = ""
            state = "in"
            while iPos < len(value):
                if value[iPos] == '"':
                    if state == "in":
                        entries.append(current)
                        current = ""
                        state = "out"
                    elif state == "out":
                        current = current.strip()
                        if current not in (",",):
                            return S_ERROR("value seems a list but is not separated in commas")
                        current = ""
                        state = "in"
                else:
                    current += value[iPos]
                iPos += 1
            if state == "in":
                return S_ERROR('value is opened with " but is not closed')
            return S_OK(", ".join(entries))
        else:
            return S_OK(value.replace('"', ""))

    def assignValue(key, value, cfg):
        key = key.strip()
        if len(key) == 0:
            return S_ERROR("Invalid key name")
        value = value.strip()
        if not value:
            return S_ERROR(f"No value for key {key}")
        if value[0] == "{":
            if value[-1] != "}":
                return S_ERROR("Value '%s' seems a list but does not end in '}'" % (value))
            valList = List.fromChar(value[1:-1])
            for i in range(len(valList)):
                result = cleanValue(valList[i])
                if not result["OK"]:
                    return S_ERROR(f"Var {key} : {result['Message']}")
                valList[i] = result["Value"]
                if valList[i] is None:
                    return S_ERROR(f"List value '{value}' seems invalid for item {i}")
            value = ", ".join(valList)
        else:
            result = cleanValue(value)
            if not result["OK"]:
                return S_ERROR(f"Var {key} : {result['Message']}")
            nV = result["Value"]
            if nV is None:
                return S_ERROR(f"Value '{value} seems invalid")
            value = nV
        cfg.setOption(key, value)
        return S_OK()

    if jdl[0] == "[":
        iPos = 1
    else:
        iPos = 0
    key = ""
    value = ""
    action = "key"
    insideLiteral = False
    cfg = CFG()
    while iPos < len(jdl):
        char = jdl[iPos]
        if char == ";" and not insideLiteral:
            if key.strip():
                result = assignValue(key, value, cfg)
                if not result["OK"]:
                    return result
            key = ""
            value = ""
            action = "key"
        elif char == "[" and not insideLiteral:
            key = key.strip()
            if not key:
                return S_ERROR("Invalid key in JDL")
            if value.strip():
                return S_ERROR(f"Key {key} seems to have a value and open a sub JDL at the same time")
            result = _loadJDLAsCFGLegacy(jdl[iPos:])
            if not result["OK"]:
                return result
            subCfg, subPos = result["Value"]
            cfg.createNewSection(key, contents=subCfg)
            key = ""
            value = ""
            action = "key"
            insideLiteral = False
            iPos += subPos
        elif char == "=" and not insideLiteral:
            if action == "key":
                action = "value"
                insideLiteral = False
            else:
                value += char
        elif char == "]" and not insideLiteral:
            key = key.strip()
            if len(key) > 0:
                result = assignValue(key, value, cfg)
                if not result["OK"]:
                    return result
            return S_OK((cfg, iPos))
        else:
            if action == "key":
                key += char
            else:
                value += char
                if char == '"':
                    insideLiteral = not insideLiteral
        iPos += 1

    return S_OK((cfg, iPos))


def dumpCFGAsJDL(cfg, level=1, tab="  "):
    indent = tab * level
    contents = [f"{tab * (level - 1)}["]
    sections = cfg.listSections()

    for key in cfg:
        if key in sections:
            contents.append(f"{indent}{key} =")
            contents.append(f"{dumpCFGAsJDL(cfg[key], level + 1, tab)};")
        else:
            val = List.fromChar(cfg[key])
            # Some attributes are never lists
            if len(val) < 2 or key in [ARGUMENTS, EXECUTABLE, STD_OUTPUT, STD_ERROR]:
                value = cfg[key]
                try:
                    try_value = float(value)
                    contents.append(f"{tab * level}{key} = {value};")
                except Exception:
                    contents.append(f'{tab * level}{key} = "{value}";')
            else:
                contents.append(f"{indent}{key} =")
                contents.append("%s{" % indent)
                for iPos in range(len(val)):
                    try:
                        value = float(val[iPos])
                    except Exception:
                        val[iPos] = f'"{val[iPos]}"'
                contents.append(",\n".join([f"{tab * (level + 1)}{value}" for value in val]))
                contents.append("%s};" % indent)
    contents.append(f"{tab * (level - 1)}]")
    return "\n".join(contents)
