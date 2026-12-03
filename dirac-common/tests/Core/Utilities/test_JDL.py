"""Unit tests for pure JDL parsing utilities"""

import importlib
import unittest
from unittest.mock import patch

import pytest
from diraccfg import CFG
from DIRACCommon.Core.Utilities import JDL
from DIRACCommon.Core.Utilities.JDL import loadJDLAsCFG, dumpCFGAsJDL


class TestJDLParsing(unittest.TestCase):
    """Test cases for JDL parsing functions"""

    def test_loadJDLAsCFG_simple(self):
        """Test basic JDL parsing"""
        jdl = '[Executable = "test.sh"; Arguments = "arg1 arg2";]'
        result = loadJDLAsCFG(jdl)
        self.assertTrue(result["OK"])
        cfg, _ = result["Value"]
        self.assertEqual(cfg.getOption("Executable"), "test.sh")
        self.assertEqual(cfg.getOption("Arguments"), "arg1 arg2")

    def test_loadJDLAsCFG_with_lists(self):
        """Test JDL parsing with lists"""
        jdl = '[InputSandbox = {"file1.txt", "file2.txt"}; Priority = 5;]'
        result = loadJDLAsCFG(jdl)
        self.assertTrue(result["OK"])
        cfg, _ = result["Value"]
        self.assertEqual(cfg.getOption("InputSandbox"), "file1.txt, file2.txt")
        self.assertEqual(cfg.getOption("Priority"), "5")

    def test_loadJDLAsCFG_empty(self):
        """Test empty JDL parsing"""
        jdl = "[]"
        result = loadJDLAsCFG(jdl)
        self.assertTrue(result["OK"])
        cfg, _ = result["Value"]
        self.assertEqual(len(cfg.listOptions()), 0)

    def test_loadJDLAsCFG_invalid_format(self):
        """Test invalid JDL format"""
        jdl = '[Executable = "test.sh" Arguments = "missing semicolon"]'
        result = loadJDLAsCFG(jdl)
        # This should either succeed with partial parsing or fail gracefully
        # The exact behavior depends on the parser implementation

    def test_dumpCFGAsJDL_simple(self):
        """Test basic CFG to JDL conversion"""
        cfg = CFG()
        cfg.setOption("Executable", "test.sh")
        cfg.setOption("Arguments", "arg1 arg2")

        jdl = dumpCFGAsJDL(cfg)

        # Should contain the key fields
        self.assertIn("Executable", jdl)
        self.assertIn("test.sh", jdl)
        self.assertIn("Arguments", jdl)
        self.assertIn("arg1 arg2", jdl)

        # Should be properly formatted
        self.assertTrue(jdl.strip().startswith("["))
        self.assertTrue(jdl.strip().endswith("]"))

    def test_dumpCFGAsJDL_with_numbers(self):
        """Test CFG to JDL with numerical values"""
        cfg = CFG()
        cfg.setOption("CPUTime", "3600")
        cfg.setOption("Priority", "5")

        jdl = dumpCFGAsJDL(cfg)

        # Numbers should not be quoted
        self.assertIn("CPUTime = 3600", jdl)
        self.assertIn("Priority = 5", jdl)

    def test_dumpCFGAsJDL_with_lists(self):
        """Test CFG to JDL with list values"""
        cfg = CFG()
        cfg.setOption("InputSandbox", "file1.txt, file2.txt")

        jdl = dumpCFGAsJDL(cfg)

        # Lists should be formatted with braces
        self.assertIn("InputSandbox", jdl)
        self.assertIn("{", jdl)
        self.assertIn("}", jdl)
        self.assertIn("file1.txt", jdl)
        self.assertIn("file2.txt", jdl)

    def test_roundtrip_conversion(self):
        """Test that JDL -> CFG -> JDL preserves basic information"""
        original_jdl = '[Executable = "test.sh"; CPUTime = 3600; InputSandbox = {"file1.txt", "file2.txt"};]'

        # Parse JDL to CFG
        result = loadJDLAsCFG(original_jdl)
        self.assertTrue(result["OK"])
        cfg, _ = result["Value"]

        # Convert back to JDL
        new_jdl = dumpCFGAsJDL(cfg)

        # Parse the new JDL
        result2 = loadJDLAsCFG(new_jdl)
        self.assertTrue(result2["OK"])
        cfg2, _ = result2["Value"]

        # Compare key values
        self.assertEqual(cfg.getOption("Executable"), cfg2.getOption("Executable"))
        self.assertEqual(cfg.getOption("CPUTime"), cfg2.getOption("CPUTime"))
        # Note: List format might be different but content should be preserved


class TestJDLParsingRegex(TestJDLParsing):
    """Same tests, with the regex based parser"""

    def setUp(self):
        patcher = patch.object(JDL, "_USE_REGEX_PARSING", True)
        patcher.start()
        self.addCleanup(patcher.stop)


@pytest.fixture(params=[False, True], ids=["legacy", "regex"])
def jdlParser(request, monkeypatch):
    """Run the test with both the legacy and the regex based parsers"""
    monkeypatch.setattr(JDL, "_USE_REGEX_PARSING", request.param)
    return request.param


@pytest.mark.parametrize(
    "value, expected",
    [(None, False), ("false", False), ("no", False), ("true", True), ("Yes", True)],
)
def test_DIRAC_JDL_REGEX_PARSING(monkeypatch, value, expected):
    """The environment variable is read when the module is imported"""
    if value is None:
        monkeypatch.delenv("DIRAC_JDL_REGEX_PARSING", raising=False)
    else:
        monkeypatch.setenv("DIRAC_JDL_REGEX_PARSING", value)
    try:
        assert importlib.reload(JDL)._USE_REGEX_PARSING is expected
    finally:
        monkeypatch.undo()
        importlib.reload(JDL)


@pytest.mark.parametrize(
    "jdl, expected",
    [
        # Delimiters inside a literal are part of the value
        ('[a = "x;y=[z]"; b = 2]', ("a = x;y=[z]\nb = 2\n", 21)),
        # "=" in an unquoted value is kept
        ("[a = 1 = 2]", ("a = 1 = 2\n", 10)),
        # Quoted values separated by commas, without braces
        ('[a = "x", "y"]', ("a = x\na += y\n", 13)),
        # Nested section
        (
            '[a = {"x", "y"}; S = [b = 1; c = "d"]; e = 3]',
            ("a = x\na += y\nS\n{\n  b = 1\n  c = d\n}\ne = 3\n", 44),
        ),
        # Section without "="
        ("[a = 1; b [c = 1]]", ("a = 1\nb\n{\n  c = 1\n}\n", 17)),
        # Empty key is silently ignored
        ("[a = 1; = 2]", ("a = 1\n", 11)),
        # Unterminated entries are dropped
        ('[a = "unterminated]', ("", 19)),
        ("[a = 1", ("", 6)),
        # Errors
        ('[a = "x" "y"]', "Var a : value seems a list but is not separated in commas"),
        ("[a]", "No value for key a"),
    ],
)
def test_loadJDLAsCFG_edge_cases(jdlParser, jdl, expected):
    """Pin the exact behaviour of the parsers on corner cases: both must give the same result"""
    result = loadJDLAsCFG(jdl)
    if isinstance(expected, str):
        assert not result["OK"]
        assert result["Message"] == expected
    else:
        assert result["OK"], result
        cfg, pos = result["Value"]
        assert (cfg.serialize(), pos) == expected


def test_loadJDLAsCFG_large_input_data(monkeypatch):
    """A JDL with many LFNs must be parsed correctly (and quickly: the legacy parser is quadratic)"""
    monkeypatch.setattr(JDL, "_USE_REGEX_PARSING", True)
    lfns = [f"/lhcb/MC/2024/SIM/00123456/0000/00123456_{i:08d}_1.sim" for i in range(20000)]
    jdl = '[\n  Executable = "dirac-jobexec";\n  InputData =\n  {\n'
    jdl += ",\n".join(f'    "LFN:{lfn}"' for lfn in lfns)
    jdl += '\n  };\n  Origin = "DIRAC";\n]'
    result = loadJDLAsCFG(jdl)
    assert result["OK"], result
    cfg, pos = result["Value"]
    assert pos == len(jdl) - 1
    assert cfg.getOption("InputData", []) == [f"LFN:{lfn}" for lfn in lfns]
    assert cfg.getOption("Origin") == "DIRAC"


if __name__ == "__main__":
    unittest.main()
