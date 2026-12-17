"""Tests for the RSS Read Adapter.

This test verifies that the RSS read adapter can be integrated with the
ResourceStatus system and produces output in the correct format.
"""

# pylint: disable=wrong-import-position, missing-docstring
from unittest.mock import MagicMock

from DIRAC import gLogger
from DIRAC.ResourceStatusSystem.Client.ResourceStatus import getCacheDictFromRawData as getResourceCacheDict
from DIRAC.ResourceStatusSystem.Client.RssReadAdapter import (
    get_statuses,
    translate_resource_status,
    translate_site_status,
)
from DIRAC.ResourceStatusSystem.Client.SiteStatus import getCacheDictFromRawData as getSiteCacheDict

# Set up logging
gLogger.setLevel("DEBUG")


def _legacy_cache(entries):
    """Build the legacy cache dict from adapter output, as ResourceStatus does."""
    return {(name, element_type, status_type, vo): status for name, element_type, status_type, status, vo in entries}


class MockStatus:
    """Mock status object that mimics diracx client models with additional_properties."""

    def __init__(self, allowed: bool, reason: str | None = None, warnings: str | None = None):
        self.additional_properties = {"allowed": allowed}
        if reason:
            self.additional_properties["reason"] = reason
        if warnings:
            self.additional_properties["warnings"] = warnings


class MockStorageElementStatus:
    """Mock StorageElementStatus that mimics diracx.client.models."""

    def __init__(self, read, write, check, remove):
        self.read = read
        self.write = write
        self.check = check
        self.remove = remove


class MockComputeElementStatus:
    """Mock ComputeElementStatus that mimics diracx.client.models."""

    def __init__(self, all):
        self.all = all


class MockFTSStatus:
    """Mock FTSStatus that mimics diracx.client.models."""

    def __init__(self, all):
        self.all = all


class MockSiteStatus:
    """Mock SiteStatus that mimics diracx.client.models."""

    def __init__(self, all):
        self.all = all


class TestRssReadAdapter:
    """Tests for the RSS Read Adapter."""

    def test_rss_status_format(self):
        """Test that adapter output is compatible with ResourceStatus cache format."""
        mock_client = MagicMock()

        # Create mock responses
        mock_client.rss.get_storage_status.return_value = {
            "CERN-EOS": MockStorageElementStatus(
                read=MockStatus(allowed=True),
                write=MockStatus(allowed=True, warnings="Degraded"),
                check=MockStatus(allowed=False, reason="Banned"),
                remove=MockStatus(allowed=True),
            ),
            "CERN-CASTOR": MockStorageElementStatus(
                read=MockStatus(allowed=True),
                write=MockStatus(allowed=False, reason="Error"),
                check=MockStatus(allowed=True),
                remove=MockStatus(allowed=True),
            ),
        }
        mock_client.rss.get_compute_status.return_value = {
            "CE1.example.com": MockComputeElementStatus(all=MockStatus(allowed=True)),
            "CE2.example.com": MockComputeElementStatus(all=MockStatus(allowed=False, reason="Probing")),
        }
        mock_client.rss.get_fts_status.return_value = {
            "fts1.cern.ch": MockFTSStatus(all=MockStatus(allowed=True)),
            "fts2.cern.ch": MockFTSStatus(all=MockStatus(allowed=False, reason="Error")),
        }

        # Call the adapter function
        result = get_statuses(mock_client, "Resource")
        assert result["OK"]
        entries = result["Value"]

        # Verify the output can be converted to the format expected by ResourceStatus
        # The ResourceStatus cache expects: {(name, elementType, statusType, vo): status}
        legacy_cache = _legacy_cache(entries)

        # Verify we have the expected number of entries
        # 2 storage elements * 4 access types + 2 compute elements + 2 FTS = 12 entries
        assert len(legacy_cache) == 12, f"Expected 12 cache entries, got {len(legacy_cache)}"

        # Verify the cache format matches what ResourceStatus expects
        for cache_key, cache_value in legacy_cache.items():
            # Verify cache key format: (name, elementType, statusType, vo)
            assert isinstance(cache_key, tuple), f"Cache key should be tuple, got {type(cache_key)}"
            assert len(cache_key) == 4, f"Cache key should have 4 elements, got {len(cache_key)}"

            name, element_type, status_type, vo = cache_key
            assert element_type in [
                "StorageElement",
                "ComputingElement",
                "FTS",
            ], f"Invalid element type: {element_type}"
            assert vo is None, f"VO should be None, got {vo}"

            # Verify cache value format: status string
            assert isinstance(cache_value, str), f"Cache value should be string, got {type(cache_value)}"
            assert cache_value in ["Active", "Banned"], f"Status should be 'Active' or 'Banned', got {cache_value}"

        # Verify specific status mappings for StorageElements
        cern_eos_entries = [(k, v) for k, v in legacy_cache.items() if k[0] == "CERN-EOS"]
        assert len(cern_eos_entries) == 4, f"Expected 4 entries for CERN-EOS, got {len(cern_eos_entries)}"

        cern_eos_write = [(k, v) for k, v in cern_eos_entries if k[2] == "WriteAccess"]
        assert len(cern_eos_write) == 1, "Should have exactly one WriteAccess entry for CERN-EOS"
        assert cern_eos_write[0][1] == "Active", "Degraded should be mapped to Active"

        cern_eos_check = [(k, v) for k, v in cern_eos_entries if k[2] == "CheckAccess"]
        assert len(cern_eos_check) == 1, "Should have exactly one CheckAccess entry for CERN-EOS"
        assert cern_eos_check[0][1] == "Banned", "Banned status should be preserved"

        # Verify ComputeElement entries
        ce_entries = [(k, v) for k, v in legacy_cache.items() if k[1] == "ComputingElement"]
        assert len(ce_entries) == 2, f"Expected 2 ComputeElement entries, got {len(ce_entries)}"

        ce2_entry = [(k, v) for k, v in ce_entries if k[0] == "CE2.example.com"]
        assert len(ce2_entry) == 1, "Should have exactly one entry for CE2.example.com"
        assert ce2_entry[0][1] == "Banned", "Probing should be mapped to Banned"

        # Verify FTS entries
        fts_entries = [(k, v) for k, v in legacy_cache.items() if k[1] == "FTS"]
        assert len(fts_entries) == 2, f"Expected 2 FTS entries, got {len(fts_entries)}"

        fts2_entry = [(k, v) for k, v in fts_entries if k[0] == "fts2.cern.ch"]
        assert len(fts2_entry) == 1, "Should have exactly one entry for fts2.cern.ch"
        assert fts2_entry[0][1] == "Banned", "Error should be mapped to Banned"

    def test_computing_element_only(self):
        """Test computing element translation in isolation."""
        mock_client = MagicMock()

        mock_client.rss.get_storage_status.return_value = {}
        mock_client.rss.get_compute_status.return_value = {
            "CE1.example.com": MockComputeElementStatus(all=MockStatus(allowed=True)),
            "CE2.example.com": MockComputeElementStatus(all=MockStatus(allowed=False)),
        }
        mock_client.rss.get_fts_status.return_value = {}

        result = get_statuses(mock_client, "Resource")
        assert result["OK"]

        legacy_cache = _legacy_cache(result["Value"])
        assert len(legacy_cache) == 2, f"Expected 2 cache entries, got {len(legacy_cache)}"

        for cache_key, cache_value in legacy_cache.items():
            assert cache_key[1] == "ComputingElement"
            assert cache_key[2] == "all"
            assert cache_value in ["Active", "Banned"]

    def test_fts_only(self):
        """Test FTS translation in isolation."""
        mock_client = MagicMock()

        mock_client.rss.get_storage_status.return_value = {}
        mock_client.rss.get_compute_status.return_value = {}
        mock_client.rss.get_fts_status.return_value = {
            "fts1.cern.ch": MockFTSStatus(all=MockStatus(allowed=True)),
            "fts2.cern.ch": MockFTSStatus(all=MockStatus(allowed=False, reason="Unknown")),
        }

        result = get_statuses(mock_client, "Resource")
        assert result["OK"]

        legacy_cache = _legacy_cache(result["Value"])
        assert len(legacy_cache) == 2, f"Expected 2 cache entries, got {len(legacy_cache)}"

        for cache_key, cache_value in legacy_cache.items():
            assert cache_key[1] == "FTS"
            assert cache_key[2] == "all"
            assert cache_value in ["Active", "Banned"]

    def test_site(self):
        """Test site translation: legacy site rows are 3-tuples (name, status, 'all')."""
        mock_client = MagicMock()

        mock_client.rss.get_site_status.return_value = {
            "CERN": MockSiteStatus(all=MockStatus(allowed=True)),
            "DESY": MockSiteStatus(all=MockStatus(allowed=False)),
        }

        # Call the adapter function
        result = get_statuses(mock_client, "Site")
        assert result["OK"]
        entries = result["Value"]

        # Site status uses the legacy row format: list of (name, status, VO) tuples,
        # with VO="all" because sites are VO-agnostic in the legacy cache
        assert isinstance(entries, list), "Result should be a list"
        assert len(entries) == 2, f"Expected 2 entries, got {len(entries)}"

        for entry in entries:
            assert isinstance(entry, tuple) and len(entry) == 3, f"Site row should be a 3-tuple, got {entry}"
            name, status, vo = entry  # pylint: disable=unused-variable
            assert status in ["Active", "Banned"]
            assert vo == "all", f"Site VO should be 'all', got {vo}"

        # Verify specific entries
        cern_entry = [e for e in entries if e[0] == "CERN"][0]
        assert cern_entry[1] == "Active"

        desy_entry = [e for e in entries if e[0] == "DESY"][0]
        assert desy_entry[1] == "Banned"

    def test_resource_golden_matches_legacy_translator(self):
        """Golden test: adapter output fed through the legacy ResourceStatus translator
        reproduces exactly what the legacy RPC path produces for the same raw rows."""
        mock_client = MagicMock()
        mock_client.rss.get_storage_status.return_value = {
            "CERN-EOS": MockStorageElementStatus(
                read=MockStatus(allowed=True),
                write=MockStatus(allowed=True, warnings="Degraded"),
                check=MockStatus(allowed=False, reason="Banned"),
                remove=MockStatus(allowed=True),
            ),
        }
        mock_client.rss.get_compute_status.return_value = {
            "CE1.example.com": MockComputeElementStatus(all=MockStatus(allowed=True)),
        }
        mock_client.rss.get_fts_status.return_value = {
            "fts1.cern.ch": MockFTSStatus(all=MockStatus(allowed=False, reason="Error")),
        }

        result = get_statuses(mock_client, "Resource")
        assert result["OK"]
        entries = result["Value"]

        # The raw rows emitted by the adapter are exactly the shape
        # rsClient.selectStatusElement returns, so passing them through the
        # legacy translator must yield the legacy cache (golden expectation).
        adapter_cache = getResourceCacheDict(entries)
        assert adapter_cache == {
            ("CERN-EOS", "StorageElement", "ReadAccess", None): "Active",
            ("CERN-EOS", "StorageElement", "WriteAccess", None): "Active",
            ("CERN-EOS", "StorageElement", "CheckAccess", None): "Banned",
            ("CERN-EOS", "StorageElement", "RemoveAccess", None): "Active",
            ("CE1.example.com", "ComputingElement", "all", None): "Active",
            ("fts1.cern.ch", "FTS", "all", None): "Banned",
        }

    def test_site_golden_matches_legacy_translator(self):
        """Golden test: adapter site rows fed through the legacy SiteStatus translator
        reproduce exactly what the legacy RPC path produces for the same raw rows."""
        mock_client = MagicMock()
        mock_client.rss.get_site_status.return_value = {
            "CERN": MockSiteStatus(all=MockStatus(allowed=True)),
            "DESY": MockSiteStatus(all=MockStatus(allowed=False)),
        }

        result = get_statuses(mock_client, "Site")
        assert result["OK"]
        entries = result["Value"]

        # Golden expectation: the legacy site cache is keyed by site name only
        # (the legacy translator uses (entry[0]): entry[1]).
        adapter_cache = getSiteCacheDict(entries)
        assert adapter_cache == {
            "CERN": "Active",
            "DESY": "Banned",
        }

    def test_resource_translation_error_result_shape(self):
        """translate_* functions return Result structures and their error paths are S_ERROR-free."""
        # Empty responses are valid: they translate to an empty legacy list
        res = translate_resource_status({}, "StorageElement")
        assert res["OK"] and res["Value"] == []

        res = translate_site_status({})
        assert res["OK"] and res["Value"] == []
