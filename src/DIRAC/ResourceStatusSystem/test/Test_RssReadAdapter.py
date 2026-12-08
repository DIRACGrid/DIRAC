"""Tests for the RSS Read Adapter.

This test verifies that the RSS read adapter can be integrated with the
ResourceStatus system and produces output in the correct format.
"""

# pylint: disable=wrong-import-position, missing-docstring
from unittest.mock import MagicMock, patch

import pytest

from DIRAC import gLogger
from DIRAC.ResourceStatusSystem.Client.RssReadAdapter import get_resource_rss_status, get_site_status

# Set up logging
gLogger.setLevel("DEBUG")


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

    @patch("DIRAC.ResourceStatusSystem.Client.RssReadAdapter.DiracXClient")
    def test_rss_status_format(self, mock_diracx_client):
        """Test that adapter output is compatible with ResourceStatus cache format."""
        # Mock the diracx client and its response
        mock_client = MagicMock()
        mock_diracx_client.return_value.__enter__.return_value = mock_client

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
        result = get_resource_rss_status(mock_client)
        assert result["OK"]
        result = result["Value"]
        # Verify the output can be converted to the format expected by ResourceStatus
        # The ResourceStatus cache expects: {(name, elementType, statusType, vo): status}
        legacy_cache = {}
        for entry in result:
            name, element_type, status_type, status, vo = entry
            cache_key = (name, element_type, status_type, vo)
            legacy_cache[cache_key] = status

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

    @patch("DIRAC.ResourceStatusSystem.Client.RssReadAdapter.DiracXClient")
    def test_computing_element_only(self, mock_diracx_client):
        """Test computing element translation in isolation."""
        mock_client = MagicMock()
        mock_diracx_client.return_value.__enter__.return_value = mock_client

        mock_client.rss.get_storage_status.return_value = {}
        mock_client.rss.get_compute_status.return_value = {
            "CE1.example.com": MockComputeElementStatus(all=MockStatus(allowed=True)),
            "CE2.example.com": MockComputeElementStatus(all=MockStatus(allowed=False)),
        }
        mock_client.rss.get_fts_status.return_value = {}

        result = get_resource_rss_status(mock_client)
        assert result["OK"]
        result = result["Value"]

        legacy_cache = {}
        for entry in result:
            name, element_type, status_type, status, vo = entry
            cache_key = (name, element_type, status_type, vo)
            legacy_cache[cache_key] = status

        assert len(legacy_cache) == 2, f"Expected 2 cache entries, got {len(legacy_cache)}"

        for cache_key, cache_value in legacy_cache.items():
            assert cache_key[1] == "ComputingElement"
            assert cache_key[2] == "all"
            assert cache_value in ["Active", "Banned"]

    @patch("DIRAC.ResourceStatusSystem.Client.RssReadAdapter.DiracXClient")
    def test_fts_only(self, mock_diracx_client):
        """Test FTS translation in isolation."""
        mock_client = MagicMock()
        mock_diracx_client.return_value.__enter__.return_value = mock_client

        mock_client.rss.get_storage_status.return_value = {}
        mock_client.rss.get_compute_status.return_value = {}
        mock_client.rss.get_fts_status.return_value = {
            "fts1.cern.ch": MockFTSStatus(all=MockStatus(allowed=True)),
            "fts2.cern.ch": MockFTSStatus(all=MockStatus(allowed=False, reason="Unknown")),
        }

        result = get_resource_rss_status(mock_client)
        assert result["OK"]
        result = result["Value"]

        legacy_cache = {}
        for entry in result:
            name, element_type, status_type, status, vo = entry
            cache_key = (name, element_type, status_type, vo)
            legacy_cache[cache_key] = status

        assert len(legacy_cache) == 2, f"Expected 2 cache entries, got {len(legacy_cache)}"

        for cache_key, cache_value in legacy_cache.items():
            assert cache_key[1] == "FTS"
            assert cache_key[2] == "all"
            assert cache_value in ["Active", "Banned"]

    @patch("DIRAC.ResourceStatusSystem.Client.RssReadAdapter.DiracXClient")
    def test_site(self, mock_diracx_client):
        """Test site with ResourceStatus format."""
        # Mock the diracx client and its response
        mock_client = MagicMock()
        mock_diracx_client.return_value.__enter__.return_value = mock_client

        mock_client.rss.get_site_status.return_value = {
            "CERN": MockSiteStatus(all=MockStatus(allowed=True)),
            "DESY": MockSiteStatus(all=MockStatus(allowed=False)),
        }

        # Call the adapter function
        result = get_site_status(mock_client)
        assert result["OK"]
        result = result["Value"]

        # Site status uses a different format: list of (name, status) tuples
        assert isinstance(result, list), "Result should be a list"
        assert len(result) == 2, f"Expected 2 entries, got {len(result)}"

        for entry in result:
            assert isinstance(entry, tuple) and len(entry) == 2
            name, status = entry
            assert status in ["Active", "Banned"]

        # Verify specific entries
        cern_entry = [e for e in result if e[0] == "CERN"][0]
        assert cern_entry[1] == "Active"

        desy_entry = [e for e in result if e[0] == "DESY"][0]
        assert desy_entry[1] == "Banned"
