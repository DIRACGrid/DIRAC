"""Tests for :func:`get_scitag`.

``get_scitag`` normally fetches the VO/activity definitions from
https://scitags.org/api.json. That live API evolves over time (activities
can be renamed or get new ids) and can be unreachable from CI, so the tests
below mock the network call with a static fixture and never depend on the
remote content.
"""

from unittest.mock import Mock

import pytest

from DIRAC.DataManagementSystem.Client import FTS3Job
from DIRAC.DataManagementSystem.Client.FTS3Job import get_scitag

# Static stand-in for https://scitags.org/api.json with only the fields used
# by get_scitag(). The ids are arbitrary: they no longer need to match the
# live API since the network call is always mocked.
SCITAGS_API = {
    "experiments": [
        {
            "expId": 1,
            "expName": "default",
            "activities": [{"activityId": 1, "activityName": "default"}],
        },
        {
            "expId": 2,
            "expName": "atlas",
            "activities": [
                {"activityId": 1, "activityName": "default"},
                {"activityId": 3, "activityName": "Data Brokering"},
                {"activityId": 9, "activityName": "Debug"},
                {"activityId": 17, "activityName": "Analysis Input"},
                {"activityId": 18, "activityName": "Analysis Output"},
            ],
        },
        {
            "expId": 3,
            "expName": "cms",
            "activities": [
                {"activityId": 1, "activityName": "default"},
                {"activityId": 3, "activityName": "Cache"},
            ],
        },
    ]
}


def _clear_caches():
    # get_scitag() caches its results, and the fetched JSON, at module level:
    # empty them so each test runs against a fresh (mocked) fetch
    FTS3Job._scitag_cache.clear()
    FTS3Job._scitag_json_cache.clear()


@pytest.fixture(autouse=True)
def mocked_scitags_api(monkeypatch):
    """Serve SCITAGS_API instead of hitting scitags.org."""
    response = Mock()
    response.json.return_value = SCITAGS_API
    response.raise_for_status.return_value = None
    get = Mock(return_value=response)
    monkeypatch.setattr(FTS3Job.requests, "get", get)
    _clear_caches()
    yield get
    _clear_caches()


class TestGetScitag:
    def test_valid_vo_and_activity(self):
        """Test get_scitag with valid VO and activity."""
        result = get_scitag("atlas", "Analysis Input")
        expected = 2 << 6 | 17
        assert result == expected

    def test_valid_vo_no_activity(self):
        """Test get_scitag with valid VO but no specific activity (should use default)."""
        result = get_scitag("cms")
        expected = 3 << 6 | 1
        assert result == expected

    def test_invalid_vo(self):
        """Test get_scitag with invalid VO (should use default vo_id=1)."""
        result = get_scitag("nonexistent")
        expected = 1 << 6 | 1  # default vo_id=1, default activity_id=1
        assert result == expected

    def test_valid_vo_invalid_activity(self):
        """Test get_scitag with valid VO but invalid activity."""
        result = get_scitag("atlas", "nonexistent_activity")
        expected = 2 << 6 | 1  # default activity_id=1
        assert result == expected

    def test_case_insensitive_vo(self):
        """Test that VO matching is case insensitive."""
        result = get_scitag("ATLAS", "Data Brokering")
        expected = 2 << 6 | 3
        assert result == expected


@pytest.mark.parametrize(
    "vo,activity,expected_vo_id,expected_activity_id",
    [
        ("atlas", "Analysis Output", 2, 18),
        ("atlas", "Debug", 2, 9),
        ("cms", "Cache", 3, 3),
        ("cms", "default", 3, 1),
        ("nonexistent", "any", 1, 1),  # defaults
        ("atlas", "nonexistent", 2, 1),  # valid vo, invalid activity
    ],
)
def test_parametrized_scenarios(vo, activity, expected_vo_id, expected_activity_id):
    """Parametrized test for various VO and activity combinations."""
    result = get_scitag(vo, activity)
    expected = expected_vo_id << 6 | expected_activity_id
    assert result == expected


@pytest.mark.parametrize(
    "vo,expected_result",
    [
        ("atlas", 2 << 6 | 1),  # Should use default activity
        ("cms", 3 << 6 | 1),  # Should use default activity
        ("unknown", 1 << 6 | 1),  # Should use all defaults
    ],
)
def test_no_activity_parameter(vo, expected_result):
    """Test behavior when no activity parameter is provided."""
    result = get_scitag(vo)
    assert result == expected_result


def test_network_failure_falls_back_to_defaults(mocked_scitags_api):
    """If scitags.org cannot be reached, the default values are used."""
    mocked_scitags_api.side_effect = ConnectionError("no network")
    assert get_scitag("atlas", "Analysis Input") == 1 << 6 | 1


def test_api_is_fetched_only_once(mocked_scitags_api):
    """Repeated calls are served from the caches, not from the network."""
    assert get_scitag("atlas", "Debug") == 2 << 6 | 9
    assert get_scitag("atlas", "Debug") == 2 << 6 | 9
    assert get_scitag("cms", "Cache") == 3 << 6 | 3
    assert mocked_scitags_api.call_count == 1
