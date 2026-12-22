"""RSS API calling and translation for the read adapter module.

This module provides functionality to:
- Call diracx RSS API endpoints and translate the outputs
- Translate responses from new diracx format to legacy format
"""

from __future__ import annotations

from typing import Any, Literal

from diracx.client.models import (
    SiteStatus,
)

from DIRAC.Core.Security.DiracX import DiracXClient
from DIRAC.Core.Utilities.ReturnValues import S_ERROR, S_OK, DErrorReturnType, DOKReturnType

# Map of resource element type to the diracx client method that returns its statuses
RESOURCE_CLIENT_CALLS = {
    "StorageElement": "get_storage_status",
    "ComputingElement": "get_compute_status",
    "FTS": "get_fts_status",
}


def _to_legacy_status(value) -> str:
    """Translate a single diracx status value to its legacy "Active"/"Banned" string."""
    return "Active" if value.additional_properties["allowed"] else "Banned"


def translate_resource_status(
    response: dict[str, Any],
    element_type: Literal["StorageElement", "ComputingElement", "FTS"],
) -> DOKReturnType[list[tuple]] | DErrorReturnType:
    """Generic function to translate element statuses from diracx format to legacy format.

    Args:
        response: Dictionary of element names to their status objects
        element_type: The type of element ("StorageElement", "ComputingElement", or "FTS")

    Returns:
        List of tuples in legacy format: (name, element_type, status_type, status, vo)

    """
    status_fields = (
        {
            "ReadAccess": "read",
            "WriteAccess": "write",
            "CheckAccess": "check",
            "RemoveAccess": "remove",
        }
        if element_type == "StorageElement"
        else {"all": "all"}
    )

    legacy_format = []
    for name, status in response.items():
        for status_type, field_name in status_fields.items():
            legacy_format.append(
                (
                    name,
                    element_type,
                    status_type,
                    _to_legacy_status(getattr(status, field_name)),
                    None,  # TODO include the vo in the DiracX RSS API
                )
            )
    return S_OK(legacy_format)


def translate_site_status(response: dict[str, SiteStatus]) -> DOKReturnType[list[tuple]] | DErrorReturnType:
    """Translate site status from diracx format to legacy format.

    Sites are VO-agnostic in the legacy cache: every site is keyed with
    ``VO="all"`` (see ``SiteStatus.getSiteStatuses``), so rows are the legacy
    3-tuples ``(name, status, "all")``.

    Args:
        response: Dictionary of site names to SiteStatus

    Returns:
        List of tuples in legacy format: (site, status, "all")

    """
    legacy_format = []
    for name, status in response.items():
        legacy_format.append((name, _to_legacy_status(status.all), "all"))
    return S_OK(legacy_format)


def get_statuses(
    client: DiracXClient, element: Literal["Site", "Resource"]
) -> DOKReturnType[list[tuple]] | DErrorReturnType:
    """Get resource or site statuses from the RSS API and translate to legacy format.

    Args:
        client: DiracXClient instance used to get statuses
        element: The kind of status to get: "Site" or "Resource"

    Returns:
        List of tuples in legacy format: (site, status, "all") or
        (name, element_type, status_type, status, vo)

    """
    if element == "Site":
        try:
            response = client.rss.get_site_status()
        except Exception as e:
            return S_ERROR(f"Could not get site statuses: {e}")
        translated = translate_site_status(response)
        if not translated["OK"]:
            return translated
        return S_OK(translated["Value"])

    status: list[tuple] = []
    for element_type, method_name in RESOURCE_CLIENT_CALLS.items():
        try:
            response = getattr(client.rss, method_name)()
        except Exception as e:
            return S_ERROR(f"Could not get {element_type} statuses: {e}")
        translated = translate_resource_status(response, element_type)
        if not translated["OK"]:
            return translated
        status.extend(translated["Value"])

    return S_OK(status)
