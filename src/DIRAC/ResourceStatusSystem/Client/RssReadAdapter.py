"""RSS API calling and translation for the read adapter module.

This module provides functionality to:
- Call diracx RSS API endpoints and translate the outputs
- Translate responses from new diracx format to legacy format
"""

from __future__ import annotations

from typing import Any, Literal

from DIRACCommon.Core.Utilities.ReturnValues import S_ERROR, S_OK, DErrorReturnType, DOKReturnType
from diracx.client.models import (
    SiteStatus,
)

from DIRAC.Core.Security.DiracX import DiracXClient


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
            value = getattr(status, field_name)
            legacy_format.append(
                (
                    name,
                    element_type,
                    status_type,
                    "Active" if value.additional_properties["allowed"] else "Banned",
                    None,  # TODO include the vo in the DiracX RSS API
                )
            )
    return S_OK(legacy_format)


def translate_site_status(response: dict[str, SiteStatus]) -> DOKReturnType[list[tuple]] | DErrorReturnType:
    """Translate site status from diracx format to legacy format.

    Args:
        response: Dictionary of site names to SiteStatus

    Returns:
        List of tuples in legacy format: (site, status)

    """
    legacy_format = []
    for name, status in response.items():
        legacy_format.append((name, "Active" if status.all.additional_properties["allowed"] else "Banned"))
    return S_OK(legacy_format)


def get_statuses(
    client: DiracXClient, element: Literal["Site", "Resource"]
) -> DOKReturnType[list[tuple]] | DErrorReturnType:
    """Get resource or site statuses from the RSS API and translate to legacy format.

    Args:
        client: DiracXClient instance used to get statuses
        element: The type of element for which to get statuses ("Site" or "Resource")

    Returns:
        List of tuples in legacy format: (site, status) or (name, element_type, status_type, status, vo)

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
    else:
        status: list[tuple] = []
        # Storage elements
        try:
            response = client.rss.get_storage_status()
        except Exception as e:
            return S_ERROR(f"Could not get storage elements statuses: {e}")
        translated = translate_resource_status(response, "StorageElement")
        if not translated["OK"]:
            return translated
        status.extend(translated["Value"])
        # Computing Elements
        try:
            response = client.rss.get_compute_status()
        except Exception as e:
            return S_ERROR(f"Could not get computing elements statuses: {e}")
        translated = translate_resource_status(response, "ComputingElement")
        if not translated["OK"]:
            return translated
        status.extend(translated["Value"])
        # FTS
        try:
            response = client.rss.get_fts_status()
        except Exception as e:
            return S_ERROR(f"Could not get fts statuses: {e}")
        translated = translate_resource_status(response, "FTS")
        if not translated["OK"]:
            return translated
        status.extend(translated["Value"])

        return S_OK(status)
