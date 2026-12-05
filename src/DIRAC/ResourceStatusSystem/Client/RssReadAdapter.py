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


def translate_resource_status(
    response: dict[str, Any],
    element_type: Literal["StorageElement"] | Literal["ComputeElement"] | Literal["FTS"],
) -> list[tuple]:
    """Generic function to translate element statuses from diracx format to legacy format.

    Args:
        response: Dictionary of element names to their status objects
        element_type: The type of element ("StorageElement", "ComputeElement", or "FTS")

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
                    None,
                )
            )
    return legacy_format


def translate_site_status(response: dict[str, SiteStatus]) -> list[tuple]:
    """Translate site status from diracx format to legacy format.

    Args:
        response: Dictionary of site names to SiteStatus

    Returns:
        List of tuples in legacy format: (site, status)

    """
    legacy_format = []
    for name, status in response.items():
        legacy_format.append((name, "Active" if status.all.additional_properties["allowed"] else "Banned"))
    return legacy_format


def get_resource_rss_status(client: DiracXClient) -> list[tuple]:
    """Get all resource statuses from the RSS API and translate to legacy format.

    Returns:
        List of tuples in legacy format: (name, element_type, status_type, status, vo)

    """
    status: list[tuple] = []
    # Storage elements
    response = client.rss.get_storage_status()
    status.extend(translate_resource_status(response, "StorageElement"))
    # Computing Elements
    response = client.rss.get_compute_status()
    status.extend(translate_resource_status(response, "ComputeElement"))
    # FTS
    response = client.rss.get_fts_status()
    status.extend(translate_resource_status(response, "FTS"))

    return status


def get_site_status(client: DiracXClient) -> list[tuple]:
    """Get site status from the RSS API and translate to legacy format.

    Returns:
        List of tuples in legacy format: (site, status)

    """
    response = client.rss.get_site_status()
    return translate_site_status(response)
