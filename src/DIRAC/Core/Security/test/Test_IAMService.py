"""Tests for IAMService on the v9.0 branch.

Only covers the handling of users without certificates. The richer tests on
integration (voms-role filtering, role-string conversion) rely on helpers that
are not part of v9.0.
"""

import pytest

VO = "ctao.dpps.test"


def _iam_user(user_name, certificates=None, groups=("ctao.dpps.test",)):
    """Build a minimal SCIM user record as returned by IAM."""
    indigo = {"attributes": []}
    if certificates is not None:
        indigo["certificates"] = certificates
    return {
        "id": f"id-{user_name}",
        "userName": user_name,
        "name": {"formatted": user_name},
        "active": True,
        "emails": [{"value": f"{user_name}@example.org"}],
        "groups": [{"display": g} for g in groups],
        "urn:indigo-dc:scim:schemas:IndigoUser": indigo,
    }


def _cert(cn):
    return {"subjectDn": f"CN={cn}", "issuerDn": "CN=Test CA"}


@pytest.fixture
def iam_service():
    from DIRAC.ConfigurationSystem.Client.Config import gConfig
    from DIRAC.Core.Security.IAMService import IAMService

    gConfig.setOptionValue("/Resources/IdProviders/dummy/issuer", "https://iam.test.example")
    gConfig.setOptionValue(f"/Registry/VO/{VO}/IdProvider", "dummy")
    return IAMService(access_token="dummy", vo=VO)


def test_users_without_certificates_are_skipped(iam_service):
    # the class caches the user dump, so setting it prevents any contact with an IAM
    iam_service.iam_users_raw = [
        _iam_user("with-cert", certificates=[_cert("With Cert")]),
        _iam_user("no-cert-key"),  # no "certificates" entry at all
        _iam_user("empty-certs", certificates=[]),
    ]

    result = iam_service.getUsers()

    assert result["OK"]
    assert result["Value"]["Errors"] == []
    assert list(result["Value"]["Users"]) == ["/CN=With Cert"]
    assert result["Value"]["Users"]["/CN=With Cert"]["nickname"] == "with-cert"


def test_convert_user_without_certificates_returns_empty(iam_service):
    assert iam_service.convert_iam_to_voms(_iam_user("no-cert-key")) == {}

