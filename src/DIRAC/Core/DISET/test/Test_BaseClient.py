"""Unit tests for the connection retries of BaseClient"""
import errno

import pytest

from DIRAC.Core.DISET.private import BaseClient as BaseClientModule
from DIRAC.Core.DISET.private.BaseClient import BaseClient
from DIRAC.Core.Utilities.ReturnValues import S_ERROR, S_OK

URL = "dips://server.invalid:9135/Framework/Dummy"


def dnsFailure():
    return S_ERROR(errno.EAGAIN, "DNS lookup failed gaierror(-3, 'Temporary failure in name resolution')")


def connectionFailure():
    return S_ERROR("('192.0.2.1', 9135) timed out:TimeoutError('timed out')")


@pytest.fixture
def connectWith(monkeypatch):
    """Make the dips transports answer initAsClient with the given outcomes in turn"""
    sleeps = []
    monkeypatch.setattr(BaseClientModule.time, "sleep", sleeps.append)
    monkeypatch.setattr(BaseClientModule, "getGlobalTransportPool", lambda: FakeTransportPool())

    def connectWith(*outcomes):
        outcomes = list(outcomes)

        class FakeTransport:
            def __init__(self, *args, **kwargs):
                pass

            def initAsClient(self):
                return outcomes.pop(0)

            def setSocketTimeout(self, timeout):
                pass

        monkeypatch.setitem(BaseClientModule.gProtocolDict["dips"], "transport", FakeTransport)
        client = BaseClient(URL, useCertificates=False, skipCACheck=True)
        return client, client._connect(), sleeps

    return connectWith


class FakeTransportPool:
    def add(self, transport):
        return "trid"


def test_transient_dns_failure_retries_same_url(connectWith):
    client, result, sleeps = connectWith(dnsFailure(), S_OK())
    assert result["OK"], result
    assert client._BaseClient__bannedUrls == []
    assert len(sleeps) == 1


def test_persistent_dns_failure_is_returned(connectWith):
    client, result, _ = connectWith(*[dnsFailure()] * 10)
    assert not result["OK"]
    assert result["Errno"] == errno.EAGAIN
    assert client._BaseClient__bannedUrls == []


def test_connection_failure_bans_url(connectWith):
    client, result, _ = connectWith(connectionFailure(), S_OK())
    assert result["OK"], result
    assert client._BaseClient__bannedUrls == [URL]
