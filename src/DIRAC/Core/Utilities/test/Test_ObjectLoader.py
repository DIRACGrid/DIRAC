import pytest

from DIRAC import S_OK
from DIRAC.Core.Utilities.ObjectLoader import ObjectLoader
from DIRAC.Core.DISET.RequestHandler import RequestHandler
from DIRAC.Core.Tornado.Server.TornadoService import TornadoService


def _check(result):
    assert result["OK"], result["Message"]
    return result["Value"]


def test_load():
    _check(ObjectLoader().loadObject("Core.Utilities.List", "fromChar"))
    _check(ObjectLoader().loadObject("Core.Utilities.ObjectLoader", "ObjectLoader"))
    assert _check(ObjectLoader().loadObject("Core.Utilities.ObjectLoader")) is ObjectLoader
    dataFilter = _check(ObjectLoader().getObjects("WorkloadManagementSystem.Service", ".*Handler"))
    dataClass = _check(ObjectLoader().getObjects("WorkloadManagementSystem.Service", parentClass=RequestHandler))
    tornadoDataClass = _check(ObjectLoader().getObjects("WorkloadManagementSystem.Service", parentClass=TornadoService))

    assert sorted(dataFilter) == sorted(set(dataClass).union(set(tornadoDataClass)))


@pytest.mark.parametrize("nReloads", [0, 1, 2, 3])
def test_extensionPriorityAfterReload(monkeypatch, nReloads):
    """Extensions must be searched before DIRAC, however many times the root modules are reloaded"""

    def fakeImport(modName, hideExceptions=False):
        return S_OK(modName if modName.startswith(("MyExtension.", "DIRAC.")) else None)

    monkeypatch.setattr("DIRAC.Core.Utilities.ObjectLoader.extensionsByPriority", lambda: ["MyExtension", "DIRAC"])
    monkeypatch.setattr("DIRAC.Core.Utilities.ObjectLoader.recurseImport", fakeImport)

    # Bypass the singleton to leave the shared instance untouched
    loader = ObjectLoader.__new__(ObjectLoader)
    loader.__init__()
    for _ in range(nReloads):
        loader.reloadRootModules()

    assert _check(loader.loadModule("Some.Module")) == "MyExtension.Some.Module"
