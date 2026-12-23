"""Every host port is checked, including ports of legacy deployments."""

import socket

import pytest

from cobox.core.ports import require_available


def test_listening_host_port_refuses_start():
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        port = listener.getsockname()[1]
        with pytest.raises(ValueError, match="already listening"):
            require_available("new", {"arbitrary-app-forward": port}, [])


def test_recorded_port_of_legacy_row_refuses_start(monkeypatch):
    monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: set())
    rows = [
        {"instance": "old", "state": "ready", "legacy": True, "ports": {"other-app-port": 17651}}
    ]
    with pytest.raises(ValueError, match="deployment old"):
        require_available("new", {"web": 17651}, rows)


def test_compatibility_recorded_ports_are_checked(monkeypatch):
    monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: set())
    rows = [{"instance": "old", "state": "ready", "ports": {}, "control_plane_port": 17652}]
    with pytest.raises(ValueError, match="deployment old"):
        require_available("new", {"web": 17652}, rows)


def test_gone_rows_do_not_reserve_ports(monkeypatch):
    monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: set())
    require_available(
        "new", {"web": 17653}, [{"instance": "old", "state": "gone", "ports": {"web": 17653}}]
    )


@pytest.mark.parametrize("ports", [{"a": 0}, {"a": 65536}, {"a": True}, {"a": 17654, "b": 17654}])
def test_invalid_or_duplicate_ports_refuse(ports, monkeypatch):
    monkeypatch.setattr("cobox.core.ports.listening_ports", lambda: set())
    with pytest.raises(ValueError):
        require_available("new", ports, [])
