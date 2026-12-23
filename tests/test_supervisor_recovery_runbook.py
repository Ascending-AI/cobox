"""The supervisor-recovery driver's stand-in config loads in both config forms (cobox#153)."""

import importlib.util
from pathlib import Path

import pytest

from cobox.core.config import load_config

spec = importlib.util.spec_from_file_location(
    "supervisor_recovery_validate",
    Path(__file__).parents[1] / "runbooks/supervisor-recovery/validate.py",
)
validate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(validate)

COMMON = """kubernetes = false
state_dir = "{state}"
bind = "127.0.0.1:18999"
daemon_id = "s123"
pressure_relief = false
auto_update = false
"""
# As runbooks/sandbox.py copies an apps-form box config (ADR 0023).
APPS = """[classes.build]
priority = "foreground"
enabled = true
[stores.appb-pg]
kind = "postgres"
container = "appb-postgres-1"
user = "appb"
default = true
[apps.appb]
repository = "/srv/code/appb"
postgres = "appb-pg"
"""
SINGLE = """repository = "/srv/code/appa"
secrets_source = "/srv/code/appa/.env"
[classes.build]
priority = "foreground"
enabled = true
[infra]
postgres_container = "appa-postgres"
"""


@pytest.mark.parametrize("form", ["apps", "single"])
def test_stand_in_config_serves_only_the_scenario_app(tmp_path, form):
    sandbox = COMMON.format(state=tmp_path / "state") + (APPS if form == "apps" else SINGLE)
    app = tmp_path / "app"
    path = tmp_path / "config.toml"
    path.write_text(
        validate.stand_in_config(sandbox, app, classes={"recovery-hold": {"enabled": False}})
    )

    config = load_config(path, create=False)

    (entry,) = config.app_entries
    assert entry.repository == app
    assert entry.secrets_source == app / "secrets.env"
    assert not config.classes.is_enabled("recovery-hold")
    assert config.classes.is_enabled("build")
    assert config.daemon_id == "s123" and config.kubernetes is False
    if form == "apps":
        assert entry.name == validate.APP and not config.stores
    else:
        assert entry.name is None
        assert config.infra.postgres_container == "appa-postgres"
