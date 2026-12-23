"""Unit tests for A4.1 store-agnostic CoW volume fixtures (ADR 0027 Sections 2 & 3)."""

from __future__ import annotations

import json
import subprocess
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest

from cobox import cli
from cobox.core import doctor, ownership, resource_usage, runtimes, shell
from cobox.core.config import Storage, load_config
from cobox.core.db import Database
from cobox.core.ledger import Ledger
from cobox.core.models import timestamp, utc_now
from cobox.fixtures import drift, volumes
from cobox.fixtures.api import (
    VolumeError,
    capture_fixture_volume,
    clone_fixture_volume,
    create_deployment_volume,
    detect_volume_driver,
    drop_deployment_volumes,
    drop_fixture_volumes,
    volume_env_vars,
)
from cobox.hangar import retarget, reuse
from cobox.hangar.app.manage import app_verify
from cobox.hangar.app.results import Describe, parse_result
from cobox.hangar.gc import GarbageCollector
from cobox.hangar.provision import Provisioner, ProvisionRefused


def _make_config(tmp_path: Path, extra_toml: str = ""):
    state = tmp_path / "state"
    cfg_path = tmp_path / "config.toml"
    cfg_path.write_text(
        f'state_dir = "{state}"\n'
        'daemon_id = "v001"\n'
        'bind = "127.0.0.1:18770"\n'
        "kubernetes = false\n"
        "auto_update = false\n"
        f"{extra_toml}\n",
        encoding="utf-8",
    )
    return load_config(cfg_path, create=False), cfg_path


def _make_ledger(config) -> Ledger:
    from conftest import copy_template_db

    copy_template_db(config.database_path)
    db = Database(config.database_path)
    ownership.lock_identity(config, db)
    return Ledger(db, config=config)


def _seed_deployment(ledger: Ledger, instance: str = "vol1", uid: str = "uid-vol1"):
    with ledger.database.transaction() as conn:
        conn.execute(
            "INSERT INTO deployment("
            "instance,namespace,release,checkout_path,kind,state,owner,protected,"
            "app_host,base_url,keep_data,created_at,uid,app_contract,runtime"
            ") VALUES (?,?,?,?,'cobox','ready','tester',0,'h','http://127.0.0.1:9000',"
            "0,?,?,1,'host')",
            (instance, f"ns-{instance}", f"rel-{instance}", "/tmp/work", timestamp(), uid),
        )
    return ledger.get_deployment(instance)


# ---------------------------------------------------------------------------
# 1. Box config [storage] validation
# ---------------------------------------------------------------------------


def test_storage_config_defaults_and_custom_values(tmp_path: Path) -> None:
    cfg, _ = _make_config(tmp_path)
    assert cfg.storage == Storage()
    assert cfg.cow_root == cfg.state_dir / "volumes"

    custom_root = tmp_path / "custom-cow"
    cfg2, _ = _make_config(
        tmp_path,
        f"[storage]\n"
        f'cow_root = "{custom_root}"\n'
        'driver = "xfs-reflink"\n'
        'fallback = "refuse"\n'
        "copy_cap_bytes = 4096\n",
    )
    assert cfg2.cow_root == custom_root
    assert cfg2.storage.driver == "xfs-reflink"
    assert cfg2.storage.fallback == "refuse"
    assert cfg2.storage.copy_cap_bytes == 4096


@pytest.mark.parametrize(
    ("toml", "match"),
    [
        ('[storage]\ndriver = "overlayfs"\n', "OverlayFS is banned.*next:"),
        ('[storage]\ndriver = "dm-thin"\n', "dm-thin is excluded.*next:"),
        ('[storage]\ndriver = "loop-lvm"\n', "loop-lvm is excluded.*next:"),
        ('[storage]\ndriver = "unknown-drv"\n', "storage.driver must be one of.*next:"),
        ('[storage]\nfallback = "silent"\n', "storage.fallback must be one of.*next:"),
        ("[storage]\ncopy_cap_bytes = 0\n", "storage.copy_cap_bytes must be a positive.*next:"),
        ('[storage]\ncow_root = "relative/path"\n', "storage.cow_root must be an absolute.*next:"),
        ('[storage]\ndriver = "zfs"\n', "requires storage.zfs_dataset.*next:"),
        ('[storage]\ndriver = "zfs"\nzfs_dataset = "../bad"\n', "valid ZFS dataset.*next:"),
        ("[storage]\nunknown_key = 1\n", "not a valid \\[storage\\] setting.*next:"),
    ],
)
def test_storage_config_validation_fails_fast_with_next(
    tmp_path: Path, toml: str, match: str
) -> None:
    with pytest.raises(ValueError, match=match):
        _make_config(tmp_path, toml)


# ---------------------------------------------------------------------------
# 2. OverlayFS ban, statfs, mountinfo, sidecar ownership, and symlink refusal
# ---------------------------------------------------------------------------


def test_overlayfs_hard_ban_refuses_all_drivers(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.OVERLAYFS_SUPER_MAGIC)
    with pytest.raises(ownership.OverlayFSRefused, match="OverlayFS") as exc_info:
        ownership.require_not_overlayfs(tmp_path)
    assert exc_info.value.next_command == "cobox init --cow-image"

    # Even explicit driver="copy", fallback="allow" must refuse OverlayFS.
    with pytest.raises(ownership.OverlayFSRefused):
        detect_volume_driver(tmp_path, Storage(driver="copy", fallback="allow"))


def test_btrfs_mountinfo_parsing_handles_overmounts_and_escapes(tmp_path: Path) -> None:
    target = tmp_path / "my volumes" / "sub"
    target.mkdir(parents=True)
    escaped_mp = str(tmp_path / "my volumes").replace(" ", r"\040")
    mountinfo = tmp_path / "mountinfo"
    mountinfo.write_text(
        f"10 1 0:30 / / rw,relatime - ext4 /dev/sda1 rw\n"
        f"11 10 0:31 / {escaped_mp} rw,noatime - btrfs /dev/loop0 rw,space_cache=v2\n"
        f"12 10 0:31 / {escaped_mp} rw,noatime - btrfs /dev/loop0 "
        f"rw,user_subvol_rm_allowed,discard=async\n",
        encoding="utf-8",
    )
    has_opt, mp = ownership.btrfs_mount_has_user_subvol_rm_allowed(target, mountinfo_path=mountinfo)
    assert has_opt is True
    assert mp == str(tmp_path / "my volumes")

    mountinfo.write_text(
        f"11 10 0:31 / {escaped_mp} rw,noatime - btrfs /dev/loop0 rw,space_cache=v2\n",
        encoding="utf-8",
    )
    has_opt2, mp2 = ownership.btrfs_mount_has_user_subvol_rm_allowed(
        target, mountinfo_path=mountinfo
    )
    assert has_opt2 is False
    assert mp2 == str(tmp_path / "my volumes")


def test_stamp_before_populate_and_symlink_refusal(tmp_path: Path) -> None:
    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    dep = _seed_deployment(ledger)
    cow_root = cfg.cow_root

    wrapper = volumes.deployment_volume_wrapper(cow_root, dep.uid, "pgdata")
    payload = ownership.stamp_volume(
        cfg,
        wrapper,
        kind="deployment",
        volume="pgdata",
        cow_root=cow_root,
        driver="copy",
        deployment=dep,
        ledger=ledger,
    )
    assert payload["daemon"] == "v001"
    assert payload["deployment"] == dep.uid
    assert payload["volume"] == "pgdata"
    assert payload["kind"] == "deployment"
    assert (wrapper / "cobox-owner.json").is_file()
    assert not (wrapper / "data").exists()

    # Refuses if data/ already exists without cobox-owner.json.
    bad_wrapper = volumes.deployment_volume_wrapper(cow_root, dep.uid, "preexisting")
    (bad_wrapper / "data").mkdir(parents=True)
    with pytest.raises(ownership.NotOwned, match="already exists without cobox-owner.json"):
        ownership.stamp_volume(
            cfg,
            bad_wrapper,
            kind="deployment",
            volume="preexisting",
            cow_root=cow_root,
            driver="copy",
            deployment=dep,
            ledger=ledger,
        )

    # Refuses symlinked wrapper directory.
    real_target = tmp_path / "outside"
    real_target.mkdir()
    sym_wrapper = volumes.deployment_volume_wrapper(cow_root, dep.uid, "symvol")
    sym_wrapper.parent.mkdir(parents=True, exist_ok=True)
    sym_wrapper.symlink_to(real_target)
    stamp = ownership.read_volume_stamp(sym_wrapper, cow_root=cow_root)
    assert stamp.error and "symlink" in stamp.error
    with pytest.raises(ownership.NotOwned, match="symlink"):
        ownership.stamp_volume(
            cfg,
            sym_wrapper,
            kind="deployment",
            volume="symvol",
            cow_root=cow_root,
            driver="copy",
            deployment=dep,
            ledger=ledger,
        )

    # Refuses symlinked data/ inside an otherwise stamped wrapper.
    (wrapper / "data").symlink_to(real_target)
    data_stamp = ownership.read_volume_stamp(wrapper, cow_root=cow_root)
    assert data_stamp.error and "symlink" in data_stamp.error
    with pytest.raises(ownership.NotOwned, match="symlink"):
        ownership.check_volume(
            cfg, wrapper, "drop", deployment=dep, volume="pgdata", cow_root=cow_root, ledger=ledger
        )


def test_replace_volume_stamp_for_takeover(tmp_path: Path) -> None:
    cfg, _ = _make_config(tmp_path)
    cow_root = cfg.cow_root
    wrapper = volumes.deployment_volume_wrapper(cow_root, "uid-dead", "data")
    wrapper.mkdir(parents=True)
    (wrapper / "cobox-owner.json").write_text(
        json.dumps(
            {
                "daemon": "d999",
                "deployment": "uid-dead",
                "kind": "deployment",
                "volume": "data",
                "cow_root": str(cow_root.resolve()),
                "driver": "copy",
            }
        )
        + "\n",
        encoding="utf-8",
    )
    dep = SimpleNamespace(uid="uid-dead", instance="dead1", taken_from_daemon="d999")
    checked: list[str] = []
    ownership.replace_volume_stamp_for_takeover(
        wrapper, dep, "v001", lambda: checked.append("dead"), cow_root=cow_root
    )
    assert checked == ["dead"]
    assert ownership.read_volume_stamp(wrapper, cow_root=cow_root).daemon == "v001"
    # Idempotent on resume.
    ownership.replace_volume_stamp_for_takeover(
        wrapper, dep, "v001", lambda: checked.append("again"), cow_root=cow_root
    )
    assert checked == ["dead"]


# ---------------------------------------------------------------------------
# 3. Real copy driver + cap + immutability + config change resilience
# ---------------------------------------------------------------------------


def test_copy_driver_lifecycle_cap_and_config_change_resilience(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    cfg, _ = _make_config(
        tmp_path,
        '[storage]\ndriver = "auto"\nfallback = "warn"\ncopy_cap_bytes = 256\n',
    )
    ledger = _make_ledger(cfg)
    dep1 = _seed_deployment(ledger, "app1", "uid-app1")

    created = create_deployment_volume(cfg, ledger, dep1, "data", mount_path="/data")
    assert created["driver"] == "copy"
    assert created["backend"] == "copy"
    assert "non-CoW" in (created["warning"] or "")
    assert ledger.list_volume_intents() == []

    data_dir = Path(created["data_path"])
    (data_dir / "state.txt").write_text("hello-volume", encoding="utf-8")

    # Capture immutable fixture volume.
    captured = capture_fixture_volume(cfg, ledger, "fx-vol-1", dep1, "data", created)
    assert captured["driver"] == "copy"
    assert captured["backend"] == "copy"
    assert captured["immutability"] == "posix-ro"
    assert captured["file_count"] == 1
    assert captured["size_bytes"] == len("hello-volume")
    assert "non-CoW" in (captured["warning"] or "")

    # Fixture data file must be read-only (no write bits).
    fx_file = Path(captured["data_path"]) / "state.txt"
    assert (fx_file.stat().st_mode & 0o222) == 0

    # Clone into second deployment -> writable and isolated.
    dep2 = _seed_deployment(ledger, "app2", "uid-app2")
    cloned = clone_fixture_volume(cfg, ledger, dep2, "fx-vol-1", "data", captured)
    clone_file = Path(cloned["data_path"]) / "state.txt"
    assert clone_file.read_text(encoding="utf-8") == "hello-volume"
    clone_file.write_text("mutated-in-clone", encoding="utf-8")
    assert fx_file.read_text(encoding="utf-8") == "hello-volume"

    # Copy cap enforcement: > 256 bytes refuses with cobox init --cow-image hint under warn.
    (data_dir / "big.bin").write_bytes(b"x" * 300)
    with pytest.raises(VolumeError, match="copy_cap_bytes") as cap_err:
        capture_fixture_volume(cfg, ledger, "fx-vol-big", dep1, "data", created)
    assert cap_err.value.next_command == "cobox init --cow-image"

    # Under fallback = "allow", capture above cap succeeds.
    cfg_allow = replace(cfg, storage=replace(cfg.storage, fallback="allow"))
    captured_big = capture_fixture_volume(cfg_allow, ledger, "fx-vol-big", dep1, "data", created)
    assert captured_big["size_bytes"] >= 300

    # Changing config.storage.cow_root later must NOT strand existing recorded volumes.
    cfg_moved = replace(cfg, storage=replace(cfg.storage, cow_root=tmp_path / "elsewhere"))
    drop_deployment_volumes(cfg_moved, ledger, dep1)
    drop_deployment_volumes(cfg_moved, ledger, dep2)
    assert not Path(created["path"]).exists()
    assert not Path(cloned["path"]).exists()

    drop_fixture_volumes(cfg_moved, ledger, "fx-vol-1")
    drop_fixture_volumes(cfg_moved, ledger, "fx-vol-big")
    assert not Path(captured["path"]).exists()
    assert not Path(captured_big["path"]).exists()


def test_copy_fallback_refuse_blocks_non_cow(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    with pytest.raises(VolumeError, match="fallback = 'refuse'") as err:
        detect_volume_driver(tmp_path, Storage(driver="auto", fallback="refuse"))
    assert err.value.next_command == "cobox init --cow-image"


# ---------------------------------------------------------------------------
# 4. Mocked btrfs, xfs-reflink, and zfs drivers
# ---------------------------------------------------------------------------


def test_btrfs_driver_mount_option_and_ro_delete_sequence(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.BTRFS_SUPER_MAGIC)
    monkeypatch.setattr(volumes.shutil, "which", lambda name, **_kw: f"/usr/bin/{name}")

    # Missing user_subvol_rm_allowed fails fast with exact remount command.
    monkeypatch.setattr(
        volumes,
        "btrfs_mount_has_user_subvol_rm_allowed",
        lambda _p, **_kw: (False, "/mnt/btrfs"),
    )
    with pytest.raises(VolumeError, match="user_subvol_rm_allowed") as err:
        detect_volume_driver(tmp_path, Storage(driver="auto"))
    assert err.value.next_command == "sudo mount -o remount,user_subvol_rm_allowed /mnt/btrfs"

    # With user_subvol_rm_allowed, verify create -> capture -r -> clone -> ro=false + delete.
    monkeypatch.setattr(
        volumes,
        "btrfs_mount_has_user_subvol_rm_allowed",
        lambda _p, **_kw: (True, "/mnt/btrfs"),
    )
    calls: list[list[str]] = []
    stamp_seen_before_create: list[bool] = []

    def fake_run(argv, **_kw):
        calls.append(list(argv))
        if argv[:3] == ["btrfs", "subvolume", "create"]:
            data = Path(argv[3])
            stamp_seen_before_create.append((data.parent / "cobox-owner.json").is_file())
            data.mkdir(parents=True)
        elif argv[:4] == ["btrfs", "subvolume", "snapshot", "-r"]:
            Path(argv[5]).mkdir(parents=True)
            (Path(argv[5]) / "snap.dat").write_text("btrfs-data")
        elif argv[:3] == ["btrfs", "subvolume", "snapshot"]:
            Path(argv[4]).mkdir(parents=True)
        elif argv[:3] == ["btrfs", "subvolume", "delete"]:
            import shutil

            shutil.rmtree(Path(argv[3]))
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(shell, "run", fake_run)
    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    dep = _seed_deployment(ledger, "b1", "uid-b1")
    dep2 = _seed_deployment(ledger, "b2", "uid-b2")

    created = create_deployment_volume(cfg, ledger, dep, "db")
    assert stamp_seen_before_create == [True]
    assert created["driver"] == "btrfs"

    captured = capture_fixture_volume(cfg, ledger, "fx-b1", dep, "db", created)
    assert captured["immutability"] == "kernel-ro"
    clone_fixture_volume(cfg, ledger, dep2, "fx-b1", "db", captured)
    drop_fixture_volumes(cfg, ledger, "fx-b1")

    assert calls[0][:3] == ["btrfs", "subvolume", "create"]
    assert calls[1][:4] == ["btrfs", "subvolume", "snapshot", "-r"]
    assert calls[2][:3] == ["btrfs", "subvolume", "snapshot"]
    # RO fixture delete MUST flip ro=false before subvolume delete.
    assert calls[3][:3] == ["btrfs", "property", "set"]
    assert calls[3][-2:] == ["ro", "false"]
    assert calls[4][:3] == ["btrfs", "subvolume", "delete"]


def test_xfs_reflink_driver_probe_and_operations(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.XFS_SUPER_MAGIC)
    calls: list[list[str]] = []

    def fake_run(argv, **_kw):
        calls.append(list(argv))
        if argv[:2] == ["cp", "--reflink=always"]:
            Path(argv[3]).write_bytes(Path(argv[2]).read_bytes())
        elif argv[:3] == ["cp", "-a", "--reflink=always"]:
            import shutil

            shutil.copytree(argv[3], argv[4])
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(shell, "run", fake_run)
    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    dep = _seed_deployment(ledger, "x1", "uid-x1")
    dep2 = _seed_deployment(ledger, "x2", "uid-x2")

    created = create_deployment_volume(cfg, ledger, dep, "idx")
    assert created["driver"] == "xfs-reflink"
    (Path(created["data_path"]) / "a.txt").write_text("xfs")

    captured = capture_fixture_volume(cfg, ledger, "fx-x1", dep, "idx", created)
    assert captured["driver"] == "xfs-reflink"
    assert captured["immutability"] == "posix-ro"
    assert ((Path(captured["data_path"]) / "a.txt").stat().st_mode & 0o222) == 0

    cloned = clone_fixture_volume(cfg, ledger, dep2, "fx-x1", "idx", captured)
    assert ((Path(cloned["data_path"]) / "a.txt").stat().st_mode & 0o200) != 0
    assert any(cmd[:3] == ["cp", "-a", "--reflink=always"] for cmd in calls)


def test_zfs_driver_explicit_only_promote_owner_stamp_and_never_calls_sudo(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.ZFS_SUPER_MAGIC)
    # In auto mode, ZFS is NOT selected automatically.
    sel = detect_volume_driver(tmp_path, Storage(driver="auto", fallback="warn"))
    assert sel.driver == "copy"
    assert "explicit driver" in (sel.warning or "")

    zfs_mount = tmp_path / "zfs-parent"
    zfs_mount.mkdir()
    calls: list[list[str]] = []
    monkeypatch.setattr(volumes.shutil, "which", lambda name, **_kw: f"/usr/sbin/{name}")

    # Stateful fake ZFS model tracking datasets, snapshots, clones, promote, and cobox:owner.
    datasets: dict[str, dict[str, object]] = {}
    snapshots: dict[str, set[str]] = {}  # snap -> set of dependent clone dataset names

    def _parse_props(argv: list[str]) -> dict[str, str]:
        props: dict[str, str] = {}
        i = 0
        while i < len(argv):
            if argv[i] == "-o" and i + 1 < len(argv):
                key, value = argv[i + 1].split("=", 1)
                props[key] = value
                i += 2
            else:
                i += 1
        return props

    def fake_run(argv, **_kw):
        assert "sudo" not in argv[0]
        calls.append(list(argv))
        if argv[:2] == ["zfs", "list"]:
            return subprocess.CompletedProcess(argv, 0, f"tank/cobox\t{zfs_mount}\n", "")
        if argv[:2] == ["zfs", "create"]:
            props = _parse_props(argv)
            ds = argv[-1]
            datasets[ds] = {"props": props, "origin": None}
            if props.get("mountpoint") and props["mountpoint"] != "none":
                Path(props["mountpoint"]).mkdir(parents=True, exist_ok=True)
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:2] == ["zfs", "snapshot"]:
            snap = argv[-1]
            parent = snap.split("@", 1)[0]
            assert parent in datasets
            snapshots[snap] = set()
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:2] == ["zfs", "clone"]:
            props = _parse_props(argv)
            snap, child = argv[-2], argv[-1]
            assert snap in snapshots, f"missing snapshot {snap}"
            datasets[child] = {"props": props, "origin": snap}
            snapshots[snap].add(child)
            if props.get("mountpoint") and props["mountpoint"] != "none":
                Path(props["mountpoint"]).mkdir(parents=True, exist_ok=True)
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:2] == ["zfs", "promote"]:
            child = argv[-1]
            origin_snap = datasets[child]["origin"]
            assert isinstance(origin_snap, str)
            old_parent, snap_suffix = origin_snap.split("@", 1)
            new_snap = f"{child}@{snap_suffix}"
            # Move origin snapshot ownership from old_parent to promoted child.
            clones = snapshots.pop(origin_snap)
            clones.discard(child)
            clones.add(old_parent)
            snapshots[new_snap] = clones
            datasets[child]["origin"] = None
            datasets[old_parent]["origin"] = new_snap
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:2] == ["zfs", "set"]:
            key, val = argv[2].split("=", 1)
            ds = argv[3]
            datasets[ds]["props"][key] = val
            return subprocess.CompletedProcess(argv, 0, "", "")
        if argv[:2] == ["zfs", "get"]:
            prop, ds = argv[-2], argv[-1]
            if ds not in datasets:
                return subprocess.CompletedProcess(
                    argv, 1, "", f"cannot open '{ds}': dataset does not exist"
                )
            val = datasets[ds]["props"].get(prop, "-")
            return subprocess.CompletedProcess(argv, 0, f"{val}\n", "")
        if argv[:2] == ["zfs", "destroy"]:
            deferred = "-d" in argv
            target = argv[-1]
            if "@" in target:
                if target not in snapshots:
                    return subprocess.CompletedProcess(
                        argv, 1, "", f"could not find any snapshots to destroy: {target}"
                    )
                if not snapshots[target] or deferred:
                    if not snapshots[target]:
                        snapshots.pop(target, None)
                    else:
                        # Marked deferred: leave until clones are destroyed.
                        datasets.setdefault("_deferred", set()).add(target)
                else:
                    return subprocess.CompletedProcess(
                        argv, 1, "", f"cannot destroy '{target}': snapshot has dependent clones"
                    )
                return subprocess.CompletedProcess(argv, 0, "", "")
            # Dataset destroy: refuse if any snapshot on this dataset still has clones!
            for snap, clones in list(snapshots.items()):
                if snap.startswith(f"{target}@"):
                    if clones:
                        return subprocess.CompletedProcess(
                            argv,
                            1,
                            "",
                            f"cannot destroy '{target}': filesystem has dependent clones",
                        )
                    return subprocess.CompletedProcess(
                        argv, 1, "", f"cannot destroy '{target}': filesystem has snapshots"
                    )
            entry = datasets.pop(target, None)
            if entry is None:
                return subprocess.CompletedProcess(
                    argv, 1, "", f"cannot open '{target}': dataset does not exist"
                )
            origin = entry.get("origin")
            if isinstance(origin, str) and origin in snapshots:
                snapshots[origin].discard(target)
                if not snapshots[origin] and origin in datasets.get("_deferred", set()):
                    snapshots.pop(origin, None)
            return subprocess.CompletedProcess(argv, 0, "", "")
        return subprocess.CompletedProcess(argv, 0, "", "")

    monkeypatch.setattr(shell, "run", fake_run)
    cfg, _ = _make_config(
        tmp_path,
        '[storage]\ndriver = "zfs"\nzfs_dataset = "tank/cobox"\n',
    )
    ledger = _make_ledger(cfg)
    dep = _seed_deployment(ledger, "z1", "uid-z1")
    dep2 = _seed_deployment(ledger, "z2", "uid-z2")

    created = create_deployment_volume(cfg, ledger, dep, "store")
    assert created["driver"] == "zfs"
    assert created["zfs_dataset"] == "tank/cobox/deployments/uid-z1/store"
    assert datasets[created["zfs_dataset"]]["props"]["cobox:owner"] == "v001:uid-z1"

    captured = capture_fixture_volume(cfg, ledger, "fx-z1", dep, "store", created)
    assert captured["zfs_snapshot"] == "tank/cobox/fixtures/fx-z1/store@fixture-fx-z1"
    assert captured["immutability"] == "kernel-ro"
    assert datasets["tank/cobox/fixtures/fx-z1/store"]["props"]["cobox:owner"] == "v001:fx-z1"

    # Build deployment cleanup MUST succeed immediately after capture (zfs promote broke dep).
    drop_deployment_volumes(cfg, ledger, dep)
    assert created["zfs_dataset"] not in datasets

    cloned = clone_fixture_volume(cfg, ledger, dep2, "fx-z1", "store", captured)
    assert datasets[cloned["zfs_dataset"]]["props"]["cobox:owner"] == "v001:uid-z2"

    # Foreign cobox:owner property MUST block destroy before invoking `zfs destroy`.
    datasets[cloned["zfs_dataset"]]["props"]["cobox:owner"] = "foreign:uid-other"
    destroy_count_before = sum(1 for c in calls if c[:2] == ["zfs", "destroy"])
    with pytest.raises(ownership.NotOwned, match="cobox:owner"):
        drop_deployment_volumes(cfg, ledger, dep2)
    assert sum(1 for c in calls if c[:2] == ["zfs", "destroy"]) == destroy_count_before

    # Restoring expected cobox:owner lets drop proceed cleanly.
    datasets[cloned["zfs_dataset"]]["props"]["cobox:owner"] = "v001:uid-z2"
    drop_fixture_volumes(cfg, ledger, "fx-z1")
    drop_deployment_volumes(cfg, ledger, dep2)

    assert any(cmd[:2] == ["zfs", "promote"] for cmd in calls)
    assert any(cmd[:3] == ["zfs", "destroy", "-d"] for cmd in calls)
    assert all("sudo" not in part for cmd in calls for part in cmd)


# ---------------------------------------------------------------------------
# 5. describe.volumes contract & clean-exit verification
# ---------------------------------------------------------------------------


def test_describe_volumes_validation_and_env_vars() -> None:
    base = {
        "schema": 1,
        "namespace": "app-v1",
        "release": "app-v1",
        "app_host": "127.0.0.1",
        "base_url": "http://127.0.0.1:9000",
        "ingress_url": "http://127.0.0.1:9000",
        "ports": {"http": 9000},
        "databases": {},
    }
    assert parse_result(Describe, base).declared_volumes == {}
    assert parse_result(Describe, base).volumes is None
    parsed = parse_result(
        Describe,
        {**base, "volumes": {"pg-data": {"mount": "/var/lib/pg"}, "cache": "/tmp/cache"}},
    )
    assert parsed.volumes == {"pg-data": {"mount": "/var/lib/pg"}, "cache": {"mount": "/tmp/cache"}}
    assert volume_env_vars({"pg-data": "/v/pg", "cache": {"data_path": "/v/cache"}}) == {
        "COBOX_VOLUME_CACHE": "/v/cache",
        "COBOX_VOLUME_PG_DATA": "/v/pg",
    }

    with pytest.raises(ValueError, match="safe non-empty name"):
        parse_result(Describe, {**base, "volumes": {"../bad": {"mount": "/x"}}})
    with pytest.raises(ValueError, match="collide"):
        parse_result(Describe, {**base, "volumes": {"pg-data": {}, "pg_data": {}}})


@pytest.mark.parametrize(
    ("props", "stop_outcome", "should_pass", "match"),
    [
        # Clean ExecStopPost outcome passes even when systemd --collect unloaded the unit.
        (
            {"LoadState": "not-found", "ActiveState": "inactive", "Result": "success"},
            {"service_result": "success", "exit_code": "exited", "exit_status": "0"},
            True,
            None,
        ),
        # Missing ExecStopPost stop outcome MUST refuse fail-fast even when LoadState=not-found.
        (
            {"LoadState": "not-found", "ActiveState": "inactive", "Result": "success"},
            None,
            False,
            "no recorded ExecStopPost stop outcome",
        ),
        # Timeout / SIGKILL recorded by ExecStopPost MUST refuse even when --collect unloaded unit.
        (
            {"LoadState": "not-found", "ActiveState": "inactive", "Result": "success"},
            {"service_result": "timeout", "exit_code": "killed", "exit_status": "KILL"},
            False,
            "SIGKILL",
        ),
        # OOM kill recorded by ExecStopPost MUST refuse.
        (
            {"LoadState": "not-found", "ActiveState": "inactive", "Result": "success"},
            {"service_result": "oom-kill", "exit_code": "killed", "exit_status": "9"},
            False,
            "OOM",
        ),
        # Non-zero exit (137) recorded by ExecStopPost MUST refuse.
        (
            {"LoadState": "not-found", "ActiveState": "inactive", "Result": "success"},
            {"service_result": "exit-code", "exit_code": "exited", "exit_status": "137"},
            False,
            "137",
        ),
        # Killed by signal (even with Result=success) MUST refuse.
        (
            {"LoadState": "not-found", "ActiveState": "inactive", "Result": "success"},
            {"service_result": "success", "exit_code": "killed", "exit_status": "TERM"},
            False,
            "killed by signal",
        ),
    ],
)
def test_host_stack_verify_clean_stop(
    tmp_path: Path,
    monkeypatch,
    props: dict[str, str],
    stop_outcome: dict[str, str] | None,
    should_pass: bool,
    match: str | None,
) -> None:
    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    _seed_deployment(ledger, "app1", "uid-app1")
    unit = "cobox-v001-supervisor-app1-job1"
    log_path = tmp_path / "state" / "jobs" / "job1.log"
    log_path.parent.mkdir(parents=True, exist_ok=True)
    log_path.write_text("")
    ledger.create_job(
        "job1",
        "other",
        "owner",
        ["true"],
        cwd=None,
        env_keys=[],
        unit_name=unit,
        log_path=str(log_path),
        deployment_instance="app1",
        detach=True,
    )
    if stop_outcome is not None:
        resource_usage.stop_outcome_path(log_path).write_text(json.dumps(stop_outcome))
    dep = SimpleNamespace(unit_name=unit)
    monkeypatch.setattr("cobox.core.units.unit_exit_state", lambda _unit: props)
    if should_pass:
        runtimes.HOST.verify_clean_stop(cfg, dep, "ns-app1")
    else:
        with pytest.raises(runtimes.StackError, match=match):
            runtimes.HOST.verify_clean_stop(cfg, dep, "ns-app1")


def test_exec_stop_post_capture_stop_outcome_writes_atomically(tmp_path: Path, monkeypatch) -> None:
    usage_path = tmp_path / "job.usage"
    monkeypatch.setenv("SERVICE_RESULT", "timeout")
    monkeypatch.setenv("EXIT_CODE", "killed")
    monkeypatch.setenv("EXIT_STATUS", "KILL")
    # Even without a matching .service cgroup, capture_final writes .stop.json atomically.
    resource_usage.capture_final(usage_path)
    recorded = resource_usage.read_stop_outcome(tmp_path / "job.log")
    assert recorded == {
        "service_result": "timeout",
        "exit_code": "killed",
        "exit_status": "KILL",
    }


def test_kubernetes_runtime_refuses_describe_volumes(tmp_path: Path) -> None:
    # 1. KubernetesStack.verify_clean_stop refuses fail-fast.
    cfg, _ = _make_config(tmp_path)
    with pytest.raises(runtimes.StackError, match="kubernetes runtime"):
        runtimes.KUBERNETES.verify_clean_stop(cfg, SimpleNamespace(unit_name=None), "ns-k8s")

    # 2. app_verify flags describe.volumes on runtime: kubernetes.
    repo = tmp_path / "k8s-vol-app"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
    adapter = repo / "cobox-adapter"
    adapter.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "if sys.argv[1] == 'describe':\n"
        "    print(json.dumps({'schema': 1, 'namespace': 'ns', 'release': 'ns', "
        "'app_host': '127.0.0.1', 'base_url': 'http://127.0.0.1:9000', "
        "'ingress_url': 'http://127.0.0.1:9000', 'ports': {'http': 9000}, "
        "'databases': {}, 'volumes': {'data': {'mount': '/data'}}}))\n"
    )
    adapter.chmod(0o755)
    (repo / "cobox.yaml").write_text(
        "schema: 1\napp: k8svol\nruntime: kubernetes\nadapter: [./cobox-adapter]\n"
    )
    verify = app_verify(str(repo))
    assert verify["ok"] is False
    describe_check = next(c for c in verify["checks"] if c["name"] == "describe")
    assert describe_check["ok"] is False
    assert "kubernetes runtime" in describe_check["detail"]
    assert "runtime: host" in describe_check["next"]
    assert "runtime: container" in describe_check["next"]

    # 3. Provisioner._deploy refuses non-empty describe.volumes on kubernetes runtime.
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@t"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "t"], check=True)
    subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
    subprocess.run(["git", "-C", str(repo), "commit", "-qm", "init"], check=True)
    rev = subprocess.run(
        ["git", "-C", str(repo), "rev-parse", "HEAD"], capture_output=True, text=True, check=True
    ).stdout.strip()
    k8s_cfg, _ = _make_config(
        tmp_path,
        f'[apps.k8svol]\nrepository = "{repo}"\n',
    )
    k8s_cfg = replace(k8s_cfg, kubernetes=True)
    ledger = _make_ledger(k8s_cfg)
    discovery = SimpleNamespace(namespace_names=lambda: set(), discover_deployments=lambda: [])
    provisioner = Provisioner(k8s_cfg, ledger, discovery)
    with pytest.raises(ProvisionRefused, match="kubernetes runtime") as exc_info:
        provisioner._deploy(
            instance="k1",
            revision=rev,
            owner="tester",
            ttl="1h",
            checkout=str(repo),
            source=str(repo),
            create_fork=False,
        )
    assert "runtime: host" in exc_info.value.next_command
    assert "runtime: container" in exc_info.value.next_command


def test_container_stack_volumes_and_verify_clean_stop(tmp_path: Path, monkeypatch) -> None:
    cfg, _ = _make_config(tmp_path)
    _make_ledger(cfg)
    dep = SimpleNamespace(
        instance="ctr1",
        uid="uid-ctr1",
        namespace="ctr-ns-1",
        runtime="container",
        taken_from_daemon=None,
    )

    # 1. app_verify accepts describe.volumes on runtime: container.
    repo = tmp_path / "ctr-vol-app"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
    adapter = repo / "cobox-adapter"
    adapter.write_text(
        "#!/usr/bin/env python3\n"
        "import json, sys\n"
        "if sys.argv[1] == 'describe':\n"
        "    print(json.dumps({'schema': 1, 'namespace': 'ctr-ns-1', 'release': 'ctr-ns-1', "
        "'app_host': '127.0.0.1', 'base_url': 'http://127.0.0.1:9005', "
        "'ingress_url': 'http://127.0.0.1:9005', 'ports': {'http': 9005}, "
        "'databases': {}, 'runtime': 'container', 'volumes': {'data': {'mount': '/data'}}}))\n"
    )
    adapter.chmod(0o755)
    (repo / "cobox.yaml").write_text(
        "schema: 1\napp: ctrvol\nruntime: container\nadapter: [./cobox-adapter]\n"
    )
    verify = app_verify(str(repo))
    describe_check = next(c for c in verify["checks"] if c["name"] == "describe")
    assert describe_check["ok"] is True

    # 2. ContainerStack.verify_clean_stop via the unified (config, deployment, namespace) call:
    monkeypatch.setattr(ownership, "check_docker_container", lambda *_a, **_kw: None)

    def _set_container(state: dict, cid: str = "cid-1") -> None:
        monkeypatch.setattr(runtimes, "_stack_containers", lambda *_a, **_kw: [cid])
        info = {"Id": cid, "Name": "/ctr-app", "State": state}
        stamp = ownership.Stamp(
            value={"daemon": "v001", "deployment": "uid-ctr1", "managed-by": "cobox"}
        )
        monkeypatch.setattr(ownership, "inspect_docker_container", lambda _cid: (info, stamp))

    # Clean exit 0 passes.
    _set_container({"Running": False, "OOMKilled": False, "ExitCode": 0})
    runtimes.CONTAINER.verify_clean_stop(cfg, dep, "ctr-ns-1")

    # SIGKILL (exit 137) is refused fail-fast.
    _set_container({"Running": False, "OOMKilled": False, "ExitCode": 137})
    with pytest.raises(runtimes.StackError, match="SIGKILL"):
        runtimes.CONTAINER.verify_clean_stop(cfg, dep, "ctr-ns-1")

    # OOMKilled is refused fail-fast.
    _set_container({"Running": False, "OOMKilled": True, "ExitCode": 137})
    with pytest.raises(runtimes.StackError, match="OOM-killed"):
        runtimes.CONTAINER.verify_clean_stop(cfg, dep, "ctr-ns-1")

    # No stamped containers discovered -> fail-closed refusal.
    monkeypatch.setattr(runtimes, "_stack_containers", lambda *_a, **_kw: [])
    with pytest.raises(runtimes.StackError, match="no stamped containers found"):
        runtimes.CONTAINER.verify_clean_stop(cfg, dep, "ctr-ns-1")


def test_retarget_refuses_volume_set_or_mount_changes(tmp_path: Path, monkeypatch) -> None:
    repo = tmp_path / "retarget-vol-app"
    repo.mkdir()
    subprocess.run(["git", "-C", str(repo), "init", "-q"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.email", "t@t"], check=True)
    subprocess.run(["git", "-C", str(repo), "config", "user.name", "t"], check=True)

    def _write_adapter(volumes_obj: dict) -> str:
        adapter = repo / "cobox-adapter"
        adapter.write_text(
            "#!/usr/bin/env python3\n"
            "import json, sys\n"
            "if sys.argv[1] == 'describe':\n"
            f"    vols = {volumes_obj!r}\n"
            "    print(json.dumps({'schema': 1, 'namespace': 'ns-r1', 'release': 'ns-r1', "
            "'app_host': '127.0.0.1', 'base_url': 'http://127.0.0.1:9001', "
            "'ingress_url': 'http://127.0.0.1:9001', 'ports': {'http': 9001}, "
            "'databases': {}, 'volumes': vols}))\n"
            "elif sys.argv[1:3] == ['retarget', 'check']:\n"
            "    print(json.dumps({'schema': 1, 'allowed': True, 'reason': 'ok', 'evidence': {}, "
            "'expected_configuration_fingerprint': 'fp-1'}))\n"
        )
        adapter.chmod(0o755)
        (repo / "cobox.yaml").write_text(
            "schema: 1\napp: rvol\nruntime: host\nadapter: [./cobox-adapter]\n"
        )
        subprocess.run(["git", "-C", str(repo), "add", "."], check=True)
        subprocess.run(
            ["git", "-C", str(repo), "commit", "-qm", f"vols-{len(volumes_obj)}"], check=True
        )
        return subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()

    rev1 = _write_adapter({"data": {"mount": "/data"}})
    rev2_added = _write_adapter({"data": {"mount": "/data"}, "extra": {"mount": "/extra"}})
    rev3_mount_changed = _write_adapter({"data": {"mount": "/other"}})
    subprocess.run(["git", "-C", str(repo), "checkout", "-q", "--detach", rev1], check=True)

    cfg, _ = _make_config(tmp_path, f'[apps.rvol]\nrepository = "{repo}"\n')
    ledger = _make_ledger(cfg)
    _seed_deployment(ledger, "r1", "uid-r1")
    unit = "cobox-retarget-r1"
    with ledger.database.transaction() as conn:
        conn.execute(
            "UPDATE deployment SET app='rvol', runtime='host', namespace='ns-r1', "
            "state='ready', checkout_path=?, "
            "ports='{\"http\": 9001}', databases='{}', revision=?, checkout_revision=?, "
            "configuration_fingerprint='fp-1', app_contract=1 WHERE instance='r1'",
            (str(repo), rev1, rev1),
        )
    ownership.write_fork(cfg, ledger.get_deployment("r1"), ledger=ledger)
    ledger.record_deployment_volume(
        deployment_instance="r1",
        deployment_uid="uid-r1",
        volume_name="data",
        mount_path="/data",
        cow_root=str(cfg.cow_root),
        driver="copy",
        path=str(cfg.cow_root / "deployments" / "uid-r1" / "data"),
        data_path=str(cfg.cow_root / "deployments" / "uid-r1" / "data" / "data"),
        size_bytes=0,
        file_count=0,
        source_fixture_id=None,
        backend="copy",
        warning=None,
        zfs_dataset=None,
    )
    monkeypatch.setattr("cobox.core.supervisor.observe", lambda _l, _d: ("attached", "ok"))
    monkeypatch.setattr(ownership, "preflight", lambda *_a, **_kw: None)
    discovery = SimpleNamespace(namespace_names=lambda: set(), discover_deployments=lambda: [])
    provisioner = Provisioner(cfg, ledger, discovery)

    for target_rev in (rev2_added, rev3_mount_changed):
        lease = ledger.create_lease("r1", "tester", "1h")
        with ledger.database.transaction() as conn:
            conn.execute(
                "UPDATE deployment SET state='stopping', notes='retarget requested', "
                "deploy_unit_name=? WHERE instance='r1'",
                (unit,),
            )
        payload = {
            "instance": "r1",
            "revision": target_rev,
            "previous_revision": rev1,
            "previous_state": "ready",
            "previous_notes": None,
            "previous_unit": None,
            "lease_id": lease.id,
            "source": str(repo),
            "checkout": str(repo),
            "unit": unit,
            "mode": "fastbuild",
            "fixture_id": None,
            "owner": "tester",
            "attempt_id": None,
        }
        rc = retarget._retarget_claimed(provisioner, payload)
        assert rc == 3
        events = [e.message for e in ledger.list_events() if e.subject == "r1"]
        assert any("changed declared volumes or mount" in msg for msg in events)
        assert any("cobox deploy --rev" in msg for msg in events)
        # Checkout must be restored to rev1 after refusal.
        head = subprocess.run(
            ["git", "-C", str(repo), "rev-parse", "HEAD"],
            capture_output=True,
            text=True,
            check=True,
        ).stdout.strip()
        assert head == rev1


# ---------------------------------------------------------------------------
# 6. GC scanning of cow_root, intent recovery, and drift warning summary
# ---------------------------------------------------------------------------


def test_gc_reclaims_expired_stamped_volumes_and_reports_unstamped_foreign(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    cfg, _ = _make_config(tmp_path, '[retention]\nreclaim_grace = "1s"\n')
    ledger = _make_ledger(cfg)

    # 1. Gone deployment with teardown receipt past reclaim_grace -> reclaimed by GC!
    gone_dep = _seed_deployment(ledger, "gone1", "uid-gone1")
    vol_gone = create_deployment_volume(cfg, ledger, gone_dep, "data")
    old_ts = timestamp(utc_now() - timedelta(hours=2))
    with ledger.database.transaction() as conn:
        conn.execute(
            "UPDATE deployment SET state='gone', created_at=? WHERE instance='gone1'", (old_ts,)
        )
        conn.execute(
            "INSERT INTO event(ts,kind,subject,message) VALUES (?,?,?,?)",
            (old_ts, "deployment.gone", "gone1", "destroyed"),
        )
        conn.execute(
            "INSERT INTO event(ts,kind,subject,message) VALUES (?,?,?,?)",
            (old_ts, "deployment.destroyed", "gone1", json.dumps({"uid": "uid-gone1"})),
        )

    # 2. Interrupted dead volume_intent stamped by us -> reclaimed by GC!
    dead_wrapper = volumes.deployment_volume_wrapper(cfg.cow_root, "uid-crash", "data")
    dead_stub = SimpleNamespace(uid="uid-crash", instance="crash1")
    ownership.stamp_volume(
        cfg,
        dead_wrapper,
        kind="deployment",
        volume="data",
        cow_root=cfg.cow_root,
        driver="copy",
        deployment=dead_stub,
        ledger=ledger,
    )
    (dead_wrapper / "data").mkdir()
    with ledger.database.transaction() as conn:
        conn.execute(
            "INSERT INTO volume_intent VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "intent-dead-1",
                "deployment",
                "uid-crash",
                "crash1",
                "data",
                str(cfg.cow_root.resolve()),
                "copy",
                str(dead_wrapper),
                None,
                99999999,
                "1",
                "old-boot-id",
                old_ts,
            ),
        )

    # 3. Unstamped directory under cow_root -> MUST NOT be touched, reported in unclaimed!
    unstamped = cfg.cow_root / "deployments" / "mystery" / "vol"
    (unstamped / "data").mkdir(parents=True)

    # 4. Foreign-stamped directory under cow_root -> MUST NOT be touched, reported in unclaimed!
    foreign = cfg.cow_root / "deployments" / "uid-other" / "vol"
    (foreign / "data").mkdir(parents=True)
    (foreign / "cobox-owner.json").write_text(
        json.dumps(
            {
                "daemon": "o999",
                "deployment": "uid-other",
                "kind": "deployment",
                "volume": "vol",
                "cow_root": str(cfg.cow_root.resolve()),
                "driver": "copy",
            }
        )
        + "\n"
    )

    discovery = SimpleNamespace(namespace_names=lambda: set(), discover_deployments=lambda: [])
    provisioner = Provisioner(cfg, ledger, discovery)
    gc = GarbageCollector(cfg, ledger, discovery, provisioner)
    report = gc.collect(dry_run=False)

    assert not Path(vol_gone["path"]).exists()
    assert not dead_wrapper.exists()
    assert ledger.get_volume_intent("intent-dead-1") is None
    assert unstamped.exists()
    assert foreign.exists()

    unclaimed_paths = {item["name"]: item for item in report["unclaimed"]}
    assert str(unstamped) in unclaimed_paths
    assert "no cobox stamp" in unclaimed_paths[str(unstamped)]["reason"]
    assert str(foreign) in unclaimed_paths
    assert unclaimed_paths[str(foreign)]["owner"] == "o999"


def test_fixture_drift_surfaces_copy_backend_warning_in_summary(tmp_path: Path) -> None:
    fixture_dict = {
        "id": "fx-copy-1",
        "corpus": "smoke",
        "identity": "build:abc123",
        "source_rev": None,
        "provenance": "capture",
        "created_at": timestamp(),
        "ready_at": timestamp(),
        "volumes": {
            "data": {
                "backend": "copy",
                "driver": "copy",
                "warning": "non-CoW copy backend",
            }
        },
    }
    report = drift.fixture_drift(fixture_dict, "HEAD", tmp_path)
    assert "non-CoW copy backend" in report["summary"]
    assert "cobox init --cow-image" in report["summary"]
    assert report["volume_backends"] == {"data": "copy"}
    assert report["storage_warnings"]


# ---------------------------------------------------------------------------
# 7. cobox init --cow-image & cobox doctor CoW checks
# ---------------------------------------------------------------------------


def test_init_cow_image_offline_plan_and_cli(tmp_path: Path, capsys) -> None:
    img = tmp_path / "btrfs.img"
    mnt = tmp_path / "cow-volumes"
    cfg_path = tmp_path / "config.toml"
    rc = cli.main(
        [
            "init",
            "--cow-image",
            "--image-path",
            str(img),
            "--mount-path",
            str(mnt),
            "--size-gib",
            "30",
            "--config",
            str(cfg_path),
            "--json",
        ]
    )
    assert rc == 0
    # Purely read-only / offline: neither image, mount dir, nor config file was created.
    assert not img.exists()
    assert not mnt.exists()
    assert not cfg_path.exists()

    plan = json.loads(capsys.readouterr().out)
    assert plan["ok"] is True
    assert plan["size_gib"] == 30
    assert "Before=docker.service" in plan["mount_unit"]
    assert "Options=loop,user_subvol_rm_allowed,discard=async,noatime" in plan["mount_unit"]
    assert "cobox-cow-fstrim.timer" in plan["script"]
    assert "chown " in plan["script"]
    assert "truncate -s 30G" in plan["script"]
    assert "mountpoint -q" in plan["script"]
    assert "existing volumes would be hidden" in plan["script"]
    assert f"cow_root = {json.dumps(str(mnt))}" in plan["config_snippet"]


def test_doctor_storage_checks_overlayfs_btrfs_xfs_and_ext4(tmp_path: Path, monkeypatch) -> None:
    cfg, cfg_path = _make_config(tmp_path)

    # OverlayFS -> fail
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.OVERLAYFS_SUPER_MAGIC)
    chk = doctor._check_storage(cfg, "/usr/bin", cfg_path)
    assert chk["status"] == "fail"
    assert "OverlayFS" in chk["summary"]
    assert "cobox init --cow-image" in chk["next"]

    # Btrfs without user_subvol_rm_allowed -> fail with remount hint
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.BTRFS_SUPER_MAGIC)
    monkeypatch.setattr(
        ownership, "btrfs_mount_has_user_subvol_rm_allowed", lambda _p, **_kw: (False, "/mnt/cow")
    )
    chk = doctor._check_storage(cfg, "/usr/bin", cfg_path)
    assert chk["status"] == "fail"
    assert "user_subvol_rm_allowed" in chk["summary"]
    assert "remount,user_subvol_rm_allowed /mnt/cow" in chk["next"]

    # Btrfs with user_subvol_rm_allowed and btrfs CLI -> ok
    monkeypatch.setattr(
        ownership, "btrfs_mount_has_user_subvol_rm_allowed", lambda _p, **_kw: (True, "/mnt/cow")
    )
    monkeypatch.setattr(doctor.shutil, "which", lambda name, **_kw: f"/usr/bin/{name}")
    chk = doctor._check_storage(cfg, "/usr/bin", cfg_path)
    assert chk["status"] == "ok"
    assert chk["details"]["effective_driver"] == "btrfs"

    # XFS with reflink=1 -> ok (reflink=True)
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.XFS_SUPER_MAGIC)
    monkeypatch.setattr(doctor, "_probe_xfs_reflink", lambda _root, _path: (True, None))
    chk = doctor._check_storage(cfg, "/usr/bin", cfg_path)
    assert chk["status"] == "ok"
    assert chk["details"]["effective_driver"] == "xfs-reflink"
    assert chk["details"]["reflink"] is True

    # XFS without reflink (reflink=0) -> warn under auto/warn, fail under xfs-reflink or refuse
    monkeypatch.setattr(
        doctor, "_probe_xfs_reflink", lambda _root, _path: (False, "Operation not supported")
    )
    chk = doctor._check_storage(cfg, "/usr/bin", cfg_path)
    assert chk["status"] == "warn"
    assert chk["details"]["effective_driver"] == "copy"
    assert chk["details"]["reflink"] is False
    assert chk["next"] == "cobox init --cow-image"

    strict_dir = tmp_path / "strict-xfs"
    strict_dir.mkdir()
    cfg_xfs_strict, cfg_xfs_path = _make_config(strict_dir, '[storage]\ndriver = "xfs-reflink"\n')
    chk_strict = doctor._check_storage(cfg_xfs_strict, "/usr/bin", cfg_xfs_path)
    assert chk_strict["status"] == "fail"
    assert chk_strict["details"]["reflink"] is False
    assert "mkfs.xfs -m reflink=1" in chk_strict["next"]

    # Non-CoW ext4 -> warn with cobox init --cow-image
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    chk = doctor._check_storage(cfg, "/usr/bin", cfg_path)
    assert chk["status"] == "warn"
    assert "ext4" in chk["summary"]
    assert chk["next"] == "cobox init --cow-image"


def test_fixture_selection_blocks_foreign_or_corrupted_volume_stamp(
    tmp_path: Path, monkeypatch
) -> None:
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    dep = _seed_deployment(ledger, "src1", "uid-src1")
    created = create_deployment_volume(cfg, ledger, dep, "data")
    (Path(created["data_path"]) / "item.txt").write_text("ok")
    captured = capture_fixture_volume(cfg, ledger, "fx-sel-1", dep, "data", created)

    artifacts = tmp_path / "artifacts"
    artifacts.mkdir()
    (artifacts / "state.json").write_text("{}")
    (artifacts / "receipt.json").write_text(json.dumps({"state_file": "state.json"}))

    fixture = SimpleNamespace(
        id="fx-sel-1",
        state="ready",
        owner="v001",
        template_databases={},
        volumes={"data": captured},
        artifacts_dir=str(artifacts),
    )
    assert reuse.fixture_blockers(fixture, config=cfg) == []

    # Foreign daemon in cobox-owner.json MUST block fixture selection.
    stamp_path = Path(captured["path"]) / ownership.VOLUME_MARKER_NAME
    stamp_data = json.loads(stamp_path.read_text())
    stamp_data["daemon"] = "other-daemon"
    stamp_path.write_text(json.dumps(stamp_data))
    blockers = reuse.fixture_blockers(fixture, config=cfg)
    assert any(b["code"] == "missing_volumes" for b in blockers)

    # Mismatched volume name in cobox-owner.json MUST also block fixture selection.
    stamp_data["daemon"] = "v001"
    stamp_data["volume"] = "wrong-name"
    stamp_path.write_text(json.dumps(stamp_data))
    blockers = reuse.fixture_blockers(fixture, config=cfg)
    assert any(b["code"] == "missing_volumes" for b in blockers)


def test_gc_volume_intent_reclaim_respects_keep_data(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    cfg, _ = _make_config(tmp_path, '[retention]\nreclaim_grace = "1s"\n')
    ledger = _make_ledger(cfg)
    kept_dep = _seed_deployment(ledger, "kept1", "uid-kept1")
    old_ts = timestamp(utc_now() - timedelta(hours=2))
    with ledger.database.transaction() as conn:
        conn.execute(
            "UPDATE deployment SET state='gone', keep_data=1, created_at=? WHERE instance='kept1'",
            (old_ts,),
        )
    kept_wrapper = volumes.deployment_volume_wrapper(cfg.cow_root, "uid-kept1", "data")
    ownership.stamp_volume(
        cfg,
        kept_wrapper,
        kind="deployment",
        volume="data",
        cow_root=cfg.cow_root,
        driver="copy",
        deployment=kept_dep,
        ledger=ledger,
    )
    (kept_wrapper / "data").mkdir()
    (kept_wrapper / "data" / "precious.txt").write_text("keep me")
    with ledger.database.transaction() as conn:
        conn.execute(
            "INSERT INTO volume_intent VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                "intent-kept-1",
                "deployment",
                "uid-kept1",
                "kept1",
                "data",
                str(cfg.cow_root.resolve()),
                "copy",
                str(kept_wrapper),
                None,
                99999998,
                "1",
                "old-boot-id",
                old_ts,
            ),
        )
    discovery = SimpleNamespace(namespace_names=lambda: set(), discover_deployments=lambda: [])
    provisioner = Provisioner(cfg, ledger, discovery)
    gc = GarbageCollector(cfg, ledger, discovery, provisioner)
    gc.collect(dry_run=False)
    # Volume for a keep_data deployment MUST NOT be reclaimed by GC.
    assert (kept_wrapper / "data" / "precious.txt").read_text() == "keep me"


def test_cli_deploy_poll_preserves_copy_cap_refusal_instead_of_404(monkeypatch) -> None:
    import httpx

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/api/deployments/c1":
            return httpx.Response(404, json={"detail": "deployment 'c1' does not exist"})
        if req.url.path == "/api/attempts/att-1":
            return httpx.Response(
                200,
                json={
                    "id": "att-1",
                    "outcome": "failed",
                    "reason": (
                        "deployment volume c1/data is 2048 bytes, which exceeds "
                        "storage.copy_cap_bytes (1024 bytes) under fallback='warn'"
                    ),
                    "reason_code": "volume_copy_cap",
                    "next_command": "cobox init --cow-image",
                    "time_receipt": "0.4s",
                },
            )
        raise AssertionError(f"unexpected request {req.url}")

    transport = httpx.MockTransport(handler)
    with httpx.Client(base_url="http://cobox.test", transport=transport) as client:
        token = cli._ATTEMPT_OUTPUT.set({"attempt_id": "att-1", "client": client})
        try:
            with pytest.raises(RuntimeError) as exc_info:
                cli._poll_deployment(client, "c1")
        finally:
            cli._ATTEMPT_OUTPUT.reset(token)
    message = str(exc_info.value)
    assert "copy_cap_bytes" in message
    assert "2048 bytes" in message
    assert "cobox init --cow-image" in message
    assert "does not exist" not in message


def test_drop_volume_tolerates_eperm_on_file_chmod_and_does_not_chmod_regular_files(
    tmp_path: Path, monkeypatch
) -> None:
    """Real-Docker fix: container root-owned files inside an owned dir unlink without file chmod."""
    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    _seed_deployment(ledger, "v1", "uid-v1")
    deployment = ledger.get_deployment("v1")
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    monkeypatch.setattr(volumes, "probe_xfs_reflink", lambda _p, **_kw: (False, "not xfs"))

    created = volumes.create_deployment_volume(cfg, ledger, deployment, "data", mount_path="/data")
    wrapper = Path(created["path"])
    data_dir = Path(created["data_path"])
    marker = data_dir / "marker"
    marker.write_text("written-by-root-in-container", encoding="utf-8")
    nested_dir = data_dir / "subdir"
    nested_dir.mkdir()
    nested_file = nested_dir / "child"
    nested_file.write_text("root-file", encoding="utf-8")

    # Simulate EPERM if anything attempts os.chmod on any regular file (foreign UID on POSIX).
    import errno
    import os

    real_chmod = os.chmod
    chmod_targets: list[Path] = []

    def guarded_chmod(target, mode, *args, **kwargs):
        p = Path(target)
        chmod_targets.append(p)
        if p.is_file():
            raise PermissionError(errno.EPERM, "Operation not permitted", str(p))
        return real_chmod(target, mode, *args, **kwargs)

    monkeypatch.setattr(os, "chmod", guarded_chmod)
    volumes.drop_volume(
        cfg,
        wrapper,
        driver="copy",
        cow_root=cfg.cow_root,
        deployment=deployment,
        volume="data",
    )
    assert not wrapper.exists()
    assert marker not in chmod_targets
    assert nested_file not in chmod_targets

    # If shutil.rmtree itself fails with PermissionError (e.g. nested foreign-UID directory)
    # and Docker is unavailable, drop_volume raises VolumeError with an actionable next: hint.
    created2 = volumes.create_deployment_volume(cfg, ledger, deployment, "data2", mount_path="/d2")
    wrapper2 = Path(created2["path"])
    monkeypatch.setattr(volumes.shutil, "which", lambda _cmd: None)
    monkeypatch.setattr(
        volumes.shutil,
        "rmtree",
        lambda _p: (_ for _ in ()).throw(PermissionError(errno.EPERM, "Operation not permitted")),
    )
    with pytest.raises(volumes.VolumeError, match="could not remove volume data.*next:"):
        volumes.drop_volume(
            cfg,
            wrapper2,
            driver="copy",
            cow_root=cfg.cow_root,
            deployment=deployment,
            volume="data2",
        )


def test_storage_cleanup_image_config_validation(tmp_path: Path) -> None:
    cfg_ok = tmp_path / "ok.toml"
    cfg_ok.write_text(
        f'daemon_id = "s123"\nstate_dir = "{tmp_path / "state"}"\nkubernetes = false\n'
        '[storage]\ncleanup_image = "busybox:1.36"\n',
        encoding="utf-8",
    )
    loaded = load_config(cfg_ok, create=False)
    assert loaded.storage.cleanup_image == "busybox:1.36"

    for bad in ('"-flag"', '"busybox latest"', '""', '"busybox\\n1"'):
        bad_path = tmp_path / f"bad-{abs(hash(bad))}.toml"
        bad_path.write_text(
            f'daemon_id = "s123"\nstate_dir = "{tmp_path / "state"}"\nkubernetes = false\n'
            f"[storage]\ncleanup_image = {bad}\n",
            encoding="utf-8",
        )
        with pytest.raises(ValueError, match="storage\\.cleanup_image"):
            load_config(bad_path, create=False)


def test_drop_volume_permission_error_falls_back_to_hardened_docker_helper(
    tmp_path: Path, monkeypatch
) -> None:
    """Issue #203: PermissionError on verified volume invokes hardened helper (never sudo)."""
    import errno
    import subprocess

    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    _seed_deployment(ledger, "v1", "uid-v1")
    deployment = ledger.get_deployment("v1")
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    monkeypatch.setattr(volumes, "probe_xfs_reflink", lambda _p, **_kw: (False, "not xfs"))

    created = volumes.create_deployment_volume(cfg, ledger, deployment, "data", mount_path="/data")
    wrapper = Path(created["path"])
    data_dir = Path(created["data_path"])
    nested_dir = data_dir / "root-owned" / "deep"
    nested_dir.mkdir(parents=True)
    (nested_dir / "payload").write_text("foreign-uid-file", encoding="utf-8")
    (data_dir / ".hidden").write_text("dotfile", encoding="utf-8")

    real_rmtree = volumes.shutil.rmtree
    rmtree_calls = 0

    def fail_once_rmtree(target, *args, **kwargs):
        nonlocal rmtree_calls
        rmtree_calls += 1
        if rmtree_calls == 1:
            raise PermissionError(errno.EACCES, "Permission denied", str(nested_dir / "payload"))
        return real_rmtree(target, *args, **kwargs)

    docker_calls: list[list[str]] = []

    def fake_shell_run(argv, *, timeout=None, **_kwargs):
        docker_calls.append(list(argv))
        assert argv[0] != "sudo"
        if argv[:3] == ["docker", "image", "ls"]:
            return subprocess.CompletedProcess(
                argv, 0, stdout="postgres:16\nbusybox:1.36\n<none>:<none>\n", stderr=""
            )
        if argv[:2] == ["docker", "run"]:
            # Simulate emptying /target while leaving `data/` directory itself in place.
            mount_arg = argv[argv.index("-v") + 1]
            host_path, container_path, mode = mount_arg.split(":")
            assert Path(host_path) == data_dir.resolve()
            assert container_path == "/target"
            assert mode == "rw"
            for child in list(Path(host_path).iterdir()):
                if child.is_dir():
                    real_rmtree(child)
                else:
                    child.unlink()
            return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")
        raise AssertionError(f"unexpected shell.run: {argv}")

    monkeypatch.setattr(volumes.shutil, "rmtree", fail_once_rmtree)
    monkeypatch.setattr(
        volumes.shutil, "which", lambda cmd: "/usr/bin/docker" if cmd == "docker" else None
    )
    monkeypatch.setattr(volumes.shell, "run", fake_shell_run)

    volumes.drop_volume(
        cfg,
        wrapper,
        driver="copy",
        cow_root=cfg.cow_root,
        deployment=deployment,
        volume="data",
        ledger=ledger,
    )

    assert not wrapper.exists()
    assert not data_dir.exists()
    assert rmtree_calls == 1  # rmdir() removed the emptied data_dir cleanly
    run_calls = [c for c in docker_calls if c[:2] == ["docker", "run"]]
    assert len(run_calls) == 1
    cmd = run_calls[0]
    assert "--rm" in cmd
    assert "--pull=never" in cmd
    assert cmd[cmd.index("--network") + 1] == "none"
    assert cmd[cmd.index("--user") + 1] == "0:0"
    assert cmd[cmd.index("--cap-drop") + 1] == "ALL"
    cap_adds = [cmd[i + 1] for i, tok in enumerate(cmd) if tok == "--cap-add"]
    assert cap_adds == ["DAC_OVERRIDE", "FOWNER"]
    assert cmd[cmd.index("--security-opt") + 1] == "no-new-privileges"
    assert cmd[cmd.index("--entrypoint") + 1] == "sh"
    assert cmd[cmd.index("-v") + 1] == f"{data_dir.resolve()}:/target:rw"
    assert str(wrapper.resolve()) + ":/target" not in " ".join(cmd)
    assert "cobox-owner.json" not in " ".join(cmd)
    # Preferred tiny local image busybox:1.36 chosen over postgres:16.
    assert cmd[-3:] == ["busybox:1.36", "-c", volumes.DOCKER_CLEANUP_SCRIPT]


def test_drop_volume_docker_fallback_refuses_tampered_or_symlinked_volume(
    tmp_path: Path, monkeypatch
) -> None:
    """ADR 0008: Docker helper never runs if stamp is missing, foreign, tampered, or symlinked."""
    import errno
    import json

    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    _seed_deployment(ledger, "v1", "uid-v1")
    deployment = ledger.get_deployment("v1")
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    monkeypatch.setattr(volumes, "probe_xfs_reflink", lambda _p, **_kw: (False, "not xfs"))

    docker_called = False

    def fail_if_docker(argv, **_kwargs):
        nonlocal docker_called
        docker_called = True
        raise AssertionError(f"Docker must never be called on unverified volume: {argv}")

    monkeypatch.setattr(
        volumes.shutil, "which", lambda cmd: "/usr/bin/docker" if cmd == "docker" else None
    )
    monkeypatch.setattr(volumes.shell, "run", fail_if_docker)

    # 1. Missing stamp -> refused before touching anything or calling Docker.
    unstamped = cfg.cow_root / "deployments" / "uid-v1" / "unstamped"
    (unstamped / "data").mkdir(parents=True)
    with pytest.raises(ownership.NotOwned):
        volumes.drop_volume(
            cfg,
            unstamped,
            driver="copy",
            cow_root=cfg.cow_root,
            deployment=deployment,
            volume="unstamped",
        )
    assert not docker_called

    # 2. Foreign stamp -> refused before calling Docker.
    foreign = cfg.cow_root / "deployments" / "uid-v1" / "foreign"
    (foreign / "data").mkdir(parents=True)
    (foreign / ownership.VOLUME_MARKER_NAME).write_text(
        json.dumps(
            {
                "daemon": "other",
                "deployment": "uid-v1",
                "kind": "deployment",
                "volume": "foreign",
                "cow_root": str(cfg.cow_root.resolve()),
                "driver": "copy",
            }
        ),
        encoding="utf-8",
    )
    with pytest.raises(ownership.NotOwned):
        volumes.drop_volume(
            cfg,
            foreign,
            driver="copy",
            cow_root=cfg.cow_root,
            deployment=deployment,
            volume="foreign",
        )
    assert not docker_called

    # 3. Symlinked data/ -> refused before calling Docker.
    symlinked = volumes.create_deployment_volume(cfg, ledger, deployment, "sym", mount_path="/sym")
    sym_wrapper = Path(symlinked["path"])
    sym_data = Path(symlinked["data_path"])
    outside = tmp_path / "outside-target"
    outside.mkdir()
    sym_data.rmdir()
    sym_data.symlink_to(outside)
    with pytest.raises(ownership.NotOwned):
        volumes.drop_volume(
            cfg,
            sym_wrapper,
            driver="copy",
            cow_root=cfg.cow_root,
            deployment=deployment,
            volume="sym",
        )
    assert not docker_called
    assert outside.exists()

    # 4. Stamp tampered between initial check_volume and fallback re-check -> refused, no Docker!
    created = volumes.create_deployment_volume(cfg, ledger, deployment, "race", mount_path="/race")
    race_wrapper = Path(created["path"])
    marker_file = race_wrapper / ownership.VOLUME_MARKER_NAME

    def tamper_during_rmtree(_path):
        stamp_data = json.loads(marker_file.read_text(encoding="utf-8"))
        stamp_data["daemon"] = "intruder"
        marker_file.write_text(json.dumps(stamp_data), encoding="utf-8")
        raise PermissionError(errno.EACCES, "Permission denied")

    monkeypatch.setattr(volumes.shutil, "rmtree", tamper_during_rmtree)
    with pytest.raises(ownership.NotOwned, match="owned by daemon intruder"):
        volumes.drop_volume(
            cfg,
            race_wrapper,
            driver="copy",
            cow_root=cfg.cow_root,
            deployment=deployment,
            volume="race",
        )
    assert not docker_called


def test_drop_volume_docker_fallback_configured_cleanup_image(tmp_path: Path, monkeypatch) -> None:
    """Configured [storage].cleanup_image inspects locally without pulling and fails if absent."""
    import errno
    import subprocess

    cfg, _ = _make_config(
        tmp_path, extra_toml='[storage]\ncleanup_image = "myorg/tiny-cleaner:1.0"\n'
    )
    ledger = _make_ledger(cfg)
    _seed_deployment(ledger, "v1", "uid-v1")
    deployment = ledger.get_deployment("v1")
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    monkeypatch.setattr(volumes, "probe_xfs_reflink", lambda _p, **_kw: (False, "not xfs"))

    created = volumes.create_deployment_volume(cfg, ledger, deployment, "data", mount_path="/data")
    wrapper = Path(created["path"])
    data_dir = Path(created["data_path"])
    (data_dir / "nested").mkdir()
    (data_dir / "nested" / "f").write_text("x", encoding="utf-8")

    monkeypatch.setattr(
        volumes.shutil, "which", lambda cmd: "/usr/bin/docker" if cmd == "docker" else None
    )
    monkeypatch.setattr(
        volumes.shutil,
        "rmtree",
        lambda _p: (_ for _ in ()).throw(PermissionError(errno.EACCES, "Permission denied")),
    )

    # Absent locally -> never runs `docker pull`, fails fast with pull + run next hint.
    seen_calls: list[list[str]] = []

    def inspect_missing(argv, **_kwargs):
        seen_calls.append(list(argv))
        assert argv[:3] == ["docker", "image", "inspect"]
        assert argv[3] == "myorg/tiny-cleaner:1.0"
        return subprocess.CompletedProcess(
            argv, 1, stdout="", stderr="Error: No such image: myorg/tiny-cleaner:1.0"
        )

    monkeypatch.setattr(volumes.shell, "run", inspect_missing)
    with pytest.raises(volumes.VolumeError) as exc_info:
        volumes.drop_volume(
            cfg,
            wrapper,
            driver="copy",
            cow_root=cfg.cow_root,
            deployment=deployment,
            volume="data",
        )
    assert "not available locally" in str(exc_info.value)
    assert "docker pull myorg/tiny-cleaner:1.0" in (exc_info.value.next_command or "")
    assert "docker run --rm --pull=never" in (exc_info.value.next_command or "")
    assert all(call[:2] != ["docker", "pull"] for call in seen_calls)

    # Present locally -> uses configured image directly.
    real_rmtree = volumes.shutil.rmtree
    seen_calls.clear()

    def inspect_present_and_clean(argv, **_kwargs):
        seen_calls.append(list(argv))
        if argv[:3] == ["docker", "image", "inspect"]:
            return subprocess.CompletedProcess(argv, 0, stdout="[{}]", stderr="")
        if argv[:2] == ["docker", "run"]:
            assert "myorg/tiny-cleaner:1.0" in argv
            for child in list(data_dir.iterdir()):
                if child.is_dir():
                    for sub in list(child.iterdir()):
                        sub.unlink()
                    child.rmdir()
                else:
                    child.unlink()
            return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")
        raise AssertionError(f"unexpected call: {argv}")

    monkeypatch.setattr(volumes.shell, "run", inspect_present_and_clean)
    volumes.drop_volume(
        cfg,
        wrapper,
        driver="copy",
        cow_root=cfg.cow_root,
        deployment=deployment,
        volume="data",
    )
    assert not wrapper.exists()
    assert [c[:2] for c in seen_calls] == [["docker", "image"], ["docker", "run"]]
    assert real_rmtree is not None


def test_drop_volume_docker_fallback_ranks_and_retries_trusted_local_images(
    tmp_path: Path, monkeypatch
) -> None:
    """Ranks allowlisted official base images (busybox > alpine > debian > ubuntu) and retries."""
    import errno
    import subprocess

    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    _seed_deployment(ledger, "v1", "uid-v1")
    deployment = ledger.get_deployment("v1")
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    monkeypatch.setattr(volumes, "probe_xfs_reflink", lambda _p, **_kw: (False, "not xfs"))

    created = volumes.create_deployment_volume(cfg, ledger, deployment, "data", mount_path="/data")
    wrapper = Path(created["path"])
    data_dir = Path(created["data_path"])
    (data_dir / "file.txt").write_text("x", encoding="utf-8")

    monkeypatch.setattr(
        volumes.shutil, "which", lambda cmd: "/usr/bin/docker" if cmd == "docker" else None
    )
    monkeypatch.setattr(
        volumes.shutil,
        "rmtree",
        lambda _p: (_ for _ in ()).throw(PermissionError(errno.EACCES, "Permission denied")),
    )

    tried_images: list[str] = []

    def fake_run(argv, **_kwargs):
        if argv[:3] == ["docker", "image", "ls"]:
            return subprocess.CompletedProcess(
                argv,
                0,
                stdout=(
                    "untrusted/app:latest\n"
                    "evil-busybox:latest\n"
                    "myrepo/alpine:3\n"
                    "ubuntu:24.04\n"
                    "debian:bookworm-slim\n"
                    "docker.io/library/alpine:3.20\n"
                ),
                stderr="",
            )
        if argv[:2] == ["docker", "run"]:
            img = argv[-3]
            tried_images.append(img)
            if img == "docker.io/library/alpine:3.20":
                return subprocess.CompletedProcess(
                    argv, 127, stdout="", stderr='exec: "sh": executable file not found in $PATH'
                )
            (data_dir / "file.txt").unlink(missing_ok=True)
            return subprocess.CompletedProcess(argv, 0, stdout="", stderr="")
        raise AssertionError(f"unexpected call: {argv}")

    monkeypatch.setattr(volumes.shell, "run", fake_run)
    volumes.drop_volume(
        cfg,
        wrapper,
        driver="copy",
        cow_root=cfg.cow_root,
        deployment=deployment,
        volume="data",
    )
    assert not wrapper.exists()
    # Canonical alpine ranked ahead of debian > ubuntu; untrusted images never attempted.
    assert tried_images == ["docker.io/library/alpine:3.20", "debian:bookworm-slim"]


def test_drop_volume_docker_fallback_rejects_arbitrary_cached_images(
    tmp_path: Path, monkeypatch
) -> None:
    """Never runs arbitrary, third-party, or lookalike cached images when cleanup_image is unset."""
    import errno
    import subprocess

    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    _seed_deployment(ledger, "v1", "uid-v1")
    deployment = ledger.get_deployment("v1")
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    monkeypatch.setattr(volumes, "probe_xfs_reflink", lambda _p, **_kw: (False, "not xfs"))

    created = volumes.create_deployment_volume(cfg, ledger, deployment, "data", mount_path="/data")
    wrapper = Path(created["path"])
    data_dir = Path(created["data_path"])
    monkeypatch.setattr(
        volumes.shutil, "which", lambda cmd: "/usr/bin/docker" if cmd == "docker" else None
    )
    monkeypatch.setattr(
        volumes.shutil,
        "rmtree",
        lambda _p: (_ for _ in ()).throw(PermissionError(errno.EACCES, "Permission denied")),
    )

    docker_calls: list[list[str]] = []

    def fake_run(argv, **_kwargs):
        docker_calls.append(list(argv))
        if argv[:3] == ["docker", "image", "ls"]:
            return subprocess.CompletedProcess(
                argv,
                0,
                stdout=(
                    "untrusted/app:latest\n"
                    "evil-busybox:latest\n"
                    "myrepo/alpine:3\n"
                    "registry.example.com/busybox:1.36\n"
                    "postgres:16\n"
                    "cobox-myapp-web:v1\n"
                ),
                stderr="",
            )
        raise AssertionError(f"must never run untrusted image: {argv}")

    monkeypatch.setattr(volumes.shell, "run", fake_run)
    with pytest.raises(volumes.VolumeError) as exc_info:
        volumes.drop_volume(
            cfg,
            wrapper,
            driver="copy",
            cow_root=cfg.cow_root,
            deployment=deployment,
            volume="data",
        )
    assert all(call[:2] != ["docker", "run"] for call in docker_calls)
    assert "no trusted local Docker cleanup image" in str(exc_info.value)
    assert "[storage].cleanup_image" in str(exc_info.value)
    next_cmd = exc_info.value.next_command or ""
    assert next_cmd.startswith("docker pull busybox:latest && docker run --rm --pull=never ")
    assert f"{data_dir.resolve()}:/target:rw" in next_cmd


def test_drop_volume_docker_fallback_fails_fast_when_docker_or_images_missing(
    tmp_path: Path, monkeypatch
) -> None:
    """Missing docker CLI or empty local image cache fails fast with exact `docker run` hint."""
    import errno
    import subprocess

    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    _seed_deployment(ledger, "v1", "uid-v1")
    deployment = ledger.get_deployment("v1")
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    monkeypatch.setattr(volumes, "probe_xfs_reflink", lambda _p, **_kw: (False, "not xfs"))

    created = volumes.create_deployment_volume(cfg, ledger, deployment, "data", mount_path="/data")
    wrapper = Path(created["path"])
    data_dir = Path(created["data_path"])
    monkeypatch.setattr(
        volumes.shutil,
        "rmtree",
        lambda _p: (_ for _ in ()).throw(PermissionError(errno.EACCES, "Permission denied")),
    )

    # 1. No docker binary on PATH.
    monkeypatch.setattr(volumes.shutil, "which", lambda _cmd: None)
    with pytest.raises(volumes.VolumeError) as exc_no_bin:
        volumes.drop_volume(
            cfg,
            wrapper,
            driver="copy",
            cow_root=cfg.cow_root,
            deployment=deployment,
            volume="data",
        )
    assert "docker CLI not found" in str(exc_no_bin.value)
    assert "docker run --rm --pull=never" in (exc_no_bin.value.next_command or "")
    assert f"{data_dir.resolve()}:/target:rw" in (exc_no_bin.value.next_command or "")
    assert "--cap-drop ALL" in (exc_no_bin.value.next_command or "")

    # 2. Docker binary present, but zero trusted local images cached.
    monkeypatch.setattr(
        volumes.shutil, "which", lambda cmd: "/usr/bin/docker" if cmd == "docker" else None
    )
    monkeypatch.setattr(
        volumes.shell,
        "run",
        lambda argv, **_kw: subprocess.CompletedProcess(
            argv, 0, stdout="<none>:<none>\n", stderr=""
        ),
    )
    with pytest.raises(volumes.VolumeError) as exc_no_img:
        volumes.drop_volume(
            cfg,
            wrapper,
            driver="copy",
            cow_root=cfg.cow_root,
            deployment=deployment,
            volume="data",
        )
    assert "no trusted local Docker cleanup image" in str(exc_no_img.value)
    next_cmd = exc_no_img.value.next_command or ""
    assert next_cmd.startswith("docker pull busybox:latest && docker run --rm --pull=never ")
    assert f"{data_dir.resolve()}:/target:rw" in next_cmd


def test_drop_volume_unprivileged_removal_never_calls_docker(tmp_path: Path, monkeypatch) -> None:
    """Primary unprivileged removal never invokes Docker when files are removable normally."""
    cfg, _ = _make_config(tmp_path)
    ledger = _make_ledger(cfg)
    _seed_deployment(ledger, "v1", "uid-v1")
    deployment = ledger.get_deployment("v1")
    monkeypatch.setattr(ownership, "filesystem_magic", lambda _p: ownership.EXT4_SUPER_MAGIC)
    monkeypatch.setattr(volumes, "probe_xfs_reflink", lambda _p, **_kw: (False, "not xfs"))

    created = volumes.create_deployment_volume(cfg, ledger, deployment, "data", mount_path="/data")
    wrapper = Path(created["path"])
    data_dir = Path(created["data_path"])
    (data_dir / "sub").mkdir()
    (data_dir / "sub" / "hello.txt").write_text("normal", encoding="utf-8")

    monkeypatch.setattr(
        volumes.shell,
        "run",
        lambda argv, **_kw: (_ for _ in ()).throw(AssertionError(f"unexpected shell.run: {argv}")),
    )
    volumes.drop_volume(
        cfg,
        wrapper,
        driver="copy",
        cow_root=cfg.cow_root,
        deployment=deployment,
        volume="data",
    )
    assert not wrapper.exists()
