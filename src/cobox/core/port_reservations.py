"""Atomic box reservations and durable requests, independent of job lifetimes."""

from __future__ import annotations

import fcntl
import hashlib
import json
import shlex
import time
import uuid

from cobox.core.ports import PortRefused, require_available
from cobox.core.refusals import Refusal
from cobox.core.shared_transport import (
    POLL_FAILURE_GRACE_SECONDS,
    SharedAdmissionError,
    SharedAdmissionUnavailable,
    SharedTransport,
)


class ReservationRefused(Refusal, ValueError):
    """The authority confirmed that the requested reservation has ended."""


def _digest(prefix, value):
    return prefix + hashlib.sha256(json.dumps(value, sort_keys=True).encode()).hexdigest()


def reservation_id(daemon_id, deployment_uid, epoch=0):
    return _digest("ports-", [daemon_id, deployment_uid] + ([epoch] if epoch else []))


def claim_id(parameters):
    return _digest("port-claim-", parameters)


def _validate(parameters):
    if "generation" in parameters and (
        type(parameters["generation"]) is not int or parameters["generation"] < 0
    ):
        raise ValueError("port claim generation must be nonnegative; next: cobox ls --json")
    if "epoch" in parameters and (type(parameters["epoch"]) is not int or parameters["epoch"] < 0):
        raise ValueError("port reservation epoch must be nonnegative; next: cobox ls --json")
    for key in ("daemon_id", "deployment_uid", "instance"):
        if not isinstance(parameters.get(key), str) or not parameters[key].strip():
            raise ValueError(f"port reservation requires {key}; next: cobox ls --json")
    require_available(parameters["instance"], parameters["ports"], [], check_listening=False)


def _answer(connection, identity):
    row = connection.execute("SELECT * FROM port_reservation WHERE id=?", (identity,)).fetchone()
    if row is None:
        raise ValueError(f"unknown port reservation {identity}; next: cobox ls --json")
    answer = dict(row)
    answer["ports"] = {
        item["name"]: item["port"]
        for item in connection.execute(
            "SELECT name,port FROM reserved_port WHERE reservation_id=? ORDER BY name", (identity,)
        )
    }
    if row["moved_to"]:
        answer["holder"] = _answer(connection, row["moved_to"])
    elif row["state"] == "released":
        # Ended claims retain their declared set so a mismatch can name today's
        # holder, rather than tell a returning daemon that it still holds a port.
        declared = set()
        for claim in connection.execute(
            "SELECT parameters FROM port_claim WHERE reservation_id=?", (identity,)
        ):
            declared.update(json.loads(claim[0])["ports"].values())
        holders = {
            item[0]
            for port in declared
            for item in connection.execute(
                "SELECT reservation_id FROM reserved_port WHERE port=?", (port,)
            )
        }
        if holders:
            answer["holder"] = _answer(connection, sorted(holders)[0])
    return answer


def inspect(database, identity):
    with database.transaction() as connection:
        return _answer(connection, identity)


def holder_reason(holder, ports=(), *, url=None):
    command = (
        f"curl -fsS {url}/api/port-reservations/{holder['id']}"
        if url
        else f"cobox show {holder['instance']} --json"
    )
    return (
        f"ports {sorted(ports)} held by deployment {holder['instance']} "
        f"of daemon {holder['daemon_id']}, incarnation {holder['deployment_uid']}, "
        f"reservation {holder['id']}; "
        f"next: {command}"
    )


def inspection_refusal(reason, url):
    reservation = reason.split("reservation ports-", 1)
    if len(reservation) == 2 and "next:" in reason:
        target = "ports-" + reservation[1].split(";", 1)[0]
        return reason.split("next:", 1)[0] + f"next: curl -fsS {url}/api/port-reservations/{target}"
    return reason


def mismatch_reason(answer, declared, *, url=None):
    holder = answer
    while holder.get("holder"):
        holder = holder["holder"]
    if holder["state"] == "reserved":
        return holder_reason(holder, declared, url=url)
    return str(reservation_refusal(answer, url=url))


def reservation_refusal(answer, *, url):
    reason = (
        f"port reservation for deployment {answer['instance']} of daemon {answer['daemon_id']}, "
        f"incarnation {answer['deployment_uid']} is {answer['state']}"
    )
    if url:
        endpoint = f"{url}/api/port-reservations/{answer['id']}"
        command = f"curl -fsS {shlex.quote(endpoint)}"
        display = f"curl -fsS {endpoint}"
    else:
        instance = answer["instance"]
        command = f"cobox show {shlex.quote(instance)} --json"
        display = f"cobox show {instance} --json"
    return ReservationRefused(reason, command, message=f"{reason}; next: {display}")


def decide(database, identity, parameters, *, cancel=False, operation=None):
    """Creation/extension and cancellation serialize against every port in the set."""
    _validate(parameters)
    if operation is not None and operation != claim_id(parameters):
        raise ValueError("port claim parameters differ from identity; next: cobox ls --json")
    if identity != reservation_id(
        parameters["daemon_id"], parameters["deployment_uid"], parameters.get("epoch", 0)
    ):
        raise ValueError("port reservation identity differs from its owner; next: cobox ls --json")
    with database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        answer = _decide(connection, identity, parameters, cancel=cancel)
    if "refusal" in answer:
        raise PortRefused(answer["refusal"])
    return answer


def _decide(connection, identity, parameters, *, cancel=False):
    serialized = json.dumps(parameters, sort_keys=True)
    operation = claim_id(parameters)
    previous = connection.execute("SELECT * FROM port_claim WHERE id=?", (operation,)).fetchone()
    if previous and previous["parameters"] != serialized:
        raise ValueError("port claim parameters changed; next: cobox ls --json")
    row = connection.execute("SELECT * FROM port_reservation WHERE id=?", (identity,)).fetchone()
    if row and any(
        row[key] != parameters[key] for key in ("daemon_id", "deployment_uid", "instance")
    ):
        raise ValueError("port reservation parameters changed; next: cobox ls --json")
    if row and row["state"] != "reserved":
        return _answer(connection, identity)
    if cancel:
        if row is None:
            connection.execute(
                "INSERT INTO port_reservation(id,daemon_id,deployment_uid,instance,state) "
                "VALUES (?,?,?,?,'released')",
                (
                    identity,
                    parameters["daemon_id"],
                    parameters["deployment_uid"],
                    parameters["instance"],
                ),
            )
        else:
            # The effect is scoped to the exact owner/incarnation checked above.
            connection.execute("DELETE FROM reserved_port WHERE reservation_id=?", (identity,))
            connection.execute(
                "UPDATE port_reservation SET state='released' WHERE id=?", (identity,)
            )
        return _answer(connection, identity)
    # A durable refusal fences requests that arrive after its caller gave up.
    if previous and previous["error"]:
        return {"refusal": previous["error"]}
    # A repeated old operation observes the current reservation, never shrinks it.
    if previous:
        return _answer(connection, identity)
    current = _answer(connection, identity)["ports"] if row else {}
    if any(parameters["ports"].get(key) != value for key, value in current.items()):
        raise ValueError("describe changed recorded ports; next: cobox ls --json")
    if row is None:
        connection.execute(
            "INSERT INTO port_reservation(id,daemon_id,deployment_uid,instance,state) "
            "VALUES (?,?,?,?,'reserved')",
            (
                identity,
                parameters["daemon_id"],
                parameters["deployment_uid"],
                parameters["instance"],
            ),
        )
    for port in parameters["ports"].values():
        holder = connection.execute(
            "SELECT reservation_id FROM reserved_port WHERE port=? AND reservation_id!=?",
            (port, identity),
        ).fetchone()
        if holder:
            reason = holder_reason(_answer(connection, holder[0]), [port])
            connection.execute(
                "INSERT INTO port_claim(id,reservation_id,parameters,error) VALUES (?,?,?,?)",
                (operation, identity, serialized, reason),
            )
            return {"refusal": reason}
    for name, port in parameters["ports"].items():
        connection.execute(
            "INSERT OR IGNORE INTO reserved_port(port,reservation_id,name) VALUES (?,?,?)",
            (port, identity, name),
        )
    connection.execute(
        "INSERT INTO port_claim(id,reservation_id,parameters) VALUES (?,?,?)",
        (operation, identity, serialized),
    )
    return _answer(connection, identity)


def move(connection, predecessor, daemon, uid, instance, ports):
    """Called only inside ADR 0009's transaction that records proven takeover."""
    old_id, new_id = reservation_id(predecessor, uid), reservation_id(daemon, uid)
    old = (
        connection.execute(
            "SELECT * FROM port_reservation WHERE daemon_id=? AND deployment_uid=? "
            "AND state='reserved'",
            (predecessor, uid),
        ).fetchone()
        or connection.execute("SELECT * FROM port_reservation WHERE id=?", (old_id,)).fetchone()
    )
    if old:
        old_id = old["id"]
    if old and old["state"] == "moved" and old["moved_to"] == new_id:
        return
    if old and old["state"] == "moved":
        raise ValueError(holder_reason(_answer(connection, old["moved_to"]), ports.values()))
    if old and old["state"] == "reserved":
        held = _answer(connection, old_id)["ports"]
        if any(key in ports and ports[key] != value for key, value in held.items()):
            raise ValueError("takeover port description changed; next: cobox gc --dry-run")
        ports = held | ports
        require_available(instance, ports, [], check_listening=False)
        # The old holder is checked again at the transfer effect under the write lock.
        connection.execute("DELETE FROM reserved_port WHERE reservation_id=?", (old_id,))
        connection.execute("UPDATE port_reservation SET state='released' WHERE id=?", (old_id,))
    parameters = dict(daemon_id=daemon, deployment_uid=uid, instance=instance, ports=ports)
    answer = _decide(connection, new_id, parameters)
    if "refusal" in answer:
        raise PortRefused(answer["refusal"])
    connection.execute(
        "INSERT OR IGNORE INTO port_request("
        "id,daemon_id,deployment_uid,instance,parameters,protocol) "
        "VALUES (?,?,?,?,?,'identity')",
        (new_id, daemon, uid, instance, json.dumps(parameters, sort_keys=True)),
    )
    if not old:
        connection.execute(
            "INSERT INTO port_reservation(id,daemon_id,deployment_uid,instance,state) "
            "VALUES (?,?,?,?,'released')",
            (old_id, predecessor, uid, instance),
        )
    connection.execute(
        "UPDATE port_reservation SET state='moved',moved_to=? WHERE id=?", (new_id, old_id)
    )


def configure(ledger, url):
    """Workers find the same authority even before the first daemon lease is accepted."""
    url = url.rstrip("/") if url else None
    with ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        old = connection.execute("SELECT url FROM port_authority WHERE id=1").fetchone()
        if (
            old
            and old[0] is not None
            and old[0] != url
            and connection.execute(
                "SELECT 1 FROM port_request WHERE protocol='identity' AND released=0"
            ).fetchone()
        ):
            raise ValueError(f"port reservations belong to {old[0]}; next: cobox ls --json")
        if old and old[0] is None and url:
            connection.execute(
                "UPDATE port_request SET protocol=NULL,response=NULL,confirmed_response=NULL,"
                "error=NULL,failed_at=NULL WHERE released=0"
            )
        if not old or old[0] != url:
            connection.execute("INSERT OR REPLACE INTO port_authority(id,url) VALUES (1,?)", (url,))


def _url(ledger):
    with ledger.database.transaction() as connection:
        row = connection.execute("SELECT url FROM port_authority WHERE id=1").fetchone()
        if row:
            return row[0]
        row = connection.execute("SELECT shared_url FROM shared_daemon_lease WHERE id=1").fetchone()
        return row[0] if row else None


def authority_url(ledger, config):
    url = _url(ledger)
    if url:
        return url
    host, port = config.bind_host_port
    host = "127.0.0.1" if host in {"0.0.0.0", "::"} else host
    return f"http://{'[' + host + ']' if ':' in host else host}:{port}"


def recorded_ports(row):
    """Include known legacy ports without replacing the adapter's declared map."""
    declared = row["ports"]
    ports = dict(json.loads(declared) if isinstance(declared, str) else declared)
    if ports and row.get("app_contract") == 1:
        return ports
    supervisor_port = row.get("supervisor_port") or row.get("tilt_port")
    if "supervisor" not in ports and supervisor_port and supervisor_port not in ports.values():
        ports["supervisor"] = supervisor_port
    if (
        "control_plane" not in ports
        and row.get("control_plane_port")
        and row["control_plane_port"] not in ports.values()
    ):
        ports["control_plane"] = row["control_plane_port"]
    return ports


def queue(
    ledger,
    config,
    instance,
    ports=None,
    *,
    retry=False,
    replace_unconfirmed=False,
    _notify=True,
):
    """Record identity and desired complete set before the first possible network call."""
    with ledger.database.transaction() as connection:
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute(
            "SELECT * FROM deployment WHERE instance=?", (instance,)
        ).fetchone()
        if row is None or row["state"] == "gone":
            raise ValueError(f"deployment {instance} is gone; next: cobox ls --json")
        daemon = config.require_daemon_id()
        existing = connection.execute(
            "SELECT * FROM port_request WHERE instance=? AND release_requested=0 AND released=0",
            (instance,),
        ).fetchone()
        uid = row["uid"] or (
            existing["deployment_uid"] if existing else "observed-" + uuid.uuid4().hex
        )
        epoch = 0
        if not existing:
            epoch = connection.execute(
                "SELECT COUNT(*) FROM port_request WHERE daemon_id=? AND deployment_uid=?",
                (daemon, uid),
            ).fetchone()[0]
        else:
            epoch = json.loads(existing["parameters"]).get("epoch", 0)
        identity = reservation_id(daemon, uid, epoch)
        desired_ports = ports if ports is not None else recorded_ports(dict(row))
        renew = False
        if existing:
            existing = dict(existing)
            if retry and existing["error"] and existing["failed_at"] is None:
                renew = True
        generation = existing["generation"] if existing else 0
        parameters = dict(
            daemon_id=daemon,
            deployment_uid=uid,
            instance=instance,
            ports=desired_ports,
            generation=generation,
            **({"epoch": epoch} if epoch else {}),
        )
        _validate(parameters)
        if existing:
            previous = json.loads(existing["parameters"])
            old_ports = previous["ports"]
            replacing_unconfirmed = (
                replace_unconfirmed
                and existing["confirmed_parameters"] is None
                and existing["error"] is not None
                and existing["failed_at"] is None
            )
            if replacing_unconfirmed:
                old_ports = {}
            if row["app_contract"] != 1:
                desired_ports = {
                    key: value
                    for key, value in desired_ports.items()
                    if key in old_ports or value not in old_ports.values()
                }
            if any(
                key in old_ports and old_ports[key] != value for key, value in desired_ports.items()
            ):
                raise ValueError("describe changed reserved ports; next: cobox ls --json")
            # An aborted or late extension retains its extra ports. The recorded
            # deployment can still resume using its original subset.
            desired_ports = old_ports | desired_ports
            parameters["ports"] = desired_ports
            _validate(parameters)
            # No new identity for a restart or repeated observation of the same set.
            if desired_ports == previous["ports"] and not renew and not replacing_unconfirmed:
                return identity
            generation += 1
            parameters["generation"] = generation
            serialized = json.dumps(parameters, sort_keys=True)
            connection.execute(
                "UPDATE port_request SET parameters=?,generation=?,response=NULL,"
                "error=NULL,failed_at=NULL "
                "WHERE id=? AND release_requested=0",
                (serialized, generation, identity),
            )
        else:
            serialized = json.dumps(parameters, sort_keys=True)
            connection.execute(
                "INSERT INTO port_request(id,daemon_id,deployment_uid,instance,parameters) "
                "VALUES (?,?,?,?,?)",
                (identity, daemon, uid, instance, serialized),
            )
    if _notify:
        from cobox.core import wake

        wake.signal_ledger(ledger, "ports")
    return identity


def _restore_confirmed(connection, row):
    if row["confirmed_parameters"] and row["parameters"] != row["confirmed_parameters"]:
        connection.execute(
            "UPDATE port_request SET parameters=confirmed_parameters,response=NULL,"
            "failed_at=NULL WHERE id=? AND parameters=? AND release_requested=0",
            (row["id"], row["parameters"]),
        )


def _requests(ledger, identity=None):
    with ledger.database.transaction() as connection:
        return [
            dict(row)
            for row in connection.execute(
                "SELECT * FROM port_request WHERE released=0" + (" AND id=?" if identity else ""),
                (identity,) if identity else (),
            )
        ]


def _update(ledger, row, **values):
    values = {key: value for key, value in values.items() if row.get(key) != value}
    if not values:
        return
    with ledger.database.transaction() as connection:
        # An extension or release recorded during I/O wins over its older response.
        connection.execute(
            "UPDATE port_request SET "
            + ",".join(f"{key}=?" for key in values)
            + " WHERE id=? AND parameters=? AND release_requested=?",
            (*values.values(), row["id"], row["parameters"], row["release_requested"]),
        )


def reconcile(ledger, config, identity=None, *, verify=False, wait=False, raise_refusal=False):
    locks = config.state_dir / "port-locks"
    locks.mkdir(parents=True, exist_ok=True)
    with (locks / "reconcile").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | (0 if wait else fcntl.LOCK_NB))
        except BlockingIOError:
            return False
        _reconcile(ledger, config, identity, verify=verify, raise_refusal=raise_refusal)
        return True


def _reconcile(ledger, config, identity=None, *, verify=False, raise_refusal=False):
    url = _url(ledger)
    transport = (
        SharedTransport(url, ledger, config.state_dir, config.require_daemon_id()) if url else None
    )
    requests = _requests(ledger, identity)
    if not requests:
        return
    support_error = None
    try:
        support = transport.feature_support("port_reservations") if transport else True
    except SharedAdmissionUnavailable as error:
        support_error = error
    for row in requests:
        protocol = row["protocol"]
        try:
            if (
                not support_error
                and row["error"]
                and row["failed_at"] is None
                and not row["release_requested"]
                and identity is None
            ):
                target = row["error"].split("reservation ports-", 1)
                if len(target) == 2:
                    holder_id = "ports-" + target[1].split(";", 1)[0]
                    # An unknown-reservation answer names this request, not a
                    # competing holder. Keep a confirmed claim's refusal; an
                    # unconfirmed row must retry creation instead of staying stuck.
                    if holder_id == row["id"] and row["confirmed_parameters"]:
                        continue
                    if holder_id != row["id"]:
                        holder = (
                            transport.request_json("GET", f"/api/port-reservations/{holder_id}")
                            if transport
                            else inspect(ledger.database, holder_id)
                        )
                        if holder["state"] == "reserved":
                            continue
                queue(ledger, config, row["instance"], retry=True, _notify=False)
                row = _requests(ledger, row["id"])[0]
            parameters = json.loads(row["parameters"])
            acknowledged = (
                json.loads(row["response"])["state"] != "legacy" if row["response"] else False
            )
            if support_error:
                raise support_error
            if row["protocol"] == "identity" and not support:
                raise SharedAdmissionUnavailable(
                    "box cobox no longer declares port reservation support; next: cobox update"
                )
            protocol = "identity" if support else "legacy"
            if protocol == "legacy":
                answer = dict(id=row["id"], state="legacy", ports=parameters["ports"])
            elif transport:
                path = f"/api/port-reservations/{row['id']}"
                if row["release_requested"]:
                    answer = transport.request_json("POST", path + "/cancel", json=parameters)
                elif verify or acknowledged:
                    answer = transport.request_json("GET", path)
                else:
                    answer = transport.request_json(
                        "PUT", path + f"/claims/{claim_id(parameters)}", json=parameters
                    )
            else:
                answer = (
                    inspect(ledger.database, row["id"])
                    if (verify or acknowledged) and not row["release_requested"]
                    else decide(
                        ledger.database,
                        row["id"],
                        parameters,
                        cancel=bool(row["release_requested"]),
                    )
                )
            if (
                not isinstance(answer, dict)
                or answer.get("id") != row["id"]
                or answer.get("state") not in {"reserved", "released", "moved", "legacy"}
            ):
                raise SharedAdmissionUnavailable(
                    "invalid port reservation answer; next: cobox status"
                )
            if protocol == "identity":
                try:
                    _validate(answer)
                    if any(
                        answer.get(key) != parameters[key]
                        for key in ("daemon_id", "deployment_uid", "instance")
                    ):
                        raise ValueError("reservation owner differs from request")
                except (ValueError, KeyError, TypeError, AttributeError) as error:
                    raise SharedAdmissionUnavailable(
                        f"invalid port reservation answer: {error}; next: cobox status"
                    ) from error
            if row["release_requested"] and answer["state"] == "reserved":
                raise SharedAdmissionUnavailable(
                    "port release not acknowledged; next: cobox status"
                )
            if not row["release_requested"] and (
                answer["state"] not in {"reserved", "legacy"}
                or any(
                    answer["ports"].get(key) != value for key, value in parameters["ports"].items()
                )
            ):
                # The answer's id and owner were verified above. Only this known
                # reservation supplies a command, even if a prior error is recorded.
                if answer["state"] == "released" and not answer.get("holder"):
                    raise reservation_refusal(answer, url=authority_url(ledger, config))
                raise (PortRefused if answer.get("holder") else ValueError)(
                    row["error"]
                    or mismatch_reason(
                        answer, parameters["ports"].values(), url=authority_url(ledger, config)
                    )
                )
            confirmed = (
                dict(confirmed_parameters=row["parameters"], confirmed_response=json.dumps(answer))
                if not row["release_requested"] and answer["state"] in {"reserved", "legacy"}
                else {}
            )
            _update(
                ledger,
                row,
                **confirmed,
                protocol=protocol,
                response=json.dumps(answer),
                error=None,
                failed_at=None,
                released=int(bool(row["release_requested"])),
            )
        except (SharedAdmissionError, ValueError) as error:
            transient = isinstance(error, SharedAdmissionUnavailable)
            reason = str(error)
            if not isinstance(error, ReservationRefused):
                reason = inspection_refusal(reason, authority_url(ledger, config))
            _update(
                ledger,
                row,
                error=reason,
                protocol=protocol,
                response=None,
                failed_at=(row["failed_at"] or time.time()) if transient else None,
            )
            if raise_refusal:
                if isinstance(error, ReservationRefused):
                    raise
                if isinstance(error, PortRefused):
                    raise PortRefused(reason) from error
            if transient:
                # One failed transport is enough for the whole authority this pass.
                # Mark remaining rows without making more network calls.
                support_error = error


def require(ledger, config, instance, ports=None, *, verify=False, replace_unconfirmed=False):
    """Wait through unknown outcomes; no stale answer licenses a start or resume."""
    desired_ports = (
        dict(ports)
        if ports is not None
        else recorded_ports(ledger.get_deployment(instance).as_dict())
    )
    release_finished(ledger, config, instance)
    refused = any(
        row["instance"] == instance and row["error"] and row["failed_at"] is None
        for row in _requests(ledger)
    )
    identity = queue(
        ledger,
        config,
        instance,
        desired_ports,
        retry=True,
        replace_unconfirmed=replace_unconfirmed,
    )
    verify = verify and not refused
    deadline = time.monotonic() + POLL_FAILURE_GRACE_SECONDS
    while True:
        try:
            reconciled = reconcile(ledger, config, identity, verify=verify, raise_refusal=True)
        except (PortRefused, ReservationRefused):
            rows = _requests(ledger, identity)
            if rows:
                with ledger.database.transaction() as connection:
                    _restore_confirmed(connection, rows[0])
            raise
        if not reconciled:
            if time.monotonic() >= deadline:
                raise ValueError(
                    f"waiting for port reservation reconciliation for {instance}; "
                    f"next: cobox show {instance} --json"
                )
            time.sleep(0.1)
            continue
        rows = _requests(ledger, identity)
        if not rows:
            raise ValueError(f"reservation for {instance} ended; next: cobox ls --json")
        row = rows[0]
        if row["release_requested"]:
            raise ValueError(
                f"reservation for {instance} is releasing; next: cobox show {instance} --json"
            )
        if row["error"]:
            if (
                row["failed_at"] is None
                or time.time() - row["failed_at"] >= POLL_FAILURE_GRACE_SECONDS
            ):
                reason = row["error"]
                if row["failed_at"] is None:
                    with ledger.database.transaction() as connection:
                        _restore_confirmed(connection, row)
                raise ValueError(reason)
            time.sleep(0.1)
            continue
        if not row["response"]:
            # Another producer may have extended the durable request during I/O.
            # Its response must arrive before either caller can act.
            if time.monotonic() >= deadline:
                raise ValueError(
                    f"waiting for port reservation {identity}; next: cobox show {instance} --json"
                )
            time.sleep(0.1)
            continue
        answer = json.loads(row["response"])
        if answer["state"] not in {"reserved", "legacy"}:
            raise ValueError(
                mismatch_reason(
                    answer,
                    json.loads(row["parameters"])["ports"].values(),
                    url=authority_url(ledger, config),
                )
            )
        current = ledger.get_deployment(instance)
        answered = answer["ports"]
        for key, value in desired_ports.items():
            if answered.get(key) == value:
                continue
            if (
                current.legacy
                and key in {"supervisor", "tilt"}
                and answered.get("tilt" if key == "supervisor" else "supervisor") == value
            ):
                continue
            raise ValueError(
                f"reservation ports differ for {instance}; next: cobox show {instance} --json"
            )
        # A row ending during the network request cannot start from that answer.
        if (
            current.uid is not None and current.uid != row["deployment_uid"]
        ) or current.state == "gone":
            raise ValueError(
                f"deployment {instance} changed during reservation; next: cobox ls --json"
            )
        return answer


def seed(ledger, config, *, wait=False):
    """Rollout/discovery conflicts are reported per row, without aborting rollout."""
    for row in ledger.list_deployments():
        if row["state"] == "gone":
            continue
        if (
            row["kind"] == "cobox"
            and row["state"] == "starting"
            and not row["namespace"]
            and not row["ports"]
        ):
            # A reused name can still carry compatibility columns from its gone
            # incarnation. Its new describe answer must choose the complete set.
            continue
        ports = recorded_ports(row)
        try:
            queue(ledger, config, row["instance"], ports, _notify=False)
        except ValueError as error:
            ledger.append_event_if_changed("deployment.port_conflict", row["instance"], str(error))
    reconcile(ledger, config, wait=wait)
    for row in _requests(ledger):
        if row["error"] and row["failed_at"] is None and not row["release_requested"]:
            ledger.append_event_if_changed(
                "deployment.port_conflict", row["instance"], row["error"]
            )


def check_cached(ledger, config, deployment):
    """Final launch fence, with no network call under admission's lock.

    The reconciler refreshes the outbox before admission. A takeover requires
    independent proof of process death, and the returning process must renew its
    daemon lease before any effect. Both fences also apply to the launch below.
    """
    lock_path = config.state_dir / "port-locks" / "reconcile"
    if lock_path.exists():
        with lock_path.open("a") as lock:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                return False
    rows = [
        row
        for row in _requests(ledger)
        if row["instance"] == deployment.instance and not row["release_requested"]
    ]
    if not rows:
        queue(ledger, config, deployment.instance)
        return False
    identity = rows[0]["id"]
    row = rows[0]
    if row["error"] or not row["response"]:
        if row["error"] and (
            row["failed_at"] is None or time.time() - row["failed_at"] >= POLL_FAILURE_GRACE_SECONDS
        ):
            raise ValueError(row["error"])
        return False
    answer = json.loads(row["response"])
    if _url(ledger) is None:
        answer = inspect(ledger.database, identity)
    if answer["state"] not in {"reserved", "legacy"}:
        raise ValueError(
            mismatch_reason(answer, deployment.ports.values(), url=authority_url(ledger, config))
        )
    if answer["ports"] != json.loads(row["parameters"])["ports"] or any(
        answer["ports"].get(key) != value for key, value in deployment.ports.items()
    ):
        raise ValueError(
            f"reservation ports differ for {deployment.instance}; "
            f"next: cobox show {deployment.instance} --json"
        )
    return True


def release_finished(ledger, config, instance):
    """Try recorded releases before an immediate reuse of the same instance name."""
    for row in _requests(ledger):
        if row["instance"] == instance and row["release_requested"]:
            reconcile(ledger, config, row["id"], wait=True)


def held_for(database, daemon_id, instance):
    with database.transaction() as connection:
        return [
            _answer(connection, row["id"])
            for row in connection.execute(
                "SELECT id FROM port_reservation WHERE daemon_id=? AND instance=? "
                "AND state='reserved' ORDER BY id",
                (daemon_id, instance),
            )
        ]
