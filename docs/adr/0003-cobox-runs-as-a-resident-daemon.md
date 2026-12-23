# 0003 cobox runs as a resident daemon

Status: accepted.

## Context

cobox's purpose, admission and deployment retention are recorded in
[ADR 0002](0002-cobox-treats-deployments-as-a-cache.md).
Work runs in separate systemd units and state lives in SQLite, raising the
question of whether cobox could run without a daemon.

## Decision

cobox keeps one resident daemon per box. Daemonless operation is not a goal.
Investment goes into making the daemon well-behaved.

- **The core loop is time-driven.** The scheduling and pressure loop must run
  between client commands, without a client action to trigger it.
- **Scheduling needs a single decision point.** The daemon provides one place
  to decide which job starts next.
- **Long-running clients need an API.** The daemon provides an API for the eval
  server and orchestrators.

Comparable responsibilities converge on resident processes. Kubernetes'
[kubelet](https://kubernetes.io/docs/concepts/scheduling-eviction/node-pressure-eviction/)
admits pods against node resources and evicts under node pressure.
[Slurm](https://slurm.schedmd.com/sched_config.html),
[HTCondor](https://htcondor.readthedocs.io/en/latest/admin-manual/introduction-to-configuration.html),
[Nomad](https://developer.hashicorp.com/nomad/docs/architecture) and
[pueue](https://github.com/Nukesor/pueue) run schedulers as daemons.
[systemd-oomd](https://systemd.io/PRESSURE/) and
[earlyoom](https://github.com/rfjakob/earlyoom) react to memory pressure as
resident services. Daemonless tools such as nq, GNU make's jobserver, ccache and
Podman do not provide box-wide demand-driven admission and pressure relief.
[Podman delegates resident duties to systemd](https://docs.podman.io/en/latest/markdown/podman-systemd.unit.5.html)
rather than removing them.

### Properties of a well-behaved daemon

cobox's daemon must keep these properties:

- Work runs outside the daemon process, in its own systemd units, so a daemon
  restart does not stop a job, a deployment or a lifecycle operation.
- Durable state lives in the ledger, so the daemon can restart at any moment;
  on startup it reconciles the ledger against the units that are running.
- Claim expiry is evaluated when read, so a stopped daemon never extends a claim.
- The daemon holds the scheduler loop and the API. Lifecycle operations are
  library functions that also run without the daemon.

## Consequences

Updates and restarts are made safe rather than avoided. An update installs and
restarts at any moment instead of waiting for an idle box. Restart safety,
ledger schema upgrades and client retries are daemon responsibilities.

Proposals to remove the daemon must cite a change to cobox's purpose, not to
its implementation.

## Alternatives considered

**Daemonless operation with exit hooks and timers.** Rejected: the scheduling
and pressure loop must run between client commands, scheduling needs a single
decision point, and long-running clients need an API. A resident or on-demand
process remains necessary.

**A daemon started on demand that exits when idle.** Rejected: scheduling and
pressure handling must continue between client commands. Client inactivity is
not a reason to stop the daemon.
