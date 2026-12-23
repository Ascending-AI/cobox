# cobox records admission hold transitions

Follow [runbook rules](../RULES.md). Use an isolated cobox daemon, temporary
configuration and state, and an unused loopback port. Do not edit
`~/.config/cobox`, restart the shared daemon, or deploy anything. The isolated
daemon reads the host but queues only a harmless `true` command. Run the installed
revision under test, or use
`uv run --locked cobox` from its checkout.

## Establish isolation and passing ceilings

1. Create a temporary directory. Put an absolute `state_dir` inside it, an
   unused `bind = "127.0.0.1:PORT"`, `pressure_relief = false` and the shared
   daemon's `[infra]` PostgreSQL keys (`postgres_namespace`, `postgres_target`,
   `postgres_user`) in its `config.toml`. Without them the PostgreSQL ceiling
   reports unavailable and holds every job. Export `COBOX_CONFIG` pointing to
   this file and `COBOX_URL` pointing to this port, then run
   `uv run --locked python runbooks/isolated-serve.py DIR`. Keep the PID written
   to `DIR/daemon.lock` for cleanup. Poll `cobox status --json` until it
   responds.
2. Expect every default ceiling to pass, with a positive `load1` and non-null
   `pg_client_backends` and `pg_max_connections`. Abort if the box already
   breaches a ceiling.

## Hold a harmless job below the observed load

1. Add `[ceilings]` and `load1_max = 0` to the temporary config, lowering the
   maximum below the observed load. Queue
   `cobox run --class other --detach -- true` against this daemon and retain the
   job ID. Poll `cobox job show ID --json` until `held_details` includes
   `load1_max`.
2. Expect `state = queued`, current load above zero, threshold zero, and a
   reason naming both. `GET /api/jobs/ID` must report the same hold.

## Assert one event for an unchanged hold

1. Read `cobox events --json`. Expect one `job.held` for this job with
   `outcome = held`, the load sample, `load1_max = 0`, the complete snapshot and
   ceilings, and probe timestamps.
2. Poll status until `observed_at` changes twice, then read events again.
   Expect no additional held event while that ceiling remains the cause.

## Clear the hold and finish

1. Restore the default `load1_max` in the temporary config. Poll the job until
   `succeeded`.
2. Expect `held_reason = null`, empty `held_details`, and one further `job.held`
   with `outcome = cleared` and the passing snapshot. If another ceiling
   intervenes, inspect its recorded inputs and abort this check.

Stop only the isolated daemon's PID and remove the temporary directory. Record
the job ID and its held and cleared event messages as validation evidence.
