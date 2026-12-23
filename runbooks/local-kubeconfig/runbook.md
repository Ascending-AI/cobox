# cobox uses its configured local Kubernetes context

Follow [runbook rules](../RULES.md). Use an isolated daemon with its own config,
state directory, loopback port and lock. This scenario reads only the local
microk8s source at `~/.kube/config` and creates no Kubernetes deployments.
Run the steps in the same shell from the repository root.

Prerequisites on the host: `kubectl`, `strace`, `jq` and `rg`. On this box,
tracing the snap kubectl fails and the daemon reports `server '<missing>'`.
`KUBECTL_TRACE_BIN` must point to an unconfined kubectl directory; the steps
default to `/snap/microk8s/current`. Only the traced daemon uses that directory;
the job and adapter probes use the host kubectl.

1. Create private scratch state and record the shared daemon PID. The exit
   trap stops only the scenario unit. Keep its files as evidence.

   ```sh
   set -euo pipefail
   export COBOX_CHECKOUT="$PWD"
   export KUBECTL_TRACE_BIN="${KUBECTL_TRACE_BIN:-/snap/microk8s/current}"
   test -x "$KUBECTL_TRACE_BIN/kubectl"
   test -d "$COBOX_APP_CHECKOUT/.git" || test -f "$COBOX_APP_CHECKOUT/.git"
   umask 077
   export XDG_RUNTIME_DIR=/run/user/$(id -u)
   root=$(mktemp -d "${COBOX_EVIDENCE_DIR:?set an evidence directory}/cobox-kubeconfig-XXXXXX")
   shared_pid=$(systemctl --user show cobox.service -p MainPID --value)
   unit=cobox-kubeconfig-$(basename "$root")
   cleanup() { systemctl --user stop "$unit" 2>/dev/null || true; }
   trap cleanup EXIT
   ```

2. Copy only microk8s into a scratch kubeconfig and add a fake remote context as
   current. Rename the local context so the snap's default cannot pass by
   coincidence. Select that context in cobox's config. Never substitute staging or production files.
   Read the infrastructure namespace from the shared config without printing it
   whole.

   ```sh
   kubectl --kubeconfig="$HOME/.kube/config" --context=microk8s \
     config view --raw --flatten --minify -o json |
     jq '.contexts[0].name = "cobox-local-probe"
       | .clusters += [{name:"fake-remote",cluster:{server:"https://192.0.2.123:6443"}}]
       | .contexts += [{name:"fake-remote",context:{cluster:"fake-remote"}}]
       | .["current-context"] = "fake-remote"' > "$root/source.json"
   port=$(python -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])')
   export COBOX_CONFIG="$root/config.toml" KUBECONFIG="$root/source.json"
   export COBOX_URL="http://127.0.0.1:$port"
   INFRA_NAMESPACE=$(python -c 'import sys, tomllib; print(tomllib.load(open(sys.argv[1], "rb"))["infra"]["postgres_namespace"])' "$HOME/.config/cobox/config.toml")
   cat > "$COBOX_CONFIG" <<EOF_CONFIG
   bind = "127.0.0.1:$port"
   state_dir = "$root/state"
   daemon_id = "k$(python -c 'import secrets; print(secrets.token_hex(2)[:3])')"
   repository = "$COBOX_APP_CHECKOUT"
   kubeconfig = "$root/source.json"
   kube_context = "cobox-local-probe"
   pressure_relief = false
   EOF_CONFIG
   uv run --locked python - "$COBOX_CONFIG" <<'PY_INFRA'
   import json, sys
   from dataclasses import asdict
   from pathlib import Path
   from cobox.core.config import load_config
   box = load_config(Path.home() / ".config/cobox/config.toml", create=False)
   with open(sys.argv[1], "a") as config:
       config.write("\n[infra]\n")
       for key, value in asdict(box.infra).items():
           if value is not None:
               config.write(f"{key} = {json.dumps(value)}\n")
   PY_INFRA
   ```

3. Start the isolated daemon under `strace`. The extra read-only route uses its
   actual Discovery object. Poll readiness and require this checkout's source.

   ```sh
   cat > "$root/serve.py" <<'PY'
   import os, runpy, sys
   from pathlib import Path
   from cobox import daemon
   original = daemon.create_app
   def create_app(*args, **kwargs):
       app = original(*args, **kwargs)
       app.get('/validation/namespaces')(app.state.discovery.namespace_names)
       return app
   daemon.create_app = create_app
   launcher = Path(os.environ['COBOX_CHECKOUT']) / 'runbooks/isolated-serve.py'
   sys.argv = [str(launcher), sys.argv[1]]
   runpy.run_path(str(launcher), run_name='__main__')
   PY
   unset LISTEN_PID LISTEN_FDS LISTEN_FDNAMES NOTIFY_SOCKET
   systemd-run --user --unit="$unit" --collect --working-directory="$PWD" \
     --property=StandardOutput=append:"$root/daemon.log" \
     --property=StandardError=append:"$root/daemon.log" \
     --setenv=PATH="${KUBECTL_TRACE_BIN:+$KUBECTL_TRACE_BIN:}$PATH" --setenv=HOME="$HOME" \
     --setenv=COBOX_CHECKOUT="$COBOX_CHECKOUT" \
     --setenv=COBOX_CONFIG="$COBOX_CONFIG" --setenv=COBOX_URL="$COBOX_URL" \
     -- strace -f -e trace=connect -o "$root/connect.log" \
     uv run --locked python "$root/serve.py" "$root"
   for attempt in $(seq 1 100); do
     if curl -fsS "$COBOX_URL/api/version" > "$root/version.json" 2>/dev/null; then break; fi
     systemctl --user is-active --quiet "$unit"
     sleep 0.1
   done
   jq -e --arg source "$(realpath src/cobox)" '.source == $source' "$root/version.json"
   ```

4. Read discovery and the deployment list. Require `INFRA_NAMESPACE` among the
   local namespaces. Check the pinned file contains exactly one current context
   and has private permissions. Do not print credentials.

   ```sh
   curl -fsS "$COBOX_URL/validation/namespaces" > "$root/namespaces.json"
   jq -e --arg namespace "$INFRA_NAMESPACE" 'index($namespace) != null' "$root/namespaces.json"
   jq 'length' "$root/namespaces.json"
   uv run --locked cobox ls --json
   jq -e '.["current-context"] == "cobox-local-probe" and (.contexts | length) == 1' "$root/state/kubeconfig"
   test "$(stat -c %a "$root/state/kubeconfig")" = 600
   ```

5. Run a job through the isolated daemon. Its kubectl must use the renamed
   pinned context even when the host kubectl wrapper replaces `KUBECONFIG`.
   Also run a scratch adapter that invokes kubectl, with the same pin.

   ```sh
   uv run --locked cobox run --class other --owner isolated:kubeconfig --env PATH="$PATH" -- \
     /bin/sh -c 'kubectl config current-context' > "$root/job-context"
   test "$(cat "$root/job-context")" = cobox-local-probe
   mkdir "$root/app"
   printf 'schema: 1\napp: probe\nsecrets: local.secrets.env\nadapter: [python3, adapter.py]\n' > "$root/app/cobox.yaml"
   cat > "$root/app/adapter.py" <<'PY'
   import json, subprocess
   context = subprocess.check_output(["kubectl", "config", "current-context"], text=True).strip()
   print(json.dumps({"schema": 1, "ok": context == "cobox-local-probe", "checks": []}))
   PY
   uv run --locked python - "$root" <<'PY'
   import sys
   from pathlib import Path
   from cobox.hangar.app import Adapter, read_manifest
   root = Path(sys.argv[1])
   app = root / "app"
   assert Adapter(read_manifest(app), app, kubeconfig=root / "state/kubeconfig").selftest().ok
   PY
   ```

   Expect both checks to pass and the job to finish `succeeded`. Keep the scratch state as evidence.

6. Stop only the isolated daemon. Expect API connections to the local microk8s
   port in the trace and no connection to the fake remote address.

   ```sh
   systemctl --user stop "$unit"
   rg -m 3 'htons\(16443\)' "$root/connect.log"
   if rg '192\.0\.2\.123' "$root/connect.log"; then exit 1; fi
   ```

7. Select the fake remote context in the isolated config. Expect failure and
   exactly one diagnostic line naming the context, server and settings to fix,
   without a traceback. Confirm the shared daemon PID is unchanged and clean up.

   ```sh
   sed -i 's/kube_context = "cobox-local-probe"/kube_context = "fake-remote"/' "$COBOX_CONFIG"
   if uv run --locked python "$root/serve.py" "$root" 2> "$root/refused.log"; then exit 1; fi
   test "$(wc -l < "$root/refused.log")" = 1
   rg "fake-remote.*https://192.0.2.123:6443.*fix kubeconfig and kube_context" "$root/refused.log"
   test "$(systemctl --user show cobox.service -p MainPID --value)" = "$shared_pid"
   printf 'shared cobox.service PID %s unchanged\n' "$shared_pid"
   cleanup
   trap - EXIT
   ```

   Record pass or fail for discovery, file contents and permissions, traced
   connections, refusal, and cleanup, with the namespace count and shared PID.
