# Fork contract

How cobox creates, stamps, looks up and removes application checkouts for `cobox deploy --fork` and fixture builds. [ADR 0008](adr/0008-ownership-is-stamped-on-each-resource.md) sets the ownership stamp rules, and [ADR 0015](adr/0015-fork-tools-stamp-ownership-when-they-create.md) sets the creation-time stamping and recovery rules.

## Built-in `git-worktree` backend

`fork_tool = "git-worktree"` is the default in [defaults.toml](../src/cobox/defaults.toml). It requires only `git` on `PATH` and works without any external fork tool.

- **Layout:** `<forks_root>/<app>/<instance>`, where `forks_root` is `forks_dir` when set in `~/.config/cobox/config.toml` and `<state_dir>/forks` otherwise.
- **Creation:** runs in its own process group through [the fork runner](../src/cobox/core/fork_call.py) so cobox tracks its process identity in `fork_intent`. Acquires the repository's worktree admin lock, runs `git worktree add --no-checkout --detach` from the configured app repository (`origin/HEAD`, then `origin/main`, then `HEAD`), atomically writes the ownership stamp (`cobox-owner.json`) into the worktree's private git directory (`git rev-parse --absolute-git-dir`), then checks out `HEAD`. Refuses an existing target path.
- **Lookup:** reads `<forks_root>/<app>/<instance>` and its private git directory's stamp without creating or mutating anything.
- **Removal:** runs only after [ownership verification](../src/cobox/core/ownership.py). Refuses a main repository (where `git-dir == git-common-dir`), then runs `git worktree remove --force` under the repository's worktree admin lock. cobox never calls `git worktree prune` ([ADR 0024](adr/0024-cobox-reads-an-app-at-a-revision.md)).

## External fork-tool contract

Set `fork_tool = "<name>"` (resolved on `PATH`) or `fork_tool = "/abs/path/to/tool"` in `~/.config/cobox/config.toml` to delegate fork management to an external executable (for example `fork_tool = "mytool"`). cobox records `fork_tool` on each deployment and fork intent, so existing deployments continue removing through the tool that created them even if box config changes.

### Capabilities (`help`)

`TOOL help` (read-only, timeout 30 s). Exit `0` lets cobox inspect stdout and stderr for optional capabilities:

- `--stamp`: the tool implements stamped creation (`fork --stamp`) and read-only JSON lookup (`ls --json`).
- `preflight`: the tool implements an install-time readiness check (`preflight`).

### Create (`fork`)

- Stamped tools: `TOOL fork --stamp JSON_TEXT APP INSTANCE` (timeout 300 s).
- Unstamped tools: `TOOL fork APP INSTANCE` (timeout 300 s).

Rules:

- `APP` is the `app` name from `cobox.yaml`; `INSTANCE` is cobox's qualified instance name.
- Treat `JSON_TEXT` as opaque and never interpret it.
- Store `JSON_TEXT` atomically in `$(git -C FORK rev-parse --absolute-git-dir)/cobox-owner.json` before printing the fork path, so the stamp travels with the fork and disappears when the fork is removed.
- Print the fork's absolute checkout path on the final non-empty line of stdout and exit `0`.
- Keep all work inside the tool's own process group; never detach child processes with `setsid`.
- Exit nonzero on failure.

cobox verifies the stored stamp on disk before recording the checkout and refuses any mismatch. Tools without `--stamp` receive reports only for interrupted calls; cobox writes `cobox-owner.json` after `fork` returns.

### Read-only lookup (`ls --json`)

`TOOL ls --json APP` (read-only, timeout 30 s). Required when `help` advertises `--stamp`. Must not create or mutate any fork. Prints one JSON object on stdout:

```json
{
  "forks": [
    {
      "repo": "my-app",
      "name": "sample",
      "path": "/abs/path/to/fork",
      "kind": "worktree",
      "stamp": "{\"daemon\":\"box\",\"deployment\":\"...\",\"instance\":\"sample\",\"created\":true}",
      "error": null
    }
  ]
}
```

| Field | Type | Meaning |
| --- | --- | --- |
| `repo` | non-empty str | App name matching `APP`. |
| `name` | non-empty str | Fork instance name matching `INSTANCE`. |
| `path` | non-empty absolute str | Checkout path on disk. |
| `kind` | non-empty str | Fork implementation kind (for example `"worktree"` or `"clone"`). |
| `stamp` | str \| null | Raw contents of the fork's stamp file, or `null` when absent. |
| `error` | str \| null | Error reading the stamp, or `null` when readable or absent. |

cobox filters by exact `(repo, name)`, refuses duplicates, refuses non-null `error`, and verifies both the listed `stamp` and the checkout's own on-disk stamp before reclaiming an interrupted fork.

### Remove (`rm`)

`TOOL rm APP INSTANCE` (timeout 300 s). cobox runs `ownership.check_fork` before calling `rm`. The tool removes the fork checkout and its private git metadata (including the stamp) and exits `0`.

### Install preflight (`preflight`)

`TOOL preflight [--repo PATH ...]` (optional, read-only, timeout 60 s). Called by `cobox install` only when `TOOL help` advertises `preflight`. cobox invokes it with the `PATH` recorded in its systemd units and one `--repo` flag per configured app repository. Exit `0` allows installation; any nonzero exit refuses `cobox install` before writing units or migrating the ledger and prints the tool's diagnostic.

## Ownership stamp

cobox writes and reads `cobox-owner.json` in the checkout's private git directory as the canonical ownership stamp and verifies it before every fork effect. For older external fork tools that write a different stamp filename, configure `legacy_fork_stamp_names = ["<filename>"]` in `~/.config/cobox/config.toml` (default `[]`): cobox reads `cobox-owner.json` first, falls back to the configured filenames in order when absent, and writes `cobox-owner.json` after verifying the checkout.
