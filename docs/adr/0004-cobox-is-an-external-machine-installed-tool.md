# 0004 cobox is an external machine-installed tool

Status: accepted; revision support, compatibility checks and the minimum
cobox version declaration superseded by
[ADR 0007](0007-applications-describe-themselves-to-cobox.md).

## Context

cobox's [resident daemon](0003-cobox-runs-as-a-resident-daemon.md) serves many
application checkouts at different revisions on the same machine. A tool shared
by those checkouts cannot be pinned independently by each checkout.

## Decision

cobox lives in its own repository and, like an external fork tool, is installed once per machine
and updates itself. Each machine runs one cobox daemon. The application declares only
the minimum cobox version it needs and works without cobox: its `just dev`
and `tilt down` hooks skip cobox when it is absent.

cobox supports every application revision it might deploy and reads application files
at the revision it deploys. Compatibility checks live on the side that changes:
the application's CI checks the files cobox relies on, and cobox tests use small
copies of those files. There is no cross-repository CI job.

## Consequences

cobox can update independently of any checkout. It owns compatibility across
the application revisions it deploys, rather than relying on matching repository
revisions. Each repository checks its own changes, and application development
remains usable without cobox installed.
