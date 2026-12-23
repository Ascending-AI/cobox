# 0006 One repository, two packages

Status: accepted; refined by the internal `cobox.fixtures` package seam alongside `cobox.tower` and `cobox.hangar` ([Packages](../concepts.md#packages), [Vision](../vision.md)).

## Context

cobox has distinct responsibilities for admitting work and reusing
deployments. The interface between them changes as those responsibilities
develop. Its contract with applications must let
[each repository change independently](0007-applications-describe-themselves-to-cobox.md).

## Decision

cobox separates those responsibilities into packages in this repository:

- **Tower** is the scheduler: it admits jobs across the box against measured
  resources.
- **Hangar** is the deployment cache: it owns the deployment ledger and reuse.

The packages share a repository because their interface is changing. The
contract with applications is explicit and checked: ledger upgrade steps are
numbered SQL files that declare the minimum reader version, the HTTP API
schema is checked in, and a conformance suite drives a daemon only through
its CLI and API.

Tower and Hangar run in one daemon, share one ledger and one `cobox` CLI.
They meet through a small explicit interface, and an import rule makes
crossing it deliberate.

Application-specific deployment knowledge lives in a description owned by
the application ([ADR 0007](0007-applications-describe-themselves-to-cobox.md)).
Hangar reads that description at the revision it deploys.

## Consequences

Tower and Hangar can evolve their interface together while keeping their
responsibilities separate. Ledger readers and API clients have an explicit
compatibility contract, and conformance is checked through public interfaces.
Each application owns the deployment description that varies with its revisions.
