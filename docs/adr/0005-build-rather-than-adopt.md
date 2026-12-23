# 0005 Build rather than adopt

Status: accepted.

## Context

cobox needs both admission against measured resources and a
[deployment cache](0002-cobox-treats-deployments-as-a-cache.md). No open-source
tool replaces either responsibility.

Schedulers such as Slurm, HTCondor, Nomad, Kueue and pueue admit work against
declared resource requests or schedule only Kubernetes workloads. None admits
work against live external measurements such as PostgreSQL connections or
Qdrant memory, or pauses a deployment to make room.

Preview-environment tools build a fresh environment per change. None shares,
resumes or retargets an environment by content or treats expensive data
fixtures as first-class resources. Most are hosted services, which conflicts
with keeping data in the EU.

## Decision

cobox implements its scheduling and deployment reuse logic. It borrows designs
such as admission-check states, external licence accounting and fair-share
decay, and may adopt narrow pieces such as database-level cloning.

## Consequences

cobox owns the correctness and maintenance of its scheduling logic. It keeps
that logic simple until measurements justify more complexity, and can adopt
narrow pieces without handing over admission or deployment reuse.
