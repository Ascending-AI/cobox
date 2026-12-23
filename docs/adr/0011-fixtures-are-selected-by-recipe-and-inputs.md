# 0011 Fixtures are selected by recipe and inputs digest; ingestion identity stays provenance

Status: accepted; amends the provenance and reuse addendum of
[ADR 0001](0001-ingest-once-fixtures.md)
and the application ownership table of
[ADR 0007](0007-applications-describe-themselves-to-cobox.md).

## Context

A recipe consumes inputs produced by a harness independently of the application's
ingestion code. Recipe-name selection leaves that producer out of the cache key:
the same recipe can upload different bytes or document metadata. Ingestion
identity describes how the application ingests; it cannot establish which corpus
was uploaded and remains provenance for automatic selection.

Declared component versions can omit a changed input. A digest of realized upload
inputs captures that change without forcing ingestion after a harness refactor
that produces identical uploads. Only the producer can define that digest and
exclude application revision, schema and run settings that do not change uploads.

## Decision

The application owns **recipe inputs digest, answered through the recipe by its
harness**. The adapter relays an opaque string and optional human summary through
`fixture inputs`. cobox compares strings only for equality; summaries are display
text. The [app contract](../app-contract.md#fixture-inputs) defines target and
stored modes, inspection, caching and unknown answers.

Automatic selection uses recipe and inputs. cobox selects the newest matching
ready fixture, including an older match when newer fixtures have different
inputs, and then applies compatibility and placement checks. Alternatives must
have matching inputs. Unknown target inputs block every rung; differing inputs
name both corpora and the explicit build command. cobox never builds implicitly.

An explicit fixture pin remains allowed with different or unknown inputs. Drift
always states the comparison and retains identity and history evidence. Captured
corpora keep their selection semantics and never receive inputs calls.

Build claims record the target answer. Pending sharing and ready build reuse use
recipe, ingestion identity and inputs. Comparable identities share across
revisions; unknown or unprefixed identities also require the same build revision.
An explicit build can therefore evaluate changed ingestion code with equal inputs.
After prepare and verification, stored mode at the build revision must reproduce
the claim answer before publication. Unknown or different answers fail through the retained-build recovery path.

Missing fixture inputs are backfilled lazily from stored artifacts by the target
adapter. Only the owner records the answer in its ledger; a borrower uses the
cached answer without changing owner evidence. Artifacts remain immutable.
Unknown stored evidence excludes the candidate. A target answer may cover data
outside the revision, so cobox asks for it afresh at every selection, claim and
build start, and a build whose target answer changed since its claim refuses
before any paid work. Known stored answers cache by revision, recipe and resolved
artifacts path; unknown never caches.

## Consequences

Corpus changes cannot silently reuse a different corpus. Equal uploads can reuse
an older fixture despite ingestion-code changes. Explicit builds share only when
ingestion identity and inputs match. Inputs metadata is additive and nullable;
older binaries are refused because recipe-only selection and identity-only build
sharing bypass the inputs gate. Fixture lifecycle, ownership and GC authority
remain unchanged. Inputs do not replace target-shape receipts.

Inspection adds computation and a contract command. Apps must answer it for
build recipes; a missing answer blocks recipe selection and build publication.
Explicit pins retain the caller's choice with a visible comparison.

## How this serves cobox's goals

It advances these [goals](../../AGENTS.md#goals):

- **Rebuild nothing reusable.** Matching older corpora remain selectable and
  equal inputs and ingestion identities share build work across revisions. A
  harness refactor with equal uploads does not require ingestion. Builds remain
  explicit.
- **Protect irreplaceable data and correctness.** Different corpora cannot pass
  as the requested inputs; unknown evidence grants no automatic reuse. Captures
  retain their protection and selection rules.
- **Many agents and daemons without harm.** Different inputs or ingestion
  identities cannot join one in-flight build. Backfill writes only the owner's
  ledger.
- **Stay application-generic.** The harness defines inputs and the adapter
  relays them; cobox knows no corpus format or application configuration.
- **Fail fast and keep the box usable.** Each refusal affects the caller's
  recipe and supplies evidence and a reproduction or build command.

Where it pulls against the goals:

- **Use as much capacity as possible.** Inspection consumes time before reuse.
  Each selection and build asks for the target answer again, which is cheaper
  than ingestion on a stale corpus or a misleading evaluation run.
- **Rebuild nothing reusable.** Different or unknown inputs block some requests.
  Different inputs describe another corpus; unknown cannot establish reuse.
  Explicit pins preserve deliberate choices. Changed ingestion identity requires
  distinct explicit builds so evaluating ingestion changes uses the requested code.
- **Simplest design that is right.** A contract command, nullable ledger evidence
  and blockers add machinery. Recipe names and declared versions omit inputs;
  adapter-only checks duplicate policy and leave build sharing unsafe. Checks
  stay in existing commands and require no selection flags.
