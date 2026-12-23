# Writing reference docs

[Way of working](way-of-working.md) decides where a fact goes. This file covers how reference docs, READMEs, agent rules and runbooks read.

**A doc states what is true at HEAD, once, as briefly as possible.** History belongs in the PR and git log, reasons in an ADR, and detail in the code. A reference doc only describes ([Diátaxis](https://diataxis.fr/reference/)).

## Rules

1. **Describe current behaviour, not change.** Write as if the behaviour had always been this way ([Google: timeless documentation](https://developers.google.com/style/timeless-documentation)).
2. **No time words.** Describe behavior without narrating a transition from another implementation.
3. **No ticket, PR or issue references.** They belong in the PR and the commit. Linking an ADR is fine.
4. **No volatile numbers:** schema and format versions, counts, dates, test totals, measured latencies, or defaults that will move. Describe the behaviour and point at where the value lives. Values people type or match on are part of the interface, so state them: flags, exit codes, API fields and file names.
5. **Link to code; don't restate it.** Say what the code can't: meaning, invariants, units, failure behaviour. Leave out field-by-field lists, timer values and constants.
6. **One home per fact.** Before adding a fact, search for it. If it already lives somewhere, link to it rather than repeating it, because copies drift apart.
7. **Reasons live in ADRs, steps in runbooks.** A reference doc says what happens. Why it was chosen is a decision; how to validate it is a runbook.
8. **Edit in place.** Update the doc in the same change as the behaviour, by rewriting the existing sentence.
9. **Be terse and unhedged.** Cut intros, recaps, hedges and qualifiers where the behaviour is certain. Put the answer in the first sentence.
10. **Runbooks are steps.** Use numbered steps, each with the exact command and the expected result.
11. **`AGENTS.md` holds rules only.** Write each rule as a line an agent can't infer from the code, plus required-reading pointers. Test each line: would removing it cause a mistake? If not, cut it.

## Before you finish

Inspect added Markdown lines in `git diff origin/main -U0 -- '*.md'` for temporal narration, ticket references and volatile numbers. Reread each changed paragraph as someone who has never seen the PR.

## ADRs

- **Record only explicit, settled design decisions.** Leave out experiments, eval outcomes and capacity posture.
- **Give each ADR a status, context, decision and consequences.** Write a one-line status in the house style.
- **Include a "How this serves cobox's goals" section in each new ADR.** Name the [goals](../../AGENTS.md#goals) the decision advances, where it pulls against any of them, and why that trade is accepted.
- **No run metrics, environment-variable names, default counts, version numbers, or ticket and PR references.**
- **When a design is in flux, record only the parts that are settled.**
