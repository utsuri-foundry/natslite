# Architecture decisions

Create a numbered decision record for a durable choice with meaningful
alternatives or reversal cost, including dependencies, frameworks, providers,
data formats, compatibility policy, security boundaries, and major tooling.

Use filenames such as `0001-short-decision-title.md` and this structure:

```markdown
# 0001: Decision title

Status: proposed | accepted | superseded, YYYY-MM-DD

## Context

What problem, constraints, evidence, and forces require a decision?

## Decision

What is being chosen, what boundary owns it, and what remains unchanged?

## Alternatives considered

What credible alternatives were evaluated and why were they rejected?

## Consequences

What improves, what costs or risks are accepted, and what must be monitored?

## Verification and lifecycle

Which checks prove the decision, who owns updates, and how can it be replaced
or removed?
```

Dependency and framework decisions also record licence, active maintenance,
the locked transitive graph, advisory monitoring, resource cost, compatibility
floor, update policy, data portability, and removal strategy.

Never edit an accepted decision to pretend history was different. Add a new
record that supersedes it and link both directions.
