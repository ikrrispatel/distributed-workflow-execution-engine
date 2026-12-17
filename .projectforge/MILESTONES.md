# Engineering milestone plan

Complete this plan after scope classification and before implementation. Mark
each row `not_applicable`, `planned`, `in_progress`, `validated`, `committed`,
or `blocked`. Select only milestones justified by this project's actual scope;
do not create work to fill a contribution target.

| ID | Milestone | Applicability rationale | Validation command/evidence | Commit | Status | Commit rationale |
|---|---|---|---|---|---|---|
| M01 | Architecture and specification | | | | planned |
| M02 | Core data structures | | | | not_applicable |
| M03 | Domain models and invariants | | | | not_applicable |
| M04 | Algorithms and analytical methods | | | | not_applicable |
| M05 | Core implementation | | | | planned |
| M06 | Persistence and migrations | | | | not_applicable |
| M07 | API contracts and schemas | | | | not_applicable |
| M08 | External integrations | | | | not_applicable |
| M09 | Error handling and observability | | | | planned |
| M10 | Security controls and threat remediation | | | | planned |
| M11 | Unit testing | | | | planned |
| M12 | Integration testing | | | | not_applicable |
| M13 | Property-based testing | | | | not_applicable |
| M14 | Failure recovery and idempotency | | | | not_applicable |
| M15 | Performance optimization | | | | not_applicable |
| M16 | Reproducible benchmarking | | | | not_applicable |
| M17 | Frontend functionality | | | | not_applicable |
| M18 | Accessibility and browser validation | | | | not_applicable |
| M19 | Documentation and architecture guide | | | | planned |
| M20 | CI/CD and release automation | | | | planned |
| M21 | Independent review remediation | | | | planned |
| M22 | Release preparation and publication evidence | | | | planned |

## Commit contract

Each terminal row must name one coherent commit and link to focused test,
security, benchmark, review, or documentation evidence. A commit may cover
multiple rows only when the changes are inseparable and independently
explainable; record `shared: ...` or `inseparable: ...` in the final column.
Never split trivial edits, create empty commits, backdate work, or commit a
milestone whose required validation is absent.

## Session handoff

Update `.projectforge/STATUS.md` after each committed milestone with the phase,
validation result, commit, remaining blockers, and next milestone. Update
`.projectforge/DECISIONS.md` when the milestone changes architecture, scope,
dependencies, or risk.
