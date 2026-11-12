# Evaluation — Map

`evaluate_run` reads the terminal snapshot and its committed evidence from
`runtime.inspect`. Built-in predicates read status, canonical JSON output,
node invocation status, or paired tool intent and success within one attempt.
Custom predicates receive the same immutable `StoredRun`.

Model judges receive a copied, read-only mapping of caller-selected evidence.
The judge call has a cooperative timeout. The feature validates the response
schema and checks each evidence reference against the request before reporting
the assessment. The evaluation feature has no store write capability.

`evaluate_suite` takes a runtime through its `run` and `inspect` methods. It
executes cases sequentially, with a fresh run ID and an isolated fixture per
case. A committed execution failure is still inspectable and can pass its
case. Other runtime and evaluator errors propagate and abort the suite.
`compare_suites` matches case and check names across two reports and flags
pass-to-fail changes and decreases in judge scores.

[Decision record](../../../../__Docs__/adr/0007-read-only-evaluation.md) ·
[Verification](Traces.md)
