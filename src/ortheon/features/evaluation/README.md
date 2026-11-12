# Evaluation

Status — Implemented.\
Owner — Ortheon maintainers.

Evaluate a terminal run from `runtime.inspect(run_id)`. The SDK report ties
each result to that run's committed revision. The engine's preconditions and
postconditions still determine whether a node can complete.

```python
from ortheon import NodeStatus, evaluate_run, expect_node_status, expect_output

report = await evaluate_run(
    await runtime.inspect(run_id),
    [expect_output(42), expect_node_status("multiply", NodeStatus.COMPLETED)],
)
assert report.passed
```

- `expect_status` checks the committed run status.
- `expect_output` matches canonical JSON. `true`, `1`, and `1.0` are distinct,
  and an expected `None` requires a committed JSON `null`.
- `expect_node_status` uses the exact invocation ID. For a loop, use an ID
  such as `review#2` for its second invocation.
- `expect_tool_success` requires a committed receipt paired with intent. Use
  `node_id` to restrict it to a specific invocation. The receipt can survive
  a later workflow failure.
- `RunCheck(name, predicate)` accepts a short, synchronous function that reads
  `StoredRun` and returns `bool`.

## Model judges

Add a `ModelJudge` to the checks for a run you choose to evaluate. Provide a
rubric and version, a score threshold, a deadline in seconds, a short synchronous
function that selects evidence, and an async adapter. The selector maps evidence
IDs to the text the adapter is allowed to receive. Increment the rubric version
when its criteria change.

```python
from ortheon import JudgeRequest, ModelJudge


async def scripted_assessor(request: JudgeRequest) -> object:
    return {"score": 0.9, "uncertainty": 0.1, "evidence_ids": ["output"]}


judge = ModelJudge(
    name="answer_quality",
    rubric="Score whether the answer is clear and complete.",
    rubric_version="1",
    select_evidence=lambda run: {"output": (run.snapshot.output_json or b"").decode()},
    assess=scripted_assessor,
    minimum_score=0.8,
    timeout=5,
)
```

Replace the scripted assessor with an adapter that sends `request.rubric` and
`request.evidence` to the evaluator you configure. Validate the provider's
transport response in the adapter and return the decoded response object. The
SDK validates the score, uncertainty, and evidence IDs. Scores and uncertainty
range from 0 to 1. A score at or above the threshold passes. Reports include
the cited IDs and omit excerpt text. Callers own sampling, credentials,
provider limits, and report retention.

## Offline regressions

Define `EvaluationCase(name, input, checks)` fixtures and call
`evaluate_suite(runtime, workflow, cases)` for each workflow variant. Use a
status check to assert an expected committed failure. The suite stops on
admission, persistence, or evaluator errors and propagates cancellation.

`compare_suites(baseline, candidate)` matches cases and checks by name. Reuse
the same fixtures and assertions, including judge rubric versions and
thresholds. The comparison returns pass-to-fail changes and judge score drops.
For a CI gate, fail the calling program if `candidate.passed` is false or the
comparison reports a regression. [Runnable example](../../../../examples/evaluate_workflow.py)

[Map](Map.md) · [Traces](Traces.md) · [Runtime contract](../../../../__Docs__/runtime-contract.md#13-evaluation)
