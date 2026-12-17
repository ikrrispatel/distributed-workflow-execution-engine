# Local multi-process PostgreSQL evidence

Environment: PostgreSQL 17.12 on Apple arm64, disposable port 55432; Go 1.27.5; project binaries built from this repository. Docker Desktop/Engine was unavailable, so this is a process-level local run rather than Docker Compose evidence.

Topology: one `workflowd` API process, two independent `wfscheduler` processes, and two independent `wfworker` processes. The workflow used four `sleep` branches and an `echo` fan-in task. Worker-a was terminated shortly after submission with a one-second lease and a three-attempt retry budget.

Workflow ID: `multi-process-recovery-2`.

Final database evidence:

```text
workflow state: succeeded
tasks a,b,c,d,join: succeeded
worker-a attempts: 3
worker-b attempts: 5
events: workflow.created, four task.ready, four initial task.claimed,
        one task.succeeded, three task.retry_scheduled,
        three reassigned task.claimed, three task.succeeded,
        task.ready(join), task.claimed(join), task.succeeded(join),
        workflow.completed
```

The result demonstrates actual separate-process worker coordination, lease expiry/retry scheduling after termination, fan-in dependency activation, and durable completion. It does not demonstrate Docker container isolation, network partition behavior, or PostgreSQL failover. The database and processes were project-specific disposable resources and were stopped after validation.
