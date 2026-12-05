# Agent Failure Lab

**Your AI agent timed out. Did it just create two invoices?**

A dependency-free Python failure-injection lab for anyone building AI agents
that write to external systems. Learn why a timeout is not a rollback, why
operation keys must survive retries, and when a workflow must stop instead of
guessing.

No API keys. No model account. No external services. All data is synthetic.

## Run in 30 seconds

From the repository root, with Python 3.10+:

```bash
python lab.py
python -m unittest discover -s tests -v
```

For machine-readable results:

```bash
python lab.py --json
```

## What the lab demonstrates

| Experiment | Observed outcome |
| --- | --- |
| Naive retry after the destination commits | Two invoices |
| Retry with the same idempotency key after a worker restart | One invoice |
| Eight concurrent workers sharing a stable operation key | One invoice ID |
| Non-idempotent destination, reconciliation unavailable | UNKNOWN; no extra write |
| Reference lookup recovers a completed non-idempotent operation | One invoice, SUCCEEDED |

The tests additionally cover an actual subprocess exit after remote commit,
a failure before commit, payload mismatch, competing non-idempotent workers,
and ambiguous absence during reconciliation.

## Architecture

```mermaid
flowchart TD
    A[Worker] --> B[Persistent ledger]
    A --> C[Destination API simulator]
    C --> D[Separate database]
    D --> E{Response received?}
    E -->|Yes| F[Record success]
    E -->|No| G[Mark unknown]
    G --> H[Safe retry or reconcile]
```

There are two separate SQLite databases. The first records the intended
operation, canonical payload and local status. The second simulates an
external service. No transaction spans both databases. A deliberately injected
exception occurs *after* the destination commits but *before* the caller receives
its result.

The idempotent destination has a unique operation key and rejects a changed
payload for the same key. The non-idempotent variant makes no such guarantee;
the ledger permits only one initial attempt, and subsequent workers reconcile
rather than issuing another write.

## What this lab does NOT prove

- It is not a production workflow engine and does not provide a general
  exactly-once guarantee.
- The mock destination has permanent keys and immediately consistent local
  reads; actual APIs may expire keys or return stale or incomplete results.
- The non-idempotent variant assumes all writers use the same ledger, and that
  a matching external reference and payload uniquely identify the intended
  operation. An ambiguous result is not evidence that no write occurred.
- A real deployment must handle identity, tenancy, key lifetimes and scoping,
  payload semantics, leases, error classification, operational recovery,
  monitoring, and the specific destination's API contract.
- No LLM or commercial platform is exercised by these tests.

This is intentionally a minimal teaching harness. Adapt the failure scenarios
to your actual integration, never to live billing data.

## From the lab to production

An agent can decide what business action to request. Its execution layer must
make the resulting effects inspectable, recoverable and bounded.

If you are evaluating execution platforms, [Houston](https://ok-houston.com/r/ju7h9ymv)
is one platform to investigate. Use the tests here as design-review prompts,
not as a certification of Houston or any other service.

**Disclosure:** I work commercially with Houston and may receive compensation
through the link above.

## Further reading

- [AWS Well-Architected: Make mutating operations idempotent](https://docs.aws.amazon.com/wellarchitected/latest/framework/rel04-bp04.html)
- [AWS: Transactional outbox pattern](https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html)

## Contributing

Reproducible failure scenarios and focused tests are welcome. Keep the lab
dependency-free and use synthetic records only.
