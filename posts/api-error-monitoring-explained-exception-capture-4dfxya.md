# API Error Monitoring Explained (Exception Capture, Search, and Groups Without Tracing)

The notification delivery SLO page fires. In the proposed on-call view, the responder sees failed deliveries by processing region, the owning service, a searchable exception group, and the release associated with that group. An exception total alone would leave the expensive question unanswered: which workload is consuming the notification service's delivery budget and its error-monitoring capacity?

Short answer: for a US/EU developer-tools startup that needs API exception capture, search, and group resolution, use a deliberately small error record and account for delivery outcomes separately from exception events. Attribute retained event volume to an owner and region, preserve enough exception detail to investigate a group, and page against the delivery SLO. Session replay and distributed tracing are outside this design's requirements.

Count the work.

A retry can generate another exception without representing another notification, so an event counter cannot serve simultaneously as a delivery-success denominator and a cost-allocation ledger. That distinction drives the capture policy, the group lifecycle, and the choice between operating a small service and buying that capability.

## What should have fired before the delivery page?

Work backward from that page. Define the delivery SLI first: the proportion of eligible notifications delivered within the service's chosen deadline. Specify when eligibility begins, how a terminal failure is counted, and how pending notifications age into missed deadlines; otherwise a queue can accumulate work while an exception-based dashboard still looks tolerable. The deadline and objective are service decisions, not numbers an error tracker can supply.

The earlier signal should describe the workload approaching that deadline, with the responsible owner and region available for investigation. For this design, use an aging-work warning and a delivery error-budget alert, while keeping exception groups as diagnostic evidence. A warning deserves a page only when the responder has a concrete action, such as stopping a bad release or restoring worker capacity, and the remaining delivery time makes that intervention useful.

An exception is evidence.

Suppose a synthetic test notification is attempted 3 times and delivered on its final attempt. The test should produce 3 attempt outcomes, 2 exception events, and 1 successfully delivered notification. Those are fixture expectations, not production measurements. If a cost report calls those exceptions two failed customer deliveries, it has already assigned the wrong meaning to its data. Conversely, a permanently failed delivery needs an explicit outcome even if the failure path returns a structured result instead of throwing an exception.

The metrics concepts in the first reference distinguish measurements, aggregation, and time series. Apply that distinction here: aggregate delivery and attempt outcomes for the operational signal, then retain exception records for the questions that need individual evidence. Do not require a trace to connect them; a bounded set of shared service, owner, region, and failure-class fields can support this workflow.

## Attribute capture before debating storage

For this notification service, the useful accounting unit is accepted monitoring work by owner and processing region. Record accepted events and serialized bytes at the collector boundary, and distinguish those from retained events, searchable bytes, and rejected submissions. These are proposed accounting counters. They expose different capacity pressures, and none should be presented as an invoice unless the actual contract uses that unit.

Keep the dimensions bounded.

Region and an allowlisted owner identifier belong in the aggregate accounting view; notification IDs, recipient addresses, and raw exception messages do not. Put a random diagnostic identifier in the event record when correlation needs one, subject to the retention policy. Searchable exception detail can be useful without copying the notification payload.

A planning example makes the constraint visible: at an assumed 10 accepted exception events per second, the collector sees 864,000 events per day. If the assumed serialized record is 2,000 bytes, that is 1.728 billion bytes per day before indexing, replication, or other storage overhead. These are sizing inputs, not measured performance or quoted prices. Validate record size against representative sanitized exceptions before using the calculation to approve capacity. A short message on a dashboard says little about the stack and metadata stored behind it.

Retention is a trade-off. Keeping individual events longer makes historical searches possible, but increases the retained dataset; keeping group summaries after events expire preserves lifecycle context while giving up the ability to inspect those expired events. Write down that boundary in the evaluation criteria.

The US/EU requirement also needs a precise meaning. Processing region, storage region, and the location of an engineer running a search are separate fields in the decision. If regional separation is required, test capture, search, exports, and deletion within that boundary. A region label on an event is an attribution field, not proof of where it was stored.

## Change the instrumentation at the failure boundary

Capture an exception where the delivery worker can attach the stable failure class, owner, region, release, and sanitized stack. The following Go example defines the event contract and grouping input; it intentionally leaves transport and storage behind an interface. It is a minimal capture boundary, not a complete monitoring service.

```go
package notification

import (
    "context"
    "errors"
    "strings"
)

type Event struct {
    Owner       string
    Region      string
    Release     string
    FailureKind string
    GroupKey    string
    SafeStack   string
}

type Sink interface {
    Capture(context.Context, Event) error
}

func CaptureFailure(
    ctx context.Context, sink Sink, owner, region, release,
    kind, safeStack string,
) error {
    // These values are controlled identifiers, never raw error messages.
    for _, value := range []string{owner, region, kind} {
        if value == "" || strings.Contains(value, "|") {
            return errors.New("invalid failure classification")
        }
    }
    return sink.Capture(ctx, Event{
        Owner: owner, Region: region, Release: release,
        FailureKind: kind, SafeStack: safeStack,
        GroupKey: "v1|notification|" + owner + "|" + kind,
    })
}
```

Here the grouping policy treats the same failure class for one owner as a single issue across processing regions and releases. Region remains searchable, so responders can determine whether the failure is local; release remains searchable, so a deployment doesn't automatically split an existing issue into another group. Include region in the group key only if region-specific ownership or remediation justifies separate lifecycles. That choice changes group counts and triage work, so test it explicitly.

This coarse key has a deliberate weakness: two defects with the same failure class can merge. An allowlisted classification scheme and representative stack samples must demonstrate that the class identifies a useful remediation unit. If it cannot, introduce a reviewed, stable discriminator and version the grouping policy. Never use recipient addresses or the full dynamic message as that discriminator. The second reference explains fingerprint-based grouping mechanics; this example defines its own simpler contract and does not claim compatibility with a particular implementation.

The caller must handle the returned capture error. Set a bounded capture deadline, account for rejected submissions, and ensure a monitoring submission cannot cause the delivery worker to retry a successfully completed notification. If buffering is introduced, specify its capacity and overflow behavior. A failed collector must not create an unbounded second queue alongside the delivery queue.

## How should startup API error monitoring capture exceptions and resolve groups?

A useful search path starts from owner and region, narrows to failure class and release, and opens the matching group with representative sanitized events. Resolution is a workflow state: it records a triage decision. It should not rewrite delivery outcomes or delete the evidence supporting the incident. Require an explicit policy for recurrence after resolution, including what happens when a delayed event arrives from an older release.

Use a synthetic fixture containing two owners, two processing regions, repeated attempts, and a deployment boundary. Verify that repeated attempts remain visible without inflating distinct delivery failures, that the intended group spans releases, and that searches return the expected records after a resolution and recurrence. Test a rejected capture too. Otherwise the acceptance test only proves the happy path can draw an issue list.

The buy-versus-build comparison should price responsibility in the roadmap as well as infrastructure in a spreadsheet:

| Decision area | Buy the capability: verify | Build the capability: budget for |
| --- | --- | --- |
| Cost attribution | Exportable usage by the required owner and region | Collector accounting and reconciliation with retained data |
| Search and grouping | Search fields, grouping control, and recurrence semantics | Index maintenance, grouping changes, and lifecycle state |
| On-call load | Documented delivery guarantees and capture limits | Ingestion failures, bounded queues, recovery, and upgrades |
| Regional requirements | Actual data paths and enforceable boundaries | Separate regional operations and tested access controls |
| Exit cost | Usable event and group-state exports | A stable schema and a maintained export path |

Neither column is a recommendation.

Compare a concrete service boundary against the team's available operating capacity. A small ingestion endpoint doesn't finish the build: search, resolution state, retention enforcement, and recovery still need owners. Equally, buying capture doesn't remove responsibility for the delivery SLI or the correctness of the attribution fields.

## The threshold has an operating cost

Close the loop with the page. Set the paging rule from the delivery objective and the time available to intervene; use the exception group to explain what changed. Review expected behavior with synthetic bursts, low traffic, capture rejection, and an old-release recurrence before deployment. Adjust the rule when those tests reveal that it counts attempts as lost deliveries or treats missing telemetry as health.

A threshold that pages for every retry can consume responder attention without identifying a missed delivery objective. Raising it blindly can hide a small owner's complete delivery failure beneath another owner's healthy volume. Review attribution at the level where an owner can act, and evaluate low-volume behavior explicitly. False positives have a cost even when no extra event is retained.

The durable decision rule is to fund searchable, resolvable exception evidence alongside an independently defined delivery signal, with enough usage accounting to explain who generated the monitoring workload. Choose the operating model only after that contract survives the failure tests.

## References

1. OpenTelemetry, metrics signal concepts: https://opentelemetry.io/docs/concepts/signals/metrics/
2. Sentry, event grouping and fingerprint mechanics: https://docs.sentry.io/concepts/data-management/event-grouping/

These references support the metrics and fingerprint concepts. The schema, grouping policy, and lifecycle acceptance criteria above are proposed design choices.

## Further reading

- https://opentelemetry.io/docs/concepts/signals/metrics/
- https://docs.sentry.io/concepts/data-management/event-grouping/
