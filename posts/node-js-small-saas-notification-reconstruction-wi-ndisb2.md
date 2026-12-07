# Node.js Small SaaS Notification Reconstruction With Custom Metrics Across Push and Pull

Track notification delivery failures with bounded aggregate metrics and a separate attempt history, then choose push or pull according to the evidence that must survive a worker disappearing. For a small e-commerce SaaS running Node.js, the deciding constraint is whether an on-call engineer can reconstruct a failed order notification after retries, deployment changes, and telemetry gaps have obscured the original attempt.

TL;DR: Use the dashboard to locate the failure window and the attempt history to explain individual deliveries. Compare a push API with a pull model by deliberately losing a worker and checking which observations remain. Neither transport choice, by itself, establishes that an order confirmation reached its recipient.

## What evidence survives a failed notification worker?

Start with a concrete investigation: an order confirmation has an initial attempt and two retries, but the customer reports no notification. Treat this as a proposed test case, not an observed incident. The engineer needs an internal notification identifier, an attempt identifier, an outcome, and timestamps sufficient to distinguish those attempts; a dashboard showing three failures cannot explain whether they belong to one notification or three unrelated orders.

Preserve that distinction.

Define a delivery state model before naming a metric. In this guide, an attempt is one invocation of the delivery adapter, while a notification is the logical message across attempts. Adapter acceptance is a separate state from confirmed delivery, and the application should record only the state its available evidence supports. A timeout with an unknown outcome must remain unknown until subsequent evidence resolves it; silently treating it as a confirmed failure can make a retry look harmless when the original request may already have progressed. This is a design rule for the notification service, not a claim about a particular delivery provider.

The OpenTelemetry metrics concepts distinguish aggregate measurements such as counters and histograms. That makes metrics useful for answering how many attempts failed or how attempt durations were distributed, while a reconstruction procedure still needs records that preserve the identity and sequence of individual attempts. Put notification and attempt identifiers in that record stream. Keep them out of metric dimensions.

An SLO needs the same care. Define the proposed objective around eligible notifications reaching a specified, observable state within a delivery window, with an explicit policy for unknown outcomes. Attempt failure rate is a diagnostic signal; retrying a notification twice should not silently triple the denominator of the notification delivery objective. Decide what counts before drawing the success panel.

## How should a small SaaS compare push and pull custom metrics?

For the reader considering a Prometheus alternative and a Grafana dashboard, separate three responsibilities: measurement, collection, and presentation. Prometheus documents an HTTP pull collection model; Grafana documents querying data sources for visualization; OpenTelemetry defines metric concepts and a data model. Those are different boundaries, so replacing a collector does not, on its own, define delivery success or create an attempt history. The primary documentation is listed in References.

Keep the initial comparison at the transport boundary. For a pull design, ask whether the collector can reach each live worker, what collection interval is acceptable, and how a process restart affects interpretation of its counters. For a push design, ask when the application exports, what acknowledgment actually establishes, and what happens to queued observations when the exporter or process stops. A successful telemetry export should never be used as evidence that the notification itself was delivered.

| Reconstruction concern | Pull design review | Push API design review |
| --- | --- | --- |
| Worker disappears | Determine what the last successful collection captured | Determine what the last acknowledged export captured |
| Retry creates another attempt | Preserve attempt identity outside aggregate series | Preserve attempt identity outside aggregate payloads |
| Collection becomes unavailable | Define how scrape gaps appear in the investigation | Define buffer limits and overflow behavior |
| Collector receives repeated data | Check counter reset and series identity handling | Check retry and duplicate ingestion semantics |
| Dashboard goes quiet | Distinguish missing collection from no failures | Distinguish missing export from no failures |

These are acceptance questions, not guarantees of either model. The trade-off is collection reachability versus export buffering responsibility; changing transport moves that work rather than eliminating it.

Pull's limitation is the evidence available between successful collections; push's limitation is the evidence retained before an acknowledged export. Neither should be assumed to preserve an unsent observation across process termination. The implementation must demonstrate its retention behavior, and the reconstruction record stream needs its own durability contract.

For a capacity worksheet, suppose the proposed schema allows 4 notification classes, 3 channels, and 5 outcome values. That permits 60 combinations before adding worker identity or deployment dimensions. This is an illustrative budget, not a measured workload. Count the actual series produced by the chosen instruments, including any additional dimensions and histogram expansion, then size retention and query capacity against that result. A unique order identifier makes this budget depend on business volume, which is a poor default for a small team's operational dashboard.

The deciding operational cost is often the investigation the system leaves behind: someone must explain missing intervals, counter restarts, and exporter backlogs while the notification service is still running. Put that ownership in the roadmap beside the dashboard work.

## Implement a bounded measurement boundary

Start with one boundary immediately after the delivery adapter resolves an attempt. Emit a bounded classification for aggregate measurements and append the detailed state transition to the reconstruction record stream. Specify record durability separately: an in-memory record queue is not a durable attempt history, and a metric counter cannot substitute for the history when that queue is lost.

The following Go example illustrates a classification contract for a companion collector or an equivalent boundary in the Node.js service. It does not implement export or persistence. Its purpose is to make the cardinality decision reviewable before either transport is connected. Inputs are already classified application states; unrecognized values collapse to `other` instead of becoming new metric dimensions.

```go
package notificationmetrics

type Labels struct {
    Class   string
    Channel string
    Outcome string
}

func oneOf(value string, allowed ...string) string {
    for _, candidate := range allowed {
        if value == candidate {
            return value
        }
    }
    return "other"
}

func AttemptLabels(class, channel, outcome string) Labels {
    return Labels{
        Class: oneOf(class, "order_confirmation",
            "shipment_update", "delivery_exception"),
        Channel: oneOf(channel, "email", "sms"),
        Outcome: oneOf(outcome, "accepted", "rejected",
            "timeout", "unknown"),
    }
}
```

Including `other`, this contract permits the 4 by 3 by 5 combinations used in the worksheet. It deliberately excludes recipient addresses, order identifiers, exception text, and adapter response bodies. Store the minimum necessary reconstruction fields under an access and retention policy appropriate to the service; copying a raw delivery payload into telemetry is not a prerequisite for connecting attempts.

Don't hide collection health behind the delivery chart.

Give the operator a separate view of collection freshness and telemetry loss, using signals supported by the selected implementation. A quiet failure panel should be treated as inconclusive while collection freshness is unknown. This is also why the deployment identity belongs in reconstruction records even when the metric schema avoids a separate series for every release: the incident still needs a way to align an observed change with a rollout.

## Verify reconstruction before accepting the dashboard

Use a controlled notification fixture with one initial attempt and two retries. Mark all identifiers as test data. Confirm that the attempt history contains three distinct attempts linked to one logical notification, and that the dashboard's attempt count agrees with the fixture after the documented collection delay. Check the notification SLO calculation separately. It should follow the declared terminal-state and eligibility policy rather than deriving delivery success from the count of adapter invocations.

Then interrupt collection. Stop the worker before the next collection opportunity, restart it, and repeat while the collector is unavailable. For each case, write down the last retained observation, the missing interval, any duplicate observations, and whether the attempt sequence can still be reconstructed. Test the actual buffering and retry configuration; a diagram cannot establish what survives process termination. If evidence is absent, the investigation should say so.

Require a result.

Also feed the classifier an unexpected outcome and confirm that it becomes `other`; then check that the record stream retains enough detail to investigate the classification without expanding metric dimensions. Review representative query windows during deployment and restart tests. A panel that looks correct only when every process remains alive is a weak acceptance criterion for incident reconstruction.

The buy-versus-build discussion belongs here, after the evidence requirements are explicit.

| Operating choice | Evidence required before approval | Responsibility retained by the team |
| --- | --- | --- |
| Buy a managed collection service | Demonstrated acknowledgment, retention, query, and export behavior | Delivery semantics, privacy boundaries, and reconstruction tests |
| Build and operate collection | Demonstrated capacity, retention, recovery, and gap visibility | Collector upgrades, storage recovery, and on-call procedures |
| Keep a small internal dashboard | Demonstrated freshness and links to the retained attempt history | Query correctness and a usable investigation workflow |

The table is a procurement and staffing checklist, not a product ranking. Buying collection transfers some operating work but leaves the team accountable for delivery semantics; building collection adds recovery and upgrade work to an already limited on-call rotation. Portability matters when the team can preserve its measurement definitions and reconstruct an incident after changing the collection backend. An export button alone doesn't prove that outcome.

## Roll back collection without losing the investigation

Deploy the new collection path to a limited cohort and define the conditions for expansion before rollout: bounded dimensions, visible collection gaps, acceptable resource use under the team's capacity budget, and a successful reconstruction exercise. If running both paths during evaluation, keep their results distinguishable so the dashboard does not count the same attempt twice. Choose the cohort and resource thresholds from the service's own workload rather than borrowing a universal percentage.

Rollback should restore the prior collector configuration while preserving the attempt identifiers and state definitions needed to compare the same notification across the change. Retain the evaluation window's records for the agreed investigation period. Verify collection freshness after rollback, and document any interval whose measurements cannot be reconciled.

Accept push or pull when the team can explain what evidence survives a lost worker and can investigate a failed notification within its stated operational objective. Until then, a more attractive dashboard is unfinished operational work.

## References

- OpenTelemetry metrics concepts: https://opentelemetry.io/docs/concepts/signals/metrics/
- OpenTelemetry metrics data model: https://opentelemetry.io/docs/specs/otel/metrics/data-model/
- Prometheus overview and collection architecture: https://prometheus.io/docs/introduction/overview/
- Grafana data source concepts: https://grafana.com/docs/grafana/latest/datasources/
