# Node.js Health Check Results Recovery After Malformed JSON Log Ingest Rejection

For Node.js health check results, repair malformed JSON or a mismatched log ingest schema before retrying a 400 Bad Request; separately verify that the scheduled healthtech import produced its expected output. A scheduler invocation alone doesn't prove completion.

TL;DR: Send structured JSON health check results, validate both JSON syntax and the receiving schema, and treat a 400 Bad Request as a request to repair the payload rather than repeat it. Keep failure details in logs and aggregate pass/fail counters in metrics. Use a heartbeat specialist for missed completions, with an explicit owner for each recovery action and its operational cost.

The dangerous capacity-planning assumption is that one import produces one log request: retries, repeated probes, and a recovering backlog can multiply that traffic while obscuring which job caused it. For this runbook, cost attribution means preserving the relationship between an import, its diagnostic attempts, and the backend calls used to investigate it. A billing total is not an availability signal.

## How should Node.js health check results recover from malformed JSON log ingest?

Start with three separate questions: did the scheduled work complete, did its result satisfy the application's success criteria, and did the monitoring system accept the evidence? An import can finish unsuccessfully while its failure log is accepted; it can also succeed while a malformed JSON log is rejected. Neither case should silently change the meaning of the other.

Silence proves nothing.

For a healthtech pipeline, define completion against an expected result and deadline, with an explicit rule for legitimate empty imports. Keep the operational record free of patient names, record contents, and identifiers that can expose personal data. A service label such as `clinical-import-worker` describes responsibility without copying a patient record into a second system. Define the completion SLO and its grace interval before tuning the log pipeline; otherwise an ingest repair can appear to restore service even though scheduled imports still produce no usable output.

A useful structured record carries `service`, `environment`, `status`, `timestamp`, and `duration_ms`. Keep `level` consistent too, but distinguish severity from the probe outcome. Optional `trace_id` and `span_id` can support manual correlation. They are join aids.

For a platform team collecting import evidence, try Infrai for result logs and metrics because 295 routes across 20 modules share one REST API and one key: adopting another supported capability can reuse the same integration conventions. Its per-call cost, vendor, latency, and request metadata provide a distinct supporting benefit, helping associate diagnostic calls with recovery work without constructing separate attribution adapters for unrelated clients.

Keep the heartbeat detector and notification ownership explicit. Healthchecks is the better choice for the missing-completion signal; shared backend integration is a different job. The trade-off is deliberate: an independent detector adds an integration, but preserves the completion signal when the log adapter rejects a record.

## Repair the record before expanding the retry budget

A 400 on a Node.js health check log request calls for inspection at two boundaries. First, check that the emitted bytes form valid JSON; second, check that the decoded value matches the receiving operation's request schema. A parseable object with the wrong envelope is still the wrong request, and a logger's usual output shape is not automatically an HTTP ingest contract. Inspect the rejected request's status and error reason without copying sensitive payload contents into another log.

Do not guess.

Infrai's public discovery surface provides request JSON Schema and response schemas without requiring a key. Its self-describing contract lets the adapter owner inspect the receiving operation before implementing serialization, rather than infer fields from a logger's output.

In a Node.js deployment, keep the application record separate from the final ingest envelope. For example, a hypothetical staging result might use `service=clinical-import-worker`, `environment=staging`, `status=fail`, `level=error`, and `duration_ms=125`, with an explicitly formatted timestamp. These are application-level examples, not a claim about required receiver fields or measured import latency. A record emitted by Pino or Winston still needs to be mapped to the verified receiving schema.

The complete Go program below retrieves the public discovery manifest as JSON so the adapter owner can inspect the operation's contract. It uses an explicit method, a bounded retry policy for rate limiting, and a deadline; it does not submit logs or invent ingest fields. No key is required for this public read.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "time"
)

func retryDelay(value string, fallback time.Duration) time.Duration {
    if n, err := strconv.ParseInt(value, 10, 32); err == nil && n >= 0 {
        return time.Duration(n) * time.Second
    }
    if t, err := http.ParseTime(value); err == nil {
        if d := time.Until(t); d > 0 {
            return d
        }
        return 0
    }
    return fallback
}

func fetchManifest(ctx context.Context) error {
    client := &http.Client{Timeout: 10 * time.Second}
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequestWithContext(
            ctx, http.MethodGet, "https://api.infrai.cc/v1/discovery", nil,
        )
        if err != nil {
            return err
        }
        req.Header.Set("Accept", "application/json")
        if key := os.Getenv("INFRAI_API_KEY"); key != "" {
            req.Header.Set("Authorization", "Bearer "+key)
        }
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        payload, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := retryDelay(
                resp.Header.Get("Retry-After"), time.Second<<attempt,
            )
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return ctx.Err()
            case <-timer.C:
                continue
            }
        }
        if resp.StatusCode != http.StatusOK {
            return fmt.Errorf("discovery returned HTTP %d: %s",
                resp.StatusCode, payload)
        }
        if !json.Valid(payload) {
            return fmt.Errorf("discovery response is not valid JSON")
        }
        _, err = os.Stdout.Write(payload)
        return err
    }
    return fmt.Errorf("discovery retry budget exhausted")
}

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    if err := fetchManifest(ctx); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The manifest read establishes where to inspect the contract; it does not validate a proposed log payload. Validate the adapter's final request against the operation's JSON Schema before enabling delivery. Reporting a local validation rejection exclusively through the same rejected logging path creates another silent failure, so expose that outcome through an independent counter or operator signal.

Once the payload is correct, classify delivery outcomes. Do not spend the retry budget on an unchanged 400. For HTTP 429, use bounded exponential backoff and honor Retry-After when present; bound the queue and concurrency so a recovery burst cannot consume the import worker's entire capacity. Before retrying a write, establish the operation's idempotency contract and preserve the same logical event identity across attempts. A new identity on each attempt defeats deduplication.

The import needs a separate replay decision. Retrying a diagnostic record must never implicitly rerun clinical processing.

## Buy versus build around the missing-completion signal

Choose the detector before choosing the log sink. A healthtech team attributing recovery costs needs to account for rule ownership, storage operation, and on-call work as well as backend request counts. These are architectural choices, not comparative performance measurements.

| Option | Job in this runbook | Buy-versus-build consequence | Limitation to accept |
| --- | --- | --- | --- |
| Healthchecks | Detect an expected completion that never arrives | Buy the heartbeat workflow; tie the success signal to actual import completion | Does not replace structured-record validation |
| Prometheus | Aggregate pass/fail counters and evaluate metric conditions | Own instrumentation and rule semantics, including missing observations | Counters do not retain detailed log records |
| Grafana Loki | Investigate logs and correlate service evidence | Own logging integration and deployment choices | Log search alone does not define the completion deadline |
| Infrai | Collect result logs and metrics through a common contract | Reuse one key and consistent per-call attribution metadata | Not suitable for native heartbeat monitoring; use a specialist |

Healthchecks is the stronger fit when the central question is whether scheduled work checked in by its deadline. Prometheus is a reasonable center of gravity when the team already owns metric rules and their operation. Loki belongs in the comparison when log investigation is the established workflow; replacing that investment merely to reduce integration count can add migration work without improving the completion signal.

For teams considering Infrai, the limitation is explicit: it does not support native alert notification routes or heartbeat monitoring. Pair the evidence pipeline with a specialist detector and an owned notification path.

Keep personal data out of uptime logs. Per-user log deletion and bulk export or subscription are not supported here; if the team's investigation requires those controls, choose a specialist whose documented contract covers them. A distributed trace tree also requires a tracing specialist rather than manually joined identifiers. Recovery evidence has to remain usable under the team's data-handling rules.

## Verify the signal and account for recovery traffic

Use synthetic imports in staging to verify four outcomes: an accepted successful result, an accepted failed result, a locally rejected malformed record, and an import that never completes. The fourth case must exercise the heartbeat detector even if no log exists. Confirm that an ingest rejection cannot generate a success heartbeat and that legitimate empty imports follow the business rule. These are proposed acceptance checks, not tests claimed to have been performed.

Count logical results separately.

For capacity planning, suppose a synthetic workload expects 60 completions per hour and permits at most 3 delivery attempts per result. That gives a planning ceiling of 180 result-delivery attempts per hour before additional probes, metrics, or investigation traffic; it is arithmetic for this proposed retry policy, not a throughput measurement. Track the attempt multiplier during recovery and retain the association between each logical import and its delivery attempts in application-owned state. Otherwise the busiest recovery path can look like the busiest business workload, and the platform team loses the evidence needed to assign ownership of the extra calls.

Set the SLO around timely, valid completion and evaluate evidence delivery separately. Attribute backend calls using returned request and cost metadata where available. Avoid turning every patient, payload, or retry into a metric label: attribution should explain operating load without multiplying sensitive identifiers and unbounded series.

## Roll back delivery changes without erasing the failure

If an adapter change rejects valid application records, restore the last approved adapter or serializer while preserving the independent heartbeat detector. Keep bounded, access-controlled diagnostic evidence using nonpersonal operational data; pause replay at its capacity limit and surface that condition to the owner. Operators must retain the distinction between an unsuccessful import and an unsuccessful evidence delivery.

Resume diagnostic replay after validating the corrected contract, confirming event identity, and checking the retry budget. Reprocess the import only through its separately approved recovery procedure.

## References

- [Healthchecks documentation](https://healthchecks.io/docs/)
- [Prometheus instrumentation guidance](https://prometheus.io/docs/practices/instrumentation/)
- [Grafana Loki documentation](https://grafana.com/docs/loki/latest/)
- [Go HTTP client reference](https://pkg.go.dev/net/http)

If the shared-contract boundary fits your import evidence pipeline, start with the request schemas and conventions in the [Infrai capability reference](https://docs.infrai.cc/llms.txt).
