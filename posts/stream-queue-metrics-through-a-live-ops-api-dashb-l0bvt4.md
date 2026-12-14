# Stream Queue Metrics Through a Live Ops API Dashboard (3 Polling Trade-offs)

Short answer: stream a bounded, append-only event feed to the live operations dashboard, then use polling only for reconciliation and recovery. In customer support, typing indicators and read receipts are useful signals, but they are not authoritative business records. The dashboard should consume scoped telemetry with sequence numbers while the chat service remains authoritative.

That distinction matters during an incident. The page fires because a queue appears quiet, an agent says a customer is waiting, and three wallboards disagree. The visible symptom is a dashboard problem. The earlier signal is usually a missing event, an expired client token, or a stream that was never reconciled after reconnect. The on-call should see stream age, sequence gaps, rejected events, and stale viewers before the display looks wrong.

The cursor is the contract.

## What should fire before the dashboard looks wrong?

I would alert on the telemetry path, not on a screenshot of the dashboard. A useful first policy is a 10-second freshness target for operational display data, with a separate target for the underlying chat state. Those are different promises. Collapsing them produces noisy pages and false confidence.

A typing event is an observation with a short lifetime. A read receipt needs a conversation identifier, actor, message boundary, and authorization decision, but it still should not grant the dashboard permission to fetch conversation content. The wallboard token should identify its tenant and named queue scope; the server must enforce that scope for every event.

The feed needs an explicit envelope.

```go
type MetricEvent struct {
    Sequence uint64            `json:"sequence"`
    Kind     string            `json:"kind"`
    Tenant   string            `json:"tenant"`
    Queue    string            `json:"queue"`
    At       time.Time         `json:"at"`
    Expires  *time.Time        `json:"expires,omitempty"`
    Attrs    map[string]string `json:"attrs,omitempty"`
}

func acceptable(e MetricEvent, tenant string) bool {
    if e.Tenant != tenant || e.Sequence == 0 || e.Kind == "" {
        return false
    }
    return e.Kind == "typing_started" ||
        e.Kind == "typing_stopped" ||
        e.Kind == "read_receipt"
}
```

The sequence is for ordering and gap detection, not for pretending delivery is exactly once. A viewer that receives sequence 81 after 79 should mark 80 missing and request a bounded replay or snapshot. It should not silently sort the two events and continue. For ephemeral typing data, recovery may discard an expired observation; for read receipts, it should return the current permitted state.

That is deliberately boring.

## Is streaming better than polling for live support operations?

Usually, for the display path. A stream avoids making every dashboard ask the same question on a fixed interval when nothing changed, and it makes freshness measurable from the event timestamp. Polling remains valuable as a repair tool because it is easy to bound, test, and use after a browser, proxy, or mobile connection has been idle too long.

The choice is a division of responsibility:

1. The chat service emits a tenant-scoped observation after accepting a valid state change.
2. The telemetry broker assigns a monotonic sequence within the dashboard scope.
3. The dashboard subscribes with a short-lived, read-only token and records the last applied sequence.
4. On reconnect, it requests events after that sequence; if retention has passed, it requests a snapshot and resumes from its returned sequence.

The broker should not infer business meaning from a client heartbeat. A connected browser is not proof that a customer is typing, and a missing typing-stopped event must not leave a permanent indicator on the wallboard. Give typing observations a server-side expiry. Read receipts need a different policy: converge to the latest permitted state and remain auditable without exposing message bodies.

Before debating protocol details, test the failure sequence. Revoke a dashboard token while three viewers are connected, drop packets after sequence 120, send duplicate 121, and let a typing observation expire during reconnect. The expected result is boring: unauthorized events are rejected, duplicates do not change an aggregate twice, the gap becomes visible, and the recovered view agrees with the chat service.

## Where does client trust end?

A live operations screen is a privileged observer, not a privileged actor. Its token can permit reading aggregate telemetry for one tenant and a named set of queues. It should not permit sending messages, changing read state, enumerating conversations, or widening its own filter. This boundary survives a UI rewrite and a transport change.

The client can calculate a chart from events, but it cannot decide that an event was valid. The service validates actor, tenant, conversation membership, and message boundary before publishing the observation. A wallboard rarely needs a customer name or message text, so the event should contain the smallest useful dimensions: queue, state, sequence, and timestamps.

The SLO should include both delivery and correctness. Measure the percentage of accepted events visible within the freshness target, the percentage of viewers recovered without a full snapshot, and sequence gaps per 1,000 events. Also measure false positives. Every bad threshold wakes an operator, and every wake-up trains the team to distrust the page.

## How do we instrument the recovery path?

Instrument producer, broker, and viewer with the same event ID or sequence context. Log authorization failures separately from transport failures. Emit a metric when a viewer applies a snapshot, not just when it opens a connection. That distinguishes a healthy reconnect from a dashboard displaying an old aggregate for 20 minutes.

Capacity planning starts with fan-out, event rate, retention, and replay size. Three dashboards with 200 viewers are not equivalent to 200 dashboards with three viewers, even when event rate is identical: connections drive memory and file-descriptor pressure, while event rate drives serialization and bandwidth. Set a maximum replay window and snapshot size. When either is exceeded, force a fresh subscription rather than accepting an unbounded recovery request.

The buy-vs-build question belongs after those limits are written down. A managed realtime layer can reduce connection-handling work, but it introduces a trust boundary and a dependency on its token and replay semantics. A self-hosted broker gives more control over retention and deployment, but the team owns draining, upgrades, overload behavior, and regional recovery. Neither choice removes tenant authorization or reconciliation.

| Decision question | Managed service | Self-hosted component |
| --- | --- | --- |
| Who owns connection saturation? | Verify limits and alarms at the shared boundary | Platform team owns capacity and failure drills |
| Who defines replay semantics? | Confirm the cursor and retention contract | Define, test, and operate the contract |
| What happens during loss? | Follow documented recovery behavior | Operate failover and validate ordering |
| How is lock-in assessed? | Keep an adapter around a narrow event interface | Keep deployment interfaces replaceable |

The decision rule is conservative: choose the option whose failure behavior the on-call team can observe and rehearse. Keep the event schema and authorization policy independent of transport. Polling can then remain a small, dependable recovery path instead of becoming the primary load generator.

The limitation is important: streaming is a poor primary mechanism for a small, infrequently viewed report, for a client that cannot retain a cursor, or for a screen whose only acceptable state is a periodic authoritative snapshot. In those cases I would choose bounded polling, accept the freshness cost, and keep the protocol boring. Streaming is the better fit only when the freshness SLO and fan-out justify the operational surface.

## Further reading

- https://www.w3.org/TR/webrtc/
- https://developer.mozilla.org/en-US/docs/Web/API/Server-sent_events
- https://developer.mozilla.org/en-US/docs/Web/API/WebSocket
- https://sre.google/sre-book/service-level-objectives/
