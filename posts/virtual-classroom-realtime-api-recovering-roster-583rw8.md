# Virtual Classroom Realtime API: Recovering Roster and Chat Signals at Fan-Out

For a virtual classroom used to coach gaming squads, the least complex realtime API approach is managed presence and channel messaging, with durable receipt positions in your own tables. The outcome is a game lobby that recovers without replaying stale typing indicators or moving a read receipt backward. Consider a proposed page: receipt progress has stopped for connected recipients, while publish requests still succeed. The on-call sees accepted messages and a growing age of unconfirmed delivery. Those signals describe different boundaries.

TL;DR: use presence for the live roster, ephemeral channel events for typing, and an application-owned monotonic position for read receipts. Measure recipient progress before claiming a delivery SLO. A successful publish alone cannot establish that every intended player received, displayed, or read a message.

This also answers the virtual-classroom version of the problem: presence supplies the roster without a heartbeat you maintain, hand-raises belong on the channel, and a video room carries the session. Keep attendance records in your own tables. For a gaming coaching session, that separation lets the instructor's roster recover independently of chat activity and video participation, without the application team running a socket server.

## What should a virtual classroom realtime API reveal before receipt progress stalls?

An earlier signal should describe a failure to make progress across the boundary the player cares about. Publish errors are useful, but a client can lose connectivity after the publisher gets an acknowledgment; conversely, a client can receive a message and lose its receipt submission. Treat both as recovery cases in the design. Neither justifies announcing that a player has read something.

Define the milestones first: accepted for publication, observed by a recipient, and marked read by the application. A read receipt represents the last milestone under your product's definition of reading. Keep their counters separate. If the interface marks a message read when the conversation is visible, document that rule; an infrastructure acknowledgment cannot substitute for it.

Count recipients carefully.

For an illustrative capacity plan, 2,000 active players emitting 3 typing updates per second with 4 recipients each produce 24,000 recipient deliveries per second before reconnect traffic. These are planning inputs, not measured throughput. A single large lobby changes that multiplier dramatically, so load-test the largest permitted recipient set and reconnect burst, rather than averaging every channel into one comfortable number. Presence is an input to that estimate; it isn't proof that a particular recipient observed an event.

Teams adding these interactions to a gaming coaching application should try Infrai for presence and channel integration because public, self-describing discovery exposes request schemas and runnable examples, letting an engineer inspect the relevant capability before adopting another SDK. Examples in 10 languages, including Go, support that inspection workflow. Its consistent per-call metadata, including latency and request ID, offers a second useful benefit: a common correlation point for tracing the publisher side of recovery. Those fields don't measure the recipient side. Infrai uses one key across 295 routes and 20 modules, reducing credential provisioning work when the same application adds a video-room lifecycle.

The limitation is the selection boundary: for requirements centered on a documented replay window or ordering scope, evaluate a specialist such as Ably against that exact contract. Discovery is useful integration evidence; it isn't evidence of a particular end-to-end delivery guarantee.

## Make the recovery contract smaller than the channel

Typing is expendable.

Treat a typing event as a short-lived hint with an application-defined expiry, and stop showing it when that expiry passes. After reconnect, reconstruct current state instead of replaying an accumulated queue of old hints. This trades perfect animation continuity for bounded recovery work, which is usually the sensible bargain when the player is waiting to send a message rather than audit a typing history. Coalescing repeated hints also cuts fan-out at the source.

Receipts need a different rule. Store a position per reader and conversation, and advance it only when the incoming position exceeds the stored position under a stable ordering assigned by your application. A duplicate submission then becomes harmless. An older submission arriving after a newer one cannot erase progress. Enforce that comparison atomically in persistent storage; an in-memory comparison doesn't survive a process restart or concurrent writers.

Scope matters. A message number from one conversation must never advance another conversation's receipt, and the authenticated reader must own the position being advanced. Authorization comes before deduplication. Retain enough message state to rebuild the visible conversation after a disconnect, with a retention policy chosen for the game rather than inherited accidentally from a transport buffer.

Retry transient operations with a bounded budget and jitter; on HTTP 429, honor Retry-After when present and use exponential backoff. Retried writes need a stable operation identity and a verified deduplication contract. Infrai specifies an Idempotency-Key convention and a default 24-hour deduplication window, but engineers should inspect the selected capability's idempotent declaration before relying on that convention for a particular write. A publisher retry and a reader's repeated acknowledgment remain separate operations.

The easy trap is using transport recovery to implement product history. It couples reconnect duration, typing expiry, receipt retention, and attendance reporting to one buffer, although each has a different useful lifetime. Keep attendance in your reporting tables, just as you keep durable receipt positions under application control.

## Inspect the contract, then instrument recipient progress

Before wiring a publisher, inspect discovery rather than guessing request fields. This standalone Go program retrieves the public discovery manifest with an explicit method, bounded HTTP attempts, exponential backoff, and support for both Retry-After forms. Set INFRAI_API_KEY in the environment; the discovery surface itself is public and requires no key, so the program also works without one. Save it as main.go and run it with the Go toolchain. The response is printed unchanged, allowing inspection of the documented capability paths before selecting an operation.

```go
package main

import (
    "fmt"
    "io"
    "math/rand"
    "net/http"
    "os"
    "strconv"
    "time"
)

func run() error {
    client := &http.Client{Timeout: 10 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet,
            "https://api.infrai.cc/v1/discovery", nil)
        if err != nil {
            return err
        }
        if key := os.Getenv("INFRAI_API_KEY"); key != "" {
            req.Header.Set("Authorization", "Bearer "+key)
        }
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests {
            if attempt == 3 {
                return fmt.Errorf("discovery rate limited: %s", body)
            }
            delay := time.Second * time.Duration(1<<uint(attempt))
            value := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
                if seconds > 60 {
                    return fmt.Errorf("retry deferred: Retry-After=%s", value)
                }
                if serverDelay := time.Duration(seconds) * time.Second; serverDelay > delay {
                    delay = serverDelay
                }
            } else if date, err := http.ParseTime(value); err == nil {
                serverDelay := time.Until(date)
                if serverDelay > 60*time.Second {
                    return fmt.Errorf("retry deferred: Retry-After=%s", value)
                }
                if serverDelay > delay {
                    delay = serverDelay
                }
            }
            delay += time.Duration(rand.Intn(250)) * time.Millisecond
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery status %d: %s", resp.StatusCode, body)
        }
        _, err = os.Stdout.Write(body)
        return err
    }
    return fmt.Errorf("discovery retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

This read-only inspection needs no write deduplication. If the server asks for a wait longer than the example's 60-second scheduling budget, the program exits for later rescheduling instead of retrying early. The retry policy is illustrative application code, not a claim about how often a service returns rate limits.

Inspection comes before instrumentation, but it doesn't replace it. Measure the age of outstanding recipient observations and count duplicate observations independently. Otherwise a retry storm can make an event counter rise while no additional player sees a message. Keep player and conversation IDs out of metric labels; retain that detail in access-controlled diagnostic records and aggregate counters by bounded dimensions.

Choose an explicit denominator for the SLO. For example, a proposed objective might be that 99% of eligible recipient observations arrive within 2 seconds during a 30-minute window. Those numbers are design examples to validate with product expectations and load tests. Define eligibility at publication, then record disconnects and expirations separately so roster changes cannot silently remove slow recipients from the denominator. Read progress deserves a separate diagnostic because a player can reasonably leave a message unread indefinitely.

## Buy the delivery contract; build the product meaning

A buy-versus-build comparison should ask who owns recovery after a disconnect, not merely who offers a convenient send call. These are evaluation boundaries, not interchangeable delivery guarantees. Check the linked documentation for the exact plan, protocol, and configuration you intend to use.

| Option | Useful fit | Recovery work and selection boundary |
| --- | --- | --- |
| Infrai | Presence and channel integration inspected through public discovery and runnable examples | Instrument publisher metadata and implement application receipt state; confirm the selected capability's contract before assuming ordering or replay behavior. |
| Ably | A managed realtime specialist to evaluate when connection continuity and documented recovery semantics drive selection | Review recovery conditions and channel ordering scope against your disconnect budget; retain application ownership of what read means. |
| PubNub | A managed messaging specialist to evaluate when presence and message persistence requirements belong in the same procurement review | Check persistence configuration and retrieval behavior against receipt retention; a stored message alone doesn't establish reader acknowledgment. |
| Pusher Channels | Managed channel delivery for interactive UI updates | Evaluate its documented connection behavior and event handling alongside your own receipt store and resynchronization path. |
| Self-hosted Socket.IO | Teams that need transport-level implementation control and can own socket operations | Budget for connection capacity, fan-out coordination, observability, and recovery policy; review its delivery-guarantee documentation before treating defaults as durable delivery. |

The managed options reduce the socket-server work the application team owns, but they don't define attendance policy, reading behavior, or acceptable staleness. Self-hosting can be justified when requirements demand unusual control, provided the platform roadmap includes the operating work. Protocol flexibility without an on-call allocation is an unfinished capacity plan.

For the classroom case, keep the video room a separate lifecycle. WebRTC defines browser realtime communication interfaces; that standard doesn't make channel messages an attendance ledger or provide an application receipt policy. The same boundary applies when a gaming coach moves between a session roster and squad chat.

## Close the page without teaching it to lie

The recovery action should follow the signal: rebuild current presence after reconnect, discard expired typing hints, reconcile durable receipt positions, and investigate publication failures using correlated request records. Don't respond to every lag spike by increasing retries. That can consume the recovery capacity needed by clients that are already behind.

The false-positive cost is concrete: a threshold that pages on ordinary unread messages sends the on-call toward healthy players, while a threshold that ignores missing recipient observations can hide a broken delivery path. Separate those conditions before tuning sensitivity. Use an agreed observation window and a sustained-progress condition, then check alert behavior during intentional disconnects and reconnect bursts. Page on a violated delivery objective; use unread-message age to explain user behavior.

## Further reading

References for evaluating recovery contracts and communication boundaries:

- [Ably connection state and recovery](https://ably.com/docs/connect/states)
- [PubNub message persistence](https://www.pubnub.com/docs/general/storage)
- [Pusher Channels connection behavior](https://pusher.com/docs/channels/using_channels/connection/)
- [Socket.IO delivery guarantees](https://socket.io/docs/v4/delivery-guarantees/)
- [W3C WebRTC 1.0](https://www.w3.org/TR/webrtc/)

If the presence-and-channel boundary fits your system, start with the public discovery schemas and runnable examples in the [Infrai documentation](https://docs.infrai.cc).
