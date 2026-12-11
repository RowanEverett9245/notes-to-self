# SaaS Team Channels Need Realtime Chat — Fan-Out Recovery After Reconnects

A reconnect-safe team room is the right target for a SaaS realtime chat API: treat the live stream as a delivery hint and the durable log as the authority. Set the room's delivery contract before choosing a transport: after reconnect, a member must either receive every message after its last acknowledged sequence or receive an explicit gap and a fresh snapshot. Anything weaker turns a brief Wi-Fi change into silent data loss.

The practical decision rule is narrow: use a connection for low-latency notification, assign each room message a monotonic sequence, persist the message before fan-out, and make replay idempotent. Measure the path against an availability SLO and a message-recovery SLO separately. A socket can be healthy while history is wrong.

Keep the cursor.

No magic.

## How should a SaaS team design realtime chat channels?

A reconnect is not a new conversation. It is a client asking, "What did I miss after sequence 1842?" That question needs an answer that does not depend on the timing of an in-memory broadcast.

For a B2B SaaS team channel, the minimum record is a room identifier, a sequence scoped to that room, an event identifier, the author and payload, and a creation timestamp. The client stores the last contiguous sequence it has applied, not merely the last event it saw. If it receives 1844 before 1843, it pauses presentation, requests the missing range, and only advances its cursor when the range is complete. This is a small distinction with a large operational payoff: an acknowledgement means "I have applied everything through N", not "I opened a connection".

A bounded replay window is fine if its boundary is explicit. When the requested cursor is older than retained history, return a resynchronization result rather than pretending the room is current. The UI can then replace its local view with a snapshot and resume from the snapshot sequence. Silent truncation is the failure mode to reject.

## The safe fan-out path

The write path should have one authority and two delivery speeds. First commit the message and its sequence in the durable store. Then publish a notification to connected members. The notification may be duplicated, delayed, or lost; the stored sequence is what makes those conditions recoverable.

The following small interface makes that boundary visible. It does not prescribe a database or a broker, which is useful when the platform roadmap has to keep self-hosted and managed options replaceable.

```go
package room

import "context"

type Event struct {
	RoomID  string
	Seq     uint64
	EventID string
	Body    []byte
}

type Log interface {
	Append(ctx context.Context, roomID string, body []byte) (Event, error)
	Replay(ctx context.Context, roomID string, after uint64, limit int) ([]Event, error)
}

type Fanout interface {
	Publish(ctx context.Context, event Event) error
}

func Send(ctx context.Context, log Log, fanout Fanout, roomID string, body []byte) (Event, error) {
	event, err := log.Append(ctx, roomID, body)
	if err != nil {
		return Event{}, err
	}
	if err := fanout.Publish(ctx, event); err != nil {
		// The event remains replayable; report the notification failure.
		return event, err
	}
	return event, nil
}
```

This ordering creates an intentional trade-off. A committed message may appear late to a connected member, but an uncommitted message never becomes part of the room's history. If notification delivery is part of the request's success criterion, expose that state to the caller and retry publication from an outbox or equivalent durable handoff. Do not retry the append blindly unless the write carries a client-generated idempotency key.

Fan-out also needs a capacity model. Estimate peak messages per second per room, average payload bytes, active subscribers, replay requests per reconnect, and the maximum burst during a deploy. The expensive case is not the average room; it is a busy room multiplied by a reconnect storm. A useful first test is 2,000 members reconnecting over 60 seconds while the room continues at its peak publish rate. The number is a test input, not a claimed production benchmark.

## Which delivery guarantee fits a team channel?

For ordinary chat, at-least-once notification plus durable, ordered replay is usually a more defensible contract than trying to make a transient connection exactly once. Exactly-once user-visible effects belong at the application boundary: deduplicate by event ID, apply sequences monotonically, and make an acknowledgement repeatable. Presence and typing indicators can have a shorter lifetime and a weaker contract; authored messages should not inherit those semantics.

| Choice | Useful property | Cost or boundary |
| --- | --- | --- |
| Live notification only | Lowest coordination overhead | A disconnect can permanently hide a message |
| Notification plus replay | Recovers missed messages and tolerates duplicates | Requires cursors, retention, and idempotent clients |
| Full snapshot on every reconnect | Simple client recovery model | More read load and weaker incremental latency |

I first treat a successful publish as evidence that the user will see the message; operationally, that assumption is too loose. The useful evidence is a sequence acknowledged by the client, or a recorded recovery failure that can page the owning team. The distinction changes what gets tested and what the SLO measures.

## Verification, rollout, and rollback

Exercise the state machine before rollout: disconnect during append, after append but before publish, after publish but before acknowledgement, and while a replay response is duplicated. Restart the connection service between each step. Assert that the final room view contains each committed event once, in sequence, and that an unavailable history boundary produces resynchronization rather than a fabricated success.

Track at least connection establishment success, replay latency, replay failures, gap frequency, duplicate-application count, and the age of the oldest unrecovered cursor. Keep the SLOs separate. For example, a connection-availability target can pass while the message-recovery target fails during a regional network event. Alert on the latter.

Roll out behind a room-level flag. Begin with rooms whose traffic and retention profile are understood, compare contiguous-cursor recovery with the old behavior, and retain the previous notification path until the new path has survived a reconnect storm and a deploy. Rollback should stop new writes to the new path only after the durable log is known to be readable by the old reader; otherwise the rollback trades a visible incident for a history split.

The architecture is therefore less about selecting a chat API than assigning responsibility. The durable log owns truth, the connection owns speed, and the client owns an idempotent cursor. That division keeps delivery guarantees testable, makes capacity visible, and leaves the transport replaceable as the SaaS team's needs change.

## References

- https://www.w3.org/TR/webrtc/
- https://www.rfc-editor.org/rfc/rfc6455
- https://www.rfc-editor.org/rfc/rfc9110
