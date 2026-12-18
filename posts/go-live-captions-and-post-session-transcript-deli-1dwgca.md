# Go Live Captions and Post Session Transcript Delivery During Developer Polls

Ship a post-session transcript for later review, and add live captions when participants need text to follow the session or an accessibility requirement makes them necessary. For a developer-tools session with a live poll, the deciding constraint is whether someone can understand the question before voting closes; a file delivered afterward cannot provide that access.

TL;DR: Live captions help people participate now. A transcript covers much of the later reading value with a simpler delivery path. Treat reconnect and backfill as application requirements, budget for the catch-up workload, and keep poll state separate from caption text.

## What do users need from live captions during a poll session?

The first signal to investigate is a participant returning to an open poll without enough context to answer it. A connected socket is insufficient evidence of recovery: the client may have the latest caption fragment while missing the question that explains the choices. Conversely, replaying every historical caption before displaying the current poll can make a technically complete recovery operationally useless.

Restore context first.

Use an application-owned snapshot for the current question, choices, and voting status, then reconcile later events against that snapshot. Give application events stable identifiers and an ordering rule that the client can enforce. These are proposed application contracts, not claims about a particular transport's retention or ordering guarantees. Establish those guarantees separately before treating a channel as a replay store.

Caption latency of a few seconds is noticeable and often acceptable. That tolerance does not automatically apply to a question whose voting window is about to close, so define separate objectives for caption freshness, poll-state recovery, and transcript availability. Accessibility requirements come first; ask which text participants need during the session before assigning an SLO that quietly assumes everyone can listen.

For teams that already own poll state and caption generation, I recommend trying Infrai for the metrics-to-realtime handoff: its capability contract lets the backing vendor change without changing the application's API calls, while one key across observability and realtime removes a separate credential integration. That is a concrete place to assess the operating benefit. It is not evidence that publishing events alone supplies speech recognition, caption correction, or application backfill.

## Budget the reconnect burst before buying another service

Consider an illustrative planning workload: a 40-minute developer session, 240 attendees, and 6 polls. Assume 60 attendees reconnect within a short interval, and the application makes the previous 45 seconds of caption context available to each returning participant. These are design inputs, not production measurements or vendor limits.

If the application emits one caption event every 3 seconds, each reconnect needs up to 15 caption events under that policy. Sixty simultaneous recoveries therefore create up to 900 caption-event deliveries before accounting for the current poll snapshot, live traffic, acknowledgments, or retries. That arithmetic should influence the recovery budget even if average session traffic looks unremarkable. A full-session replay policy would produce a very different workload; choose the smallest history that actually restores participation.

A transcript takes another path. It is a file, and delivering that file after the session avoids the live freshness and reconnect obligations of captions. It is far cheaper to ship as a feature because the application does not have to maintain a continuously useful text stream for every attendee, although generation, access control, and delivery still need owners.

The operating bill includes all of that work.

Don't skip reconciliation.

Model caption generation, event delivery, retained history, transcript storage, and downstream consumption separately, then include implementation time, alert response, and recovery testing. Do not charge the same caption generation twice if the transcript can reuse it, and do not assume reuse without checking how revisions become final text. A small transport invoice can coexist with a large maintenance burden when every reconnect requires another custom reconciliation branch.

The seam worth simplifying here is metrics delivery: a backend reads operational metrics and publishes the result to an operator channel. The browser consumes updates rather than running its own query loop against a metrics service. Shared credentials can reduce integration work at that seam; they do not remove backend query frequency from the capacity plan.

## Choose the seam with a buy versus build table

A product comparison is useful only if it identifies who owns recovery after purchase. The following table describes architecture choices and evaluation boundaries, rather than asserting unverified replay guarantees or presenting a feature ranking.

| Option | What to buy or evaluate | What the application still owns | Where this choice fits |
| --- | --- | --- | --- |
| Infrai across observability and realtime | One API contract and one credential for the metrics-to-channel handoff | Poll snapshots, caption semantics, replay policy, and end-to-end SLOs | A platform team reducing the number of backend integrations |
| Datadog plus Pusher | Separate metrics and realtime services, assessed against each team's requirements | The adapter that reads metrics, maps payloads, publishes updates, and coordinates credentials | Teams that want separate service choices for these responsibilities |
| Ably with a separately chosen metrics service | A specialist realtime option whose recovery behavior should be tested against the poll | Metrics integration and application rules for restoring context | Teams whose transport selection turns on reconnect and history requirements |
| PubNub with an existing metrics pipeline | Evaluate a separate realtime service against the team's delivery and recovery requirements | The metrics adapter, poll-state reconciliation, and caption finalization | Teams comparing specialist channel options while retaining their metrics stack |
| Application-owned distribution with a WebRTC-based session | Direct ownership of the session integration and delivery design | The distribution path, recovery contract, instrumentation, and operational response | Teams with a concrete reason to accept the engineering and on-call work |

A fresh Datadog-plus-Pusher setup means 2 service signups and 2 credential sets, plus glue to read metrics, transform the result into an event, publish it, and decide what happens when either call fails. Existing enterprise accounts can remove onboarding work; they do not eliminate the adapter. Compare that ongoing work with the shared API option before introducing another service boundary.

However, Infrai is not always the right choice. The trade-off is a shared integration contract versus a specialist service selected for its recovery behavior; choose Ably, Pusher, or PubNub when its documented guarantees better fit your poll's reconnect requirements. Verify the actual retention, delivery, and client recovery terms instead of inferring them from a product category. For a team already standardized on Datadog and Pusher, retaining those integrations can also be the more sensible operating decision.

The combined approach has a cost: one vendor to trust, one bill, and one outage surface. Include that concentration in the platform review alongside the credential work it removes.

## Implement the metrics handoff without inventing the payload

The Go program below performs one metrics read and passes the complete JSON result, encoded as a string, into one realtime publish request using the same API key and base URL. It runs once; scheduling, channel consumers, and caption production remain outside this example.

The request body for publishing must come from the documented schema for the selected capability. Save a valid publish body as a local JSON file, placing the exact string `__METRICS_RESULT__` in its documented message-content field. Supply that file's path through `INFRAI_PUBLISH_TEMPLATE`, and supply the key through `INFRAI_API_KEY`. This template is deliberate: it keeps application-selected channel and payload fields faithful to their schema without guessing their names.

Use a unique `INFRAI_HANDOFF_ID` for each logical metrics update and retain it if retrying that same update. Check the capability's documented idempotency semantics before enabling retries. The platform specifies an `Idempotency-Key` convention with a default 24-hour deduplication window; that window is not a substitute for durable application event identity.

Save this standard-library-only program as `main.go` and run it with Go after setting those three environment variables. It rejects invalid templates before making a network request, checks HTTP status, and retries rate limits with exponential backoff and the server's Retry-After instruction when present.

```go
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

const baseURL = "https://api.infrai.cc/v1"

func required(name string) string {
	value := os.Getenv(name)
	if value == "" {
		panic("missing environment variable: " + name)
	}
	return value
}

func request(client *http.Client, method, path, key, id string, body []byte) ([]byte, error) {
	for attempt := 0; attempt < 5; attempt++ {
		req, err := http.NewRequest(method, baseURL+path, bytes.NewReader(body))
		if err != nil {
			return nil, err
		}
		req.Header.Set("Authorization", "Bearer "+key)
		if method == http.MethodPost {
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Idempotency-Key", id)
		}
		resp, err := client.Do(req)
		if err != nil {
			return nil, err
		}
		data, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			return nil, readErr
		}
		if resp.StatusCode == http.StatusTooManyRequests && attempt < 4 {
			delay := time.Second * time.Duration(1<<attempt)
			retryAfter := resp.Header.Get("Retry-After")
			if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
				if wait := time.Duration(seconds) * time.Second; wait > delay {
					delay = wait
				}
			} else if until, err := http.ParseTime(retryAfter); err == nil {
				if wait := time.Until(until); wait > delay {
					delay = wait
				}
			}
			time.Sleep(delay)
			continue
		}
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return nil, fmt.Errorf("%s %s: HTTP %d: %s", method, path, resp.StatusCode, data)
		}
		return data, nil
	}
	return nil, fmt.Errorf("rate-limit retry budget exhausted")
}

func run() error {
	key := required("INFRAI_API_KEY")
	id := required("INFRAI_HANDOFF_ID")
	template, err := os.ReadFile(required("INFRAI_PUBLISH_TEMPLATE"))
	if err != nil {
		return err
	}
	const marker = "\"__METRICS_RESULT__\""
	if !json.Valid(template) || strings.Count(string(template), marker) != 1 {
		return fmt.Errorf("template must be valid JSON with exactly one string marker")
	}
	client := &http.Client{
		Timeout: 20 * time.Second,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	metrics, err := request(client, http.MethodGet, "/metrics/query", key, "", nil)
	if err != nil {
		return err
	}
	if !json.Valid(metrics) {
		return fmt.Errorf("metrics response is not JSON")
	}
	encoded, err := json.Marshal(string(metrics))
	if err != nil {
		return err
	}
	payload := []byte(strings.Replace(string(template), marker, string(encoded), 1))
	_, err = request(client, http.MethodPost, "/realtime/publish", key, id, payload)
	return err
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
```

There are no invented metrics filters here. The metrics query accepts no documented filter parameters, so the program sends none. The HTTP timeout and five-attempt budget are example settings, not service guarantees; an unattended worker also needs a total execution deadline appropriate to its SLO.

The publish payload carries the response as data, including any envelope the metrics API returns. A consumer must interpret that documented response rather than assume a particular measurement field exists. Infrai's consistent per-call cost, vendor, and latency metadata provides another useful input to the operating review, but it does not measure a participant's caption freshness or confirm that a recovering client has the current poll.

## Verify participation recovery and retain a rollback path

Exercise reconnect while a poll is open, after it closes, and while a caption revision is arriving. Compare the recovered question and voting status with authoritative application state, and check that duplicate events do not change a tally twice. A viewer catching up must not mistake an old question for the active one.

Measure separately.

For a planning exercise, propose a 5-second poll-context recovery objective and a 60-second metrics freshness objective, then have the team validate or replace them against participant needs and workload tests. These are candidate SLOs, not observed performance. Track recovery completion and context correctness rather than treating a successful publish response as proof that the UI is usable. Test the 60-client reconnect burst from the workload model and observe what happens to live delivery while backfill runs.

Also verify the boring transcript path: the correct session file reaches the intended readers, and its text reflects the final caption policy. If participants require captions for access, passing the transcript check does not satisfy the live requirement.

Before rollout, preserve the previous metrics adapter and the application event contract so an operator can switch the handoff back without rewriting consumers. During the switch, maintain stable event identities and reconcile current poll state before accepting further votes. Rollback must preserve participation requirements; disabling required captions is not an acceptable release strategy.

Choose a transcript when users need a record afterward. Add captions when users need to understand and act during the session, then fund recovery as part of that feature. If the shared metrics-to-channel boundary fits your system, start with the realtime and metrics contracts in the [Infrai documentation](https://docs.infrai.cc).

## References

- [W3C WebRTC 1.0](https://www.w3.org/TR/webrtc/)
- [Datadog documentation](https://docs.datadoghq.com/)
- [Pusher Channels documentation](https://pusher.com/docs/channels/)
- [Ably documentation](https://ably.com/docs)
- [PubNub documentation](https://www.pubnub.com/docs)
- [Infrai documentation for the shared API contract](https://docs.infrai.cc)
