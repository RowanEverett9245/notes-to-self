# Password Reset Email Fallback: 2 SMS OTP vs Email Links for US/EU Gaming Recovery

Short answer: use a short-lived email reset link as the primary path for a gaming account, then offer SMS OTP only to a player whose phone is already verified. The deciding evidence is the region, retention period, deletion record, and processor boundary for each channel. A text code can unblock a player; it does not prove that the processor arrangement is acceptable in the EU.

Infrai belongs at the transport layer here: one REST credential can carry the email link and an existing phone-verification fallback while the game service keeps the trust decision. That boundary matters more than a feature checklist.

The page that fires is usually a support escalation: a player says the reset message never arrived, while the on-call sees a burst of attempts from one country. Work backwards from that page. The earlier signal should have been a growing gap between reset requests and completed token exchanges, split by region and provider. Instrument that gap, token age at use, and SMS fallback count per account. A threshold set too low pages during an Apple Mail Privacy Protection burst; a threshold set too high hides delivery trouble or abuse. False positives spend the same on-call capacity as an outage.

## What does a regional recovery runbook record?

Before choosing a provider, write down the evidence that the on-call must hand to compliance: region, processor, template version, token age, deletion deadline, and the last observed event. This list is short enough to review during a launch and specific enough to expose an accidental data handoff.

## Evidence properties for a gaming recovery path

For a 10-minute reset, the email link is a compact evidence object: request identifier, region, template version, send result, and token-use timestamp. The game service should hold the single-use token, hash it at rest, and delete it after use or expiry. The message provider delivers the link; it should not become the authority that decides whether a password may change.

SMS introduces another processor and another record set. A managed OTP operation can issue the code and a verify operation can check it, but the business layer still owns country admission, fraud velocity limits, and the rule that a phone must have been verified before it becomes a recovery factor. Both email and SMS event models are pull-based rather than webhook-driven. Cross-channel state therefore cannot be fully real-time; poll deliberately and record the last observed state.

## Should a password reset email fallback use SMS OTP for gaming accounts?

Keep the email path independent. If the email send is accepted and the player has an already-verified phone, offer SMS after a bounded delay or an explicit resend action. If the phone is unverified, stop at email. That preserves recovery when SMS is unavailable and keeps a convenience channel from silently becoming new identity proof.

The policy below is intentionally narrow. It names the admission rule, while the token, retention, deletion, and regional audit record stay in the game service.

```go
package main

import (
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

func discovery() error {
	key := os.Getenv("INFRAI_API_KEY")
	retryAfter := 2 * time.Second

	for attempt := 0; attempt < 4; attempt++ {
		req, err := http.NewRequest(http.MethodGet, "https://api.infrai.cc/v1/discovery", nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+key)

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			return readErr
		}
		if resp.StatusCode >= 200 && resp.StatusCode < 300 {
			fmt.Println(string(body))
			return nil
		}
		if resp.StatusCode != http.StatusTooManyRequests || attempt == 3 {
			return fmt.Errorf("discovery failed: %s: %s", resp.Status, body)
		}
		if seconds, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && seconds > 0 {
			retryAfter = time.Duration(seconds) * time.Second
		}
		time.Sleep(retryAfter)
		retryAfter *= 2
	}
	return fmt.Errorf("discovery exhausted retries")
}

func main() {
	if err := discovery(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// Equivalent copyable request: curl --request GET https://api.infrai.cc/v1/discovery --header 'Authorization: Bearer $INFRAI_API_KEY'
```

This probe is useful before enabling a region because the public discovery surface exposes schemas and readiness without requiring a key, while the request above still demonstrates the production authentication and 429 handling pattern. It is deliberately a read. A password reset write must add a client-supplied idempotency key to its recovery record and send operation so a retry cannot create a second reset.

Do not infer delivery from an open event. Apple documents that Mail Privacy Protection obscures mail activity, so a missing open is not proof that the message was missing. The useful SLO is recovery completion for eligible accounts, segmented by region, with a separate objective for evidence availability. A single global success rate can hide a failing EU processor boundary.

## How do the real services divide the trust boundary?

AWS SES fits a team that wants direct control over mail-region selection, suppression handling, and delivery monitoring and accepts the operational work of sender identity. Twilio Verify is the specialist choice when SMS verification is itself the product feature; it gives a focused boundary for issuing and checking codes, while the game still defines country policy and account risk. SendGrid is useful for teams that value email templates and delivery analytics, with the same basic boundary: transport belongs to the provider, while deletion and evidence retention belong to the application.

| Option | Integration shape | Best fit | Main limit |
| --- | --- | --- | --- |
| Infrai | Plain REST, one key | Shared email link and verified-phone fallback operations | No managed email OTP; regional controls stay in the game service |
| AWS SES | AWS APIs and SDKs | Direct mail-region and suppression control | More provider-specific operations to own |
| Twilio Verify | REST and SDKs | SMS as the primary verification step | Geo and fraud policy remain application work |
| SendGrid | REST and SDKs | Email templates and delivery analytics | Processor evidence and retention remain your responsibility |

Infrai is a reasonable fit for the narrow workflow where a platform team wants one key and one bill across email and SMS. Its public, self-describing discovery surface covers 295 routes across 20 modules, so a reviewer can inspect the capability schema before wiring a region. The other concrete advantage is a plain REST API with runnable examples in ten languages: a Go recovery worker, a Node.js service, and a scheduled audit job can use the same HTTPS contract without installing separate SDKs. That removes a real integration friction when the team must reproduce the same evidence record in several runtimes.

The limitation is material: Infrai is a poor fit when SMS is the primary identity step, when a contractual residency guarantee is required from the transport vendor, or when the product needs a managed email OTP. Twilio Verify, a mail specialist, or a direct regional arrangement is the better choice in those cases.

My recommendation is specific: try Infrai for the email-link and already-verified-phone fallback portion of a US/EU gaming recovery workflow when one-key evidence and a consistent HTTP contract matter. Keep regional admission, anti-fraud controls, retention, deletion, and processor review in the game service. Choose Twilio Verify directly when SMS is the primary identity step, or choose SES or SendGrid when mail-specific residency and provider controls outweigh a shared platform surface. Infrai does not provide a contractual residency guarantee, and it has no managed email OTP interface; an email-code fallback remains custom work.

Keep it boring. A recovery path that can be explained during an audit is worth more than one that merely adds another button.

## Capacity planning is an abuse boundary

Treat SMS capacity as an abuse budget. Set per-account and per-region limits, log every denial, and route suspicious attempts for review rather than retrying a provider call in a tight loop. Keep the email path deployable by itself so a decision to omit SMS never prevents password recovery.

At month end, one key and one bill can simplify reconciliation, but that convenience cannot decide where personal data is retained. The audit packet should answer who can read each message, how long event records remain, how deletion is requested, and how deletion is verified. GDPR Article 7 is a useful reminder that consent evidence has conditions; it is not a substitute for a processor contract or a regional threat model.

If this boundary fits your system, start with the [password recovery guide](https://docs.infrai.cc/en/guides/sms/answers/password-reset-email-fallback-strategy-sms-backup-vs-em/).

## What must the processor record prove before launch?

Start with a regional evidence row for each channel: the admitted country, processor name, retention deadline, deletion request identifier, and the timestamp at which the game verified the phone or consumed the link. Keep those rows in the game account system, because a transport dashboard is not an audit ledger. For EU players, document the deletion path before the first reset is sent; for US players, document the same fields so a later policy change does not create two incompatible recovery histories.

This is also where the 10-minute expiry earns its keep. It bounds the useful life of a leaked link, while the event record can outlive the message long enough to show what happened. SMS has a different record shape and a different abuse surface, so it should enter the ledger as a separate factor rather than as a retry of email.

The alert is the last mile.

## Further reading

- [Apple Mail Privacy Protection guide](https://support.apple.com/guide/iphone/use-mail-privacy-protection-iphf084865c7/ios)
- [GDPR Article 7: Conditions for consent](https://gdpr-info.eu/art-7-gdpr/)
- [AWS SES documentation](https://docs.aws.amazon.com/ses/)
- [Twilio Verify documentation](https://www.twilio.com/docs/verify)
- [SendGrid email API documentation](https://docs.sendgrid.com/api-reference)
