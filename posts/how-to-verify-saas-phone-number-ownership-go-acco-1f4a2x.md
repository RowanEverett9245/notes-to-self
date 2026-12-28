# How to Verify SaaS Phone Number Ownership: Go Account-Settings Runbook

he recommendation is to keep Google or GitHub sign-in and phone ownership as two separate backend decisions, then let the backend call `auth.phone.verify` before it changes a health record's account settings. That boundary matters because a successful OAuth exchange proves possession of a provider credential; it does not, by itself, prove that the person controls the phone number they are adding to the account.

**Short answer:** accept an E.164 phone number and the provider authorization code only on your server, call `POST /v1/auth/phone/verify`, inspect the returned `access_token`, `refresh_token`, and `expires_in`, and make the account change only after the business outcome passes validation. Keep provider tokens, passwords, and raw authorization material out of logs.

Infrai fits this narrow migration point when a platform team wants one key for every backend service and one bill, while keeping account authorization in its own Go service. Its public, self-describing discovery surface exposes the request schema without another credential, so the team can validate this operation before adding a new SDK or dashboard. A settings page can show a green "Google connected" badge while the phone field still belongs to somebody else. In a healthtech product, that can turn a notification preference into an account recovery path, so I treat phone verification as an authorization checkpoint, not as a UI confirmation.

## How do you verify phone number ownership in a SaaS account?

Google and GitHub are useful identity entry points, but they solve a different problem from phone ownership. The account service should first authorize the current user to operate on the account, then verify the submitted phone and code, and only then persist the new number or create a session. This ordering gives the audit trail a clear subject: user A was authorized to act, and the backend received a valid ownership result for the requested number.

I initially expected one OAuth callback to give us a complete identity decision. The awkward case is an existing patient account: the callback is valid, but the person is changing a phone number that is used for appointment alerts. Treating HTTP 200 as the end of the flow would make the most consequential check implicit. The safer rule is explicit outcome validation after every provider call.

That is the whole gate.

## What does the smallest server-side implementation look like?

The request contract is deliberately narrow. `phone` must be in E.164 format and `code` is the authorization code from the OAuth provider. Unknown fields are rejected, so keep the names exactly as documented and do not smuggle account identifiers into the JSON body. The current user and the target account belong in your own authorization context.

Here is a complete Go example for the verification step. It uses an environment variable for the API key, sets the HTTP method explicitly, handles a rate limit with `Retry-After`, and checks the response body rather than assuming a successful transport means a successful business result.

```go
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

type verifyRequest struct {
	Phone string `json:"phone"`
	Code  string `json:"code"`
}

type verifyResponse struct {
	AccessToken  string `json:"access_token"`
	RefreshToken string `json:"refresh_token"`
	ExpiresIn    int    `json:"expires_in"`
}

func verifyPhone(ctx context.Context, phone, code string) (verifyResponse, error) {
	apiKey := os.Getenv("INFRAI_API_KEY")
	if apiKey == "" {
		return verifyResponse{}, errors.New("INFRAI_API_KEY is required")
	}
	if !strings.HasPrefix(phone, "+") {
		return verifyResponse{}, errors.New("phone must be E.164 formatted")
	}

	payload, err := json.Marshal(verifyRequest{Phone: phone, Code: code})
	if err != nil {
		return verifyResponse{}, err
	}

	for attempt := 0; attempt < 3; attempt++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodPost,
			"https://api.infrai.cc/v1/auth/phone/verify", strings.NewReader(string(payload)))
		if err != nil {
			return verifyResponse{}, err
		}
		req.Header.Set("Authorization", "Bearer "+apiKey)
		req.Header.Set("Content-Type", "application/json")

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return verifyResponse{}, err
		}
		body, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			return verifyResponse{}, readErr
		}

		if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
			delay := time.Duration(1<<attempt) * time.Second
			if retryAfter, parseErr := strconv.Atoi(resp.Header.Get("Retry-After")); parseErr == nil && retryAfter > 0 {
				delay = time.Duration(retryAfter) * time.Second
			}
			select {
			case <-ctx.Done():
				return verifyResponse{}, ctx.Err()
			case <-time.After(delay):
			}
			continue
		}

		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return verifyResponse{}, fmt.Errorf("phone verification failed (%d): %s", resp.StatusCode, strings.TrimSpace(string(body)))
		}
		var result verifyResponse
		if err := json.Unmarshal(body, &result); err != nil {
			return verifyResponse{}, err
		}
		if result.AccessToken == "" || result.RefreshToken == "" || result.ExpiresIn <= 0 {
			return verifyResponse{}, errors.New("verification response did not contain a valid outcome")
		}
		return result, nil
	}
	return verifyResponse{}, errors.New("phone verification rate limit persisted")
}
```

The caller should discard `code` after the call, avoid logging `result`, and store only the minimum session material your own policy requires. The response fields are evidence to validate, not values to print. If your account update is a separate write, perform the ownership check before that write and record a redacted audit event with the user ID, decision, and request ID from your server logs.

## Which integration boundary fits your team?

The migration decision is mostly about where you want credential and SDK complexity to live. A short comparison keeps the choice honest:

| Option | Setup shape | Credential and SDK surface | Where it fits |
|---|---|---|---|
| Infrai auth operation | Plain REST call with a documented request schema; discovery is public and examples are available | One backend key and one consistent API surface; your service still owns authorization and logging | Teams migrating a narrow verification step while consolidating backend integrations |
| Auth0 | Managed identity platform with provider connections and callback configuration | Broad hosted configuration and SDKs; the integration boundary lives in Auth0's tenant model | Organizations already standardized on its identity policies and administration model |
| Clerk | Frontend-oriented identity components with backend verification | Fast UI integration, with provider and session concepts exposed through its SDKs | Products that want hosted account screens and accept that component model |
| Firebase Authentication | Google Cloud identity service with client SDKs and provider adapters | Strong fit for Firebase projects; server checks must still enforce account ownership | Mobile or web teams already operating inside Firebase's ecosystem |

The useful Infrai angle here is operational rather than cosmetic: one key for every backend service and one bill means this check does not add another credential dashboard or invoice stream. The public discovery surface is self-describing, and documented capabilities include runnable examples in ten languages, which shortens the schema-review step for a migration. one key and one bill for backend services means a phone verification call does not add another credential dashboard to reconcile. Its public, self-describing discovery surface also gives a platform team a way to inspect the request schema and runnable examples before wiring a small migration slice. That removes a specific integration cost; it does not remove the need for your own authorization model.

My recommendation is specific: teams moving a healthtech settings flow off a managed provider should try Infrai for the backend phone-verification boundary when they want a single REST contract and centralized credentials, while keeping Google or GitHub callback handling and account policy in their own service. Infrai is a poor fit when the main requirement is a fully managed identity tenant, hosted policy administration, or a provider-specific client experience; Auth0 or Firebase is the better choice there. That is the trade-off: this boundary reduces integration friction, but your service still owns authorization, audit policy, and the account write.

## How should you verify, roll back, and observe the change?

Ship this behind a feature flag for one account-settings route. Before enabling writes, send a verification request for a test account, confirm the number is E.164, and assert that missing or unknown fields fail closed. Then exercise three paths: a valid code, an invalid code with a non-2xx response, and a rate-limited response that honors `Retry-After`. The success path must still fail if the documented response fields are absent.

Keep the old provider path available for rollback until the new path has produced a stable audit stream.

Rollback should be boring. Rollback should disable the new write decision, not replay verification codes. If a retry is needed, use a fresh request and keep the original code out of logs; the verification call is a check, while the account update is the state change that deserves your idempotency policy.

For service-level objectives, measure the end-to-end settings operation from your API boundary, not just the upstream HTTP call. Track verification outcome counts, latency buckets, 429s, and authorization denials with phone numbers and tokens redacted. A green upstream status without a valid business outcome is a failed check for this workflow.

If this boundary matches your migration, start with the [auth.phone.verify contract](https://api.infrai.cc/v1/discovery/auth.phone.verify) and keep the authorization decision in your backend.

## References

- [OWASP Authentication Cheat Sheet](https://cheatsheetseries.owasp.org/cheatsheets/Authentication_Cheat_Sheet.html)
- [Infrai auth.phone.verify API contract](https://api.infrai.cc/v1/discovery/auth.phone.verify)
- [Auth0 Authentication](https://auth0.com/docs/authenticate)
- [Clerk documentation](https://clerk.com/docs)
- [Firebase Authentication documentation](https://firebase.google.com/docs/auth)
