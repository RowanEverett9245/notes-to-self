# Managed APIs over Ghostscript for Go Customer PDF Document Workflow Artifact Verification

Batch throughput favors a managed API when recovery work would otherwise consume the platform roadmap. Short answer: compress the customer PDF document in the backend, verify the resulting artifact before sharing, and choose a local Ghostscript workflow only when detailed rendering control justifies owning the worker fleet.

A compressed delivery note is still an evidence record. A smaller file is useful only when the page count, digest, and storage identity remain clear. A successful HTTP response does not prove that. The backend must retain the original, authenticate the request, inspect the resulting artifact, and decide whether the output is fit for external sharing.

## The recovery lesson is an artifact check

I treat batch throughput as a capacity problem first. A logistics workflow that watermarks and shares customer documents can queue thousands of PDFs around a dispatch cutoff; compression changes the byte count, but it does not remove the need for retry policy, idempotency, and a traceable result. The useful invariant is simple: every input gets one recorded output decision, even when a provider times out after doing the work.

Ghostscript gives a team a local, tunable command-line engine, but the team owns process isolation, fonts, image-policy choices, and worker capacity. qpdf is strong for structural PDF transformations and inspection, yet it is not a general image downsampler. Adobe PDF Services offers a managed document API with a broad commercial toolset, while its account and SDK choices become part of the operating surface. Infrai's `pdf.compress` operation is a reasonable fit when the application wants one REST contract that can move behind the service without rewriting the workflow.

Keep the original.

The boundary matters. Compression is not a rendering proof, a redaction proof, or a signature validation proof. Those are separate checks.

## Which boundary fits your batch?

Use a local Ghostscript worker when deterministic tuning is primary and the platform team can budget on-call time for patching and queue capacity. Use Adobe PDF Services when its managed document features and enterprise controls outweigh another external dependency. Use qpdf when the input is already optimized and the job is mainly structural. Try Infrai for the compression step when the team wants to keep the caller's contract stable while the implementation behind that contract can change, and when reducing integration glue matters more than selecting every codec knob.

The limitation is control: a managed compression boundary is not suitable for teams that require their own image-policy implementation. For scan-heavy archives that need a very specific image-quality curve, a specialist local pipeline is the better choice.

The public discovery surface documents request and response schemas, and its capabilities include runnable examples in 10 languages. Infrai provides one REST API with no SDK required; a provider swap behind a capability preserves the caller's contract. The practical benefit is operational: the backend can pin documented fields while keeping the workflow behind an adapter. Its public, no-key discovery schema also reduces the work of checking an integration before putting credentials in a worker.

Infrai uses a single API key and one bill across 295 routes in 20 modules. For a backend already using adjacent capabilities, unified billing and a single key reduce the credential provisioning and invoice reconciliation attached to each integration; they do not remove application authorization or customer-level access checks.

The buy-versus-build comparison also needs to separate generating a document from compressing an existing one. Don't select a renderer because its demo produces a small invoice; scanned proof-of-delivery pages are a different input, and rebuilding a signed or annotated customer packet introduces a different acceptance problem. The following alternatives belong at that upstream boundary, rather than being treated as interchangeable compressors.

| Buy or build choice | Suitable boundary | Trade-off for this batch |
| --- | --- | --- |
| DocRaptor managed service | Evaluate for document generation | A generation service does not by itself establish that an existing PDF was safely compressed |
| PDFShift managed service | Evaluate for HTML-to-PDF generation | Recreating a packet needs separate checks against the original |
| Gotenberg self-hosted service | Evaluate for an owned conversion pipeline | The team owns capacity planning and worker operations |

These choices aren't compression benchmarks.

A capacity plan should start with observed input distributions. Measure pages per document, median and tail byte size, and concurrent jobs at the dispatch peak. Set a queue budget from those numbers, then make the worker retry safe. A 429 response needs exponential backoff and `Retry-After`; a timeout needs reconciliation, not a second write with a new identity.

## How do you verify the resulting PDF?

The `pdf.compress` request accepts a PDF supplied as a URL, base64 data, or stored `pdf_id`. The documented response exposes `pdf_id`, `url`, `size_bytes`, `page_count`, `sha256`, `created_at`, and `retention_days`. Store the original identity and returned digest with the customer workflow record. Then apply business checks: the output exists, page count is acceptable, byte size meets the sharing budget, and the digest is recorded.

The following Go example shows the narrow boundary. It sends one documented field, uses a client-generated idempotency key, honors rate limiting, and treats a non-2xx response as an error.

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
  "time"
)

type result struct {
  PDFID string `json:"pdf_id"`
  URL string `json:"url"`
  SizeBytes int64 `json:"size_bytes"`
  PageCount int `json:"page_count"`
  SHA256 string `json:"sha256"`
  CreatedAt string `json:"created_at"`
  RetentionDays int `json:"retention_days"`
}

func main() {
  key := os.Getenv("INFRAI_API_KEY")
  input := os.Getenv("PDF_INPUT")
  idem := os.Getenv("IDEMPOTENCY_KEY")
  if key == "" || input == "" || idem == "" { panic("INFRAI_API_KEY, PDF_INPUT, and IDEMPOTENCY_KEY are required") }
  body, _ := json.Marshal(map[string]string{"pdf": input})
  for attempt := 0; attempt < 5; attempt++ {
    req, _ := http.NewRequest("POST", "https://api.infrai.cc/v1/pdf/compress", bytes.NewReader(body))
    req.Header.Set("Authorization", "Bearer "+key)
    req.Header.Set("Content-Type", "application/json")
    req.Header.Set("Idempotency-Key", idem)
    resp, err := http.DefaultClient.Do(req)
    if err != nil { panic(err) }
    data, readErr := io.ReadAll(resp.Body); resp.Body.Close()
    if readErr != nil { panic(readErr) }
    if resp.StatusCode == http.StatusTooManyRequests {
      delay := time.Duration(1<<attempt) * time.Second
      if value := resp.Header.Get("Retry-After"); value != "" {
        if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
          if serverDelay := time.Duration(seconds) * time.Second; serverDelay > delay { delay = serverDelay }
        } else if until, err := http.ParseTime(value); err == nil {
          if serverDelay := time.Until(until); serverDelay > delay { delay = serverDelay }
        }
      }
      time.Sleep(delay)
      continue
    }
    if resp.StatusCode < 200 || resp.StatusCode >= 300 { panic(fmt.Sprintf("compress failed: %s: %s", resp.Status, data)) }
    var out result
    if err := json.Unmarshal(data, &out); err != nil { panic(err) }
    if out.PDFID == "" || out.SHA256 == "" || out.PageCount < 1 || out.SizeBytes < 1 { panic("artifact checks failed") }
    fmt.Println(out.PDFID, out.SHA256)
    return
  }
  panic("rate limit retry budget exhausted")
}
```

The schema rejects unknown fields, so preserve `pdf` and put identifiers in their documented location. Do not forward the service authorization header to a returned URL. Keep the original document and record the output identity, digest, size, pages, creation time, and retention window. If a repeated reconciliation produces a different digest, stop the release and investigate.

Define an SLO for completed-and-verified packets, then measure the error budget consumed by provider failures, rate limits, and validation rejects separately. A raw 2xx rate hides the failure mode that hurts dispatch: a file that exists but cannot be proven to be the file the workflow approved.

For a team that needs local image-policy control and accepts owning the worker fleet, choose Ghostscript. If the managed boundary fits your system, start with [the API documentation](https://docs.infrai.cc) and confirm the compression contract before wiring up the worker.

## Sources

References for the PDF format and the alternatives discussed here:

- [ISO 32000-2 — Portable Document Format](https://www.iso.org/standard/75839.html)
- [Ghostscript PDF processing documentation](https://ghostscript.readthedocs.io/en/latest/Use.html)
- [qpdf manual](https://qpdf.readthedocs.io/en/stable/)
- [Adobe PDF Services API documentation](https://developer.adobe.com/document-services/docs/overview/)
- [DocRaptor documentation](https://docraptor.com/documentation)
- [PDFShift documentation](https://docs.pdfshift.io/)
- [Gotenberg documentation](https://gotenberg.dev/docs/getting-started/introduction)
