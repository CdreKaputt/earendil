// Package cfqueue is a consumer.Queue backed by a Cloudflare Queue, read
// through Cloudflare's HTTP pull consumer API.
package cfqueue

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/CdreKaputt/earendil/internal/consumer"
)

const apiBase = "https://api.cloudflare.com/client/v4"

// Client pulls, acks and pushes messages on one Cloudflare queue
type Client struct {
	http    *http.Client
	baseURL string // the queue's .../queues/{id} endpoint
	token   string
}

var _ consumer.Queue = (*Client)(nil)

// New returns a Client for queueID in accountID. token is an API token
// with permission to read and write Queues.
func New(accountID, queueID, token string) *Client {
	return newClient(apiBase, accountID, queueID, token)
}

// newClient is New with the API base URL swappable for tests.
func newClient(base, accountID, queueID, token string) *Client {
	return &Client{
		http: &http.Client{Timeout: 30 * time.Second},
		baseURL: fmt.Sprintf("%s/accounts/%s/queues/%s",
			base, url.PathEscape(accountID), url.PathEscape(queueID)),
		token: token,
	}
}

type pullRequest struct {
	BatchSize           int   `json:"batch_size"`
	VisibilityTimeoutMs int64 `json:"visibility_timeout_ms"`
}

type pullResponse struct {
	Result struct {
		Messages []pulledMessage `json:"messages"`
	} `json:"result"`
}

type pulledMessage struct {
	LeaseID  string `json:"lease_id"`
	Attempts int    `json:"attempts"`
	Body     string `json:"body"`
	Metadata struct {
		ContentType string `json:"CF-Content-Type"`
	} `json:"metadata"`
}

// Pull leases up to batchSize messages for visibility. Leased messages
// are hidden from other consumers until acked or the lease runs out.
func (c *Client) Pull(ctx context.Context, batchSize int, visibility time.Duration) ([]consumer.Message, error) {
	req := pullRequest{
		BatchSize:           batchSize,
		VisibilityTimeoutMs: visibility.Milliseconds(),
	}
	var resp pullResponse
	if err := c.post(ctx, "/messages/pull", req, &resp); err != nil {
		return nil, err
	}

	msgs := make([]consumer.Message, 0, len(resp.Result.Messages))
	for _, m := range resp.Result.Messages {
		msgs = append(msgs, consumer.Message{
			LeaseID:  m.LeaseID,
			Body:     decodeBody(m.Metadata.ContentType, m.Body),
			Attempts: m.Attempts,
		})
	}
	return msgs, nil
}

// decodeBody returns the bytes a producer sent. Text bodies arrive as is,
// and bytes bodies base64-encoded. The docs say json bodies are base64 too,
// but ones pushed through the REST API arrive as plain JSON, so a json body
// is used as is when it is valid JSON and base64-decoded otherwise. A body
// that will not decode is returned raw, so the consumer fails to parse it
// and retries it until the queue moves it to the dead letter queue.
func decodeBody(contentType, body string) []byte {
	switch contentType {
	case "text":
		return []byte(body)
	case "json":
		if json.Valid([]byte(body)) {
			return []byte(body)
		}
	}
	b, err := base64.StdEncoding.DecodeString(body)
	if err != nil {
		return []byte(body)
	}
	return b
}

type leaseRef struct {
	LeaseID string `json:"lease_id"`
}

type ackRequest struct {
	Acks    []leaseRef `json:"acks"`
	Retries []leaseRef `json:"retries"`
}

// Ack removes the acked messages from the queue and makes the retried
// ones available again straight away. Both are given by lease ID.
func (c *Client) Ack(ctx context.Context, acks, retries []string) error {
	if len(acks) == 0 && len(retries) == 0 {
		return nil
	}
	req := ackRequest{Acks: leaseRefs(acks), Retries: leaseRefs(retries)}
	var resp struct{}
	return c.post(ctx, "/messages/ack", req, &resp)
}

// leaseRefs wraps lease IDs for an ack request. It never returns nil, so
// an empty list encodes as [] rather than null.
func leaseRefs(ids []string) []leaseRef {
	refs := make([]leaseRef, 0, len(ids))
	for _, id := range ids {
		refs = append(refs, leaseRef{LeaseID: id})
	}
	return refs
}

type pushRequest struct {
	Body        json.RawMessage `json:"body"`
	ContentType string          `json:"content_type"`
}

// Push adds one message with a JSON body to the queue. Earendil only
// consumes from the queue; Push is for sending test messages.
func (c *Client) Push(ctx context.Context, body []byte) error {
	if !json.Valid(body) {
		return errors.New("message body is not valid JSON")
	}
	req := pushRequest{Body: body, ContentType: "json"}
	var resp struct{}
	return c.post(ctx, "/messages", req, &resp)
}

// ErrUnauthorized means Cloudflare refused the API token: it is invalid,
// expired, or lacks permission to read and write Queues. Cloudflare
// answers 401 for all of these. Errors wrapping it also wrap
// consumer.ErrFatal, since retrying with the same token cannot succeed.
var ErrUnauthorized = errors.New("cloudflare refused the API token")

// envelope is the wrapper around every Cloudflare API response.
type envelope struct {
	Success bool       `json:"success"`
	Errors  []apiError `json:"errors"`
}

type apiError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// post sends req as JSON to the endpoint at path and decodes the response
// into resp. It fails if the status is not 2xx or Cloudflare reports
// success: false, which it can do even with a 200.
func (c *Client) post(ctx context.Context, path string, req, resp any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("encoding request: %w", err)
	}
	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("creating request: %w", err)
	}
	httpReq.Header.Set("Authorization", "Bearer "+c.token)
	httpReq.Header.Set("Content-Type", "application/json")

	httpResp, err := c.http.Do(httpReq)
	if err != nil {
		return fmt.Errorf("calling %s: %w", path, err)
	}
	defer httpResp.Body.Close()

	respBody, err := io.ReadAll(httpResp.Body)
	if err != nil {
		return fmt.Errorf("reading %s response: %w", path, err)
	}

	// the body may not be JSON at all, e.g. an HTML error page from a proxy
	var env envelope
	jsonErr := json.Unmarshal(respBody, &env)

	switch status := httpResp.StatusCode; {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return fmt.Errorf("calling %s: %w: %w: %s", path, consumer.ErrFatal, ErrUnauthorized, describe(httpResp.Status, env.Errors))
	case status < 200 || status > 299:
		return fmt.Errorf("calling %s: %s", path, describe(httpResp.Status, env.Errors))
	case jsonErr != nil:
		return fmt.Errorf("decoding %s response: %w", path, jsonErr)
	case !env.Success:
		return fmt.Errorf("calling %s: %s", path, describe(httpResp.Status, env.Errors))
	}

	if err := json.Unmarshal(respBody, resp); err != nil {
		return fmt.Errorf("decoding %s response: %w", path, err)
	}
	return nil
}

// describe formats an HTTP status and Cloudflare's errors, if any, as
// "403 Forbidden: [1002] missing permission".
func describe(status string, errs []apiError) string {
	var b strings.Builder
	b.WriteString(status)
	for i, e := range errs {
		if i == 0 {
			b.WriteString(":")
		} else {
			b.WriteString(";")
		}
		fmt.Fprintf(&b, " [%d] %s", e.Code, e.Message)
	}
	return b.String()
}
