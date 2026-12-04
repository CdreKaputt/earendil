// Package cfqueue is a consumer.Queue backed by a Cloudflare Queue, read
// through Cloudflare's HTTP pull consumer API.
package cfqueue

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/CdreKaputt/earendil/internal/consumer"
)

const apiBase = "https://api.cloudflare.com/client/v4"

// Client pulls and acks messages on one Cloudflare queue
type Client struct {
	http    *http.Client
	baseURL string // the queue's .../messages endpoint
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
		baseURL: fmt.Sprintf("%s/accounts/%s/queues/%s/messages",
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
	if err := c.post(ctx, "/pull", req, &resp); err != nil {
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

// decodeBody returns the bytes a producer sent. Cloudflare base64-encodes
// json and bytes bodies, and sends text bodies as is. A body that will not
// decode is returned raw, so the consumer fails to parse it and retries it
// until the queue moves it to the dead letter queue.
func decodeBody(contentType, body string) []byte {
	if contentType == "text" {
		return []byte(body)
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
	return c.post(ctx, "/ack", req, &resp)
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

// post sends req as JSON to the endpoint at path and decodes the response
// into resp.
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

	if httpResp.StatusCode != http.StatusOK {
		return fmt.Errorf("calling %s: %s", path, httpResp.Status)
	}
	if err := json.NewDecoder(httpResp.Body).Decode(resp); err != nil {
		return fmt.Errorf("decoding %s response: %w", path, err)
	}
	return nil
}
