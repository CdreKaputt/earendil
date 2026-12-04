package cfqueue

import (
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/CdreKaputt/earendil/internal/consumer"
)

const (
	testAccount = "acct123"
	testQueue   = "queue456"
	testToken   = "test-token"
)

// fakeAPI serves handler on a test server and returns a Client for it.
func fakeAPI(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)
	return newClient(srv.URL, testAccount, testQueue, testToken)
}

func TestPullSendsRequest(t *testing.T) {
	var (
		gotMethod, gotPath, gotAuth, gotType string
		gotBody                              map[string]any
	)
	c := fakeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		gotMethod, gotPath = r.Method, r.URL.Path
		gotAuth, gotType = r.Header.Get("Authorization"), r.Header.Get("Content-Type")
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Errorf("decoding request body: %v", err)
		}
		io.WriteString(w, `{"success":true,"errors":[],"messages":[],"result":{"messages":[]}}`)
	})

	if _, err := c.Pull(t.Context(), 10, 30*time.Second); err != nil {
		t.Fatalf("Pull() error = %v", err)
	}

	if gotMethod != http.MethodPost {
		t.Errorf("method = %s, want POST", gotMethod)
	}
	if want := "/accounts/acct123/queues/queue456/messages/pull"; gotPath != want {
		t.Errorf("path = %s, want %s", gotPath, want)
	}
	if gotAuth != "Bearer test-token" {
		t.Errorf("Authorization = %q, want Bearer test-token", gotAuth)
	}
	if gotType != "application/json" {
		t.Errorf("Content-Type = %q, want application/json", gotType)
	}
	// JSON numbers decode as float64
	if gotBody["batch_size"] != 10.0 || gotBody["visibility_timeout_ms"] != 30000.0 {
		t.Errorf("body = %v, want batch_size 10 and visibility_timeout_ms 30000", gotBody)
	}
}

func TestPullDecodesMessages(t *testing.T) {
	jsonBody := `{"siteId":"dev-site","formId":"contact"}`
	resp := map[string]any{
		"success": true,
		"result": map[string]any{
			"messages": []map[string]any{
				{
					"id": "m1", "lease_id": "lease-1", "attempts": 1, "timestamp_ms": 1764800000000,
					"body":     base64.StdEncoding.EncodeToString([]byte(jsonBody)),
					"metadata": map[string]string{"CF-Content-Type": "json"},
				},
				{
					"id": "m2", "lease_id": "lease-2", "attempts": 3, "timestamp_ms": 1764800000000,
					"body":     "plain text",
					"metadata": map[string]string{"CF-Content-Type": "text"},
				},
			},
		},
	}
	c := fakeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		json.NewEncoder(w).Encode(resp)
	})

	got, err := c.Pull(t.Context(), 10, 30*time.Second)
	if err != nil {
		t.Fatalf("Pull() error = %v", err)
	}

	want := []consumer.Message{
		{LeaseID: "lease-1", Body: []byte(jsonBody), Attempts: 1},
		{LeaseID: "lease-2", Body: []byte("plain text"), Attempts: 3},
	}
	if !slices.EqualFunc(got, want, func(a, b consumer.Message) bool {
		return a.LeaseID == b.LeaseID && string(a.Body) == string(b.Body) && a.Attempts == b.Attempts
	}) {
		t.Errorf("Pull() = %+v, want %+v", got, want)
	}
}

func TestPullEmptyQueue(t *testing.T) {
	c := fakeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		io.WriteString(w, `{"success":true,"errors":[],"messages":[],"result":{"messages":[],"message_backlog_count":0}}`)
	})

	got, err := c.Pull(t.Context(), 10, 30*time.Second)
	if err != nil {
		t.Fatalf("Pull() error = %v", err)
	}
	if len(got) != 0 {
		t.Errorf("Pull() = %+v, want no messages", got)
	}
}

func TestAckSendsLeaseIDs(t *testing.T) {
	var gotPath, gotBody string
	c := fakeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		io.WriteString(w, `{"success":true,"errors":[],"messages":[],"result":{"ackCount":2,"retryCount":0,"warnings":{}}}`)
	})

	if err := c.Ack(t.Context(), []string{"lease-1", "lease-2"}, nil); err != nil {
		t.Fatalf("Ack() error = %v", err)
	}

	if want := "/accounts/acct123/queues/queue456/messages/ack"; gotPath != want {
		t.Errorf("path = %s, want %s", gotPath, want)
	}
	// an empty retries list must be sent as [], not null
	want := `{"acks":[{"lease_id":"lease-1"},{"lease_id":"lease-2"}],"retries":[]}`
	if strings.TrimSpace(gotBody) != want {
		t.Errorf("body = %s, want %s", gotBody, want)
	}
}

func TestAckSendsRetries(t *testing.T) {
	var got ackRequest
	c := fakeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Errorf("decoding request body: %v", err)
		}
		io.WriteString(w, `{"success":true,"errors":[],"messages":[],"result":{"ackCount":1,"retryCount":1,"warnings":{}}}`)
	})

	if err := c.Ack(t.Context(), []string{"lease-1"}, []string{"lease-2"}); err != nil {
		t.Fatalf("Ack() error = %v", err)
	}

	want := ackRequest{
		Acks:    []leaseRef{{LeaseID: "lease-1"}},
		Retries: []leaseRef{{LeaseID: "lease-2"}},
	}
	if !slices.Equal(got.Acks, want.Acks) || !slices.Equal(got.Retries, want.Retries) {
		t.Errorf("request = %+v, want %+v", got, want)
	}
}

func TestAckNothingSendsNoRequest(t *testing.T) {
	called := false
	c := fakeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
	})

	if err := c.Ack(t.Context(), nil, nil); err != nil {
		t.Fatalf("Ack() error = %v", err)
	}
	if called {
		t.Error("Ack() with no lease IDs called the API")
	}
}

func TestDecodeBody(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
		body        string
		want        string
	}{
		{"json is base64", "json", base64.StdEncoding.EncodeToString([]byte(`{"a":1}`)), `{"a":1}`},
		{"bytes is base64", "bytes", base64.StdEncoding.EncodeToString([]byte("raw")), "raw"},
		{"text is as is", "text", "hello", "hello"},
		{"bad base64 is returned raw", "json", "not base64!", "not base64!"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := string(decodeBody(tt.contentType, tt.body)); got != tt.want {
				t.Errorf("decodeBody(%q, %q) = %q, want %q", tt.contentType, tt.body, got, tt.want)
			}
		})
	}
}
