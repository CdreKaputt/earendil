package cfqueue

import (
	"encoding/base64"
	"encoding/json"
	"errors"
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
				// shaped like a real message pushed through the REST API
				{
					"id": "m1", "lease_id": "lease-1", "attempts": 1, "timestamp_ms": 1764800000000,
					"body": jsonBody,
					"metadata": map[string]string{
						"CF-sourceMessageSource": "api",
						"CF-Content-Type":        "json",
						"CF-msg-delay-secs":      "0",
					},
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

// The 401 bodies are real responses from the Queues API, for a made-up
// token and for a valid token without Queues permission. Cloudflare does
// not document the other cases, so their codes and messages are
// placeholders. The client only relies on the status and the envelope.
func TestPushSendsJSONBody(t *testing.T) {
	var gotPath, gotBody string
	c := fakeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		gotPath = r.URL.Path
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		io.WriteString(w, `{"success":true,"errors":[],"messages":[],"result":{}}`)
	})

	if err := c.Push(t.Context(), []byte(`{"siteId":"dev-site"}`)); err != nil {
		t.Fatalf("Push() error = %v", err)
	}

	if want := "/accounts/acct123/queues/queue456/messages"; gotPath != want {
		t.Errorf("path = %s, want %s", gotPath, want)
	}
	// the body is sent as JSON, not as an escaped string
	want := `{"body":{"siteId":"dev-site"},"content_type":"json"}`
	if strings.TrimSpace(gotBody) != want {
		t.Errorf("body = %s, want %s", gotBody, want)
	}
}

func TestPushRejectsInvalidJSON(t *testing.T) {
	called := false
	c := fakeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
	})

	if err := c.Push(t.Context(), []byte(`not json`)); err == nil {
		t.Error("Push() error = nil, want error for invalid JSON")
	}
	if called {
		t.Error("Push() with invalid JSON called the API")
	}
}

func TestAPIErrors(t *testing.T) {
	tests := []struct {
		name             string
		status           int
		body             string
		wantUnauthorized bool
		wantInErr        []string
	}{
		{
			name:             "invalid token or missing permission",
			status:           http.StatusUnauthorized,
			body:             `{"result":null,"success":false,"errors":[{"code":10000,"message":"Authentication error"}],"messages":[]}`,
			wantUnauthorized: true,
			wantInErr:        []string{"401", "[10000] Authentication error"},
		},
		{
			name:             "forbidden",
			status:           http.StatusForbidden,
			body:             `{"success":false,"errors":[{"code":1002,"message":"forbidden"}],"messages":[],"result":null}`,
			wantUnauthorized: true,
			wantInErr:        []string{"403"},
		},
		{
			name:      "rate limited",
			status:    http.StatusTooManyRequests,
			body:      `{"success":false,"errors":[{"code":1003,"message":"rate limited"}],"messages":[],"result":null}`,
			wantInErr: []string{"429", "[1003]"},
		},
		{
			name:      "server error with html body",
			status:    http.StatusBadGateway,
			body:      `<html><body>502 Bad Gateway</body></html>`,
			wantInErr: []string{"502 Bad Gateway"},
		},
		{
			name:      "success false with 200",
			status:    http.StatusOK,
			body:      `{"success":false,"errors":[{"code":1004,"message":"first problem"},{"code":1005,"message":"second problem"}],"messages":[],"result":null}`,
			wantInErr: []string{"[1004] first problem; [1005] second problem"},
		},
		{
			name:      "malformed json",
			status:    http.StatusOK,
			body:      `{"success":true,`,
			wantInErr: []string{"decoding /messages/pull response"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := fakeAPI(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.status)
				io.WriteString(w, tt.body)
			})

			_, err := c.Pull(t.Context(), 10, 30*time.Second)
			if err == nil {
				t.Fatal("Pull() error = nil, want error")
			}
			if got := errors.Is(err, ErrUnauthorized); got != tt.wantUnauthorized {
				t.Errorf("errors.Is(err, ErrUnauthorized) = %v, want %v (err = %v)", got, tt.wantUnauthorized, err)
			}
			// only a refused token is worth stopping the service for
			if got := errors.Is(err, consumer.ErrFatal); got != tt.wantUnauthorized {
				t.Errorf("errors.Is(err, consumer.ErrFatal) = %v, want %v (err = %v)", got, tt.wantUnauthorized, err)
			}
			for _, s := range tt.wantInErr {
				if !strings.Contains(err.Error(), s) {
					t.Errorf("error = %q, want it to contain %q", err, s)
				}
			}
			if strings.Contains(err.Error(), testToken) {
				t.Errorf("error = %q leaks the API token", err)
			}
		})
	}
}

func TestAckReportsErrors(t *testing.T) {
	c := fakeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, `{"success":false,"errors":[{"code":1002,"message":"forbidden"}],"messages":[],"result":null}`)
	})

	err := c.Ack(t.Context(), []string{"lease-1"}, nil)
	if !errors.Is(err, ErrUnauthorized) {
		t.Errorf("Ack() error = %v, want ErrUnauthorized", err)
	}
}

func TestPullTimesOut(t *testing.T) {
	c := fakeAPI(t, func(w http.ResponseWriter, r *http.Request) {
		// read the body so the server notices when the client hangs up
		io.Copy(io.Discard, r.Body)
		select {
		case <-r.Context().Done():
		case <-time.After(5 * time.Second):
		}
	})
	c.http.Timeout = 50 * time.Millisecond

	start := time.Now()
	_, err := c.Pull(t.Context(), 10, 30*time.Second)
	if err == nil {
		t.Fatal("Pull() error = nil, want timeout error")
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("Pull() took %v, want it to give up after about 50ms", elapsed)
	}
}

func TestDecodeBody(t *testing.T) {
	tests := []struct {
		name        string
		contentType string
		body        string
		want        string
	}{
		{"json is as is", "json", `{"a":1}`, `{"a":1}`},
		{"json that is also valid base64 is as is", "json", `1234`, `1234`},
		{"json as base64, as documented", "json", base64.StdEncoding.EncodeToString([]byte(`{"a":1}`)), `{"a":1}`},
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
