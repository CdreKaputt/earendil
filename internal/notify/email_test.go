package notify

import (
	"strings"
	"testing"
	"time"

	"github.com/CdreKaputt/earendil/internal/store"
)

func TestBuildEmail(t *testing.T) {
	row := store.ListDueNotificationsRow{
		ID:         1,
		Recipient:  "owner@example.com",
		SiteID:     "dev-site",
		FormID:     "contact",
		Fields:     []byte(`{"message":"Hi","name":"Ada","email":"ada@example.org","zip":"80302"}`),
		ReceivedAt: time.Date(2026, 10, 26, 15, 4, 5, 0, time.UTC),
		Config: []byte(`{"forms":{"contact":{
			"recipients":["owner@example.com"],
			"subject":"New lead",
			"replyToField":"email",
			"fieldOrder":["name","email","message"]}}}`),
	}

	got, err := buildEmail(row)
	if err != nil {
		t.Fatalf("buildEmail() error = %v", err)
	}

	if got.To != "owner@example.com" || got.Subject != "New lead" || got.ReplyTo != "ada@example.org" {
		t.Errorf("buildEmail() headers = to %q, subject %q, reply-to %q", got.To, got.Subject, got.ReplyTo)
	}
	wantBody := "name: Ada\nemail: ada@example.org\nmessage: Hi\nzip: 80302\n"
	if !strings.HasSuffix(got.Body, wantBody) {
		t.Errorf("buildEmail() body =\n%s\nwant it to end with\n%s", got.Body, wantBody)
	}
}

func TestReplyTo(t *testing.T) {
	tests := []struct {
		name   string
		fields map[string]any
		field  string
		want   string
	}{
		{"valid address", map[string]any{"email": "ada@example.org"}, "email", "ada@example.org"},
		{"display name is stripped", map[string]any{"email": "Ada <ada@example.org>"}, "email", "ada@example.org"},
		{"no reply field configured", map[string]any{"email": "ada@example.org"}, "", ""},
		{"field missing", map[string]any{}, "email", ""},
		{"not a string", map[string]any{"email": 42}, "email", ""},
		{"not an address", map[string]any{"email": "nope"}, "email", ""},
		{"header injection attempt", map[string]any{"email": "a@example.org\r\nBcc: victim@example.com"}, "email", ""},
		{"multiple addresses", map[string]any{"email": "a@example.org, b@example.org"}, "email", ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := replyTo(tt.fields, tt.field); got != tt.want {
				t.Errorf("replyTo() = %q, want %q", got, tt.want)
			}
		})
	}
}
