package notify

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os"
	"testing"
	"time"
	"uuid"

	"github.com/CdreKaputt/earendil/internal/config"
)

// mailpitMessage is the part of Mailpit's message summary the test reads.
type mailpitMessage struct {
	Subject string
	To      []struct{ Address string }
	ReplyTo []struct{ Address string }
}

// findMailpitMessage searches Mailpit for a message with subject,
// retrying briefly while it arrives. It returns nil if none is found.
func findMailpitMessage(t *testing.T, baseURL, subject string) *mailpitMessage {
	t.Helper()
	query := url.Values{"query": {fmt.Sprintf("subject:%q", subject)}}
	searchURL := baseURL + "/api/v1/search?" + query.Encode()

	for range 20 {
		resp, err := http.Get(searchURL)
		if err != nil {
			t.Fatalf("searching Mailpit: %v", err)
		}
		var result struct {
			Messages []mailpitMessage `json:"messages"`
		}
		err = json.NewDecoder(resp.Body).Decode(&result)
		resp.Body.Close()
		if err != nil {
			t.Fatalf("decoding Mailpit response: %v", err)
		}
		if len(result.Messages) > 0 {
			return &result.Messages[0]
		}
		time.Sleep(100 * time.Millisecond)
	}
	return nil
}

func TestSMTPSenderDeliversToMailpit(t *testing.T) {
	mailpitURL := os.Getenv("MAILPIT_URL")
	if mailpitURL == "" {
		t.Skip("MAILPIT_URL not set; skipping Mailpit test")
	}

	sender, err := NewSMTPSender(config.SMTP{
		Host: "localhost",
		Port: 1025,
		From: "Earendil <noreply@example.com>",
		TLS:  false,
	})
	if err != nil {
		t.Fatalf("NewSMTPSender() error = %v", err)
	}

	subject := "earendil test " + uuid.New().String()
	err = sender.Send(t.Context(), Email{
		To:      "owner@example.com",
		ReplyTo: "ada@example.org",
		Subject: subject,
		Body:    "name: Ada\n",
	})
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}

	got := findMailpitMessage(t, mailpitURL, subject)
	if got == nil {
		t.Fatalf("no message with subject %q in Mailpit", subject)
	}
	if len(got.To) != 1 || got.To[0].Address != "owner@example.com" {
		t.Errorf("To = %+v, want owner@example.com", got.To)
	}
	if len(got.ReplyTo) != 1 || got.ReplyTo[0].Address != "ada@example.org" {
		t.Errorf("ReplyTo = %+v, want ada@example.org", got.ReplyTo)
	}
}
