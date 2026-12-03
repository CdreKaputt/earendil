package notify

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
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
		TLS:  config.TLSNone,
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

// fakeSMTPServer accepts SMTP connections on a free local port, answers
// RCPT TO with rcptReply and every other command with success, and
// returns the port.
func fakeSMTPServer(t *testing.T, rcptReply string) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	t.Cleanup(func() { ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return // listener closed
			}
			go serveSMTP(conn, rcptReply)
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

func serveSMTP(conn net.Conn, rcptReply string) {
	defer conn.Close()
	reply := func(s string) { fmt.Fprintf(conn, "%s\r\n", s) }
	r := bufio.NewReader(conn)

	reply("220 fake ESMTP")
	inData := false
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return
		}
		if inData {
			if line == ".\r\n" {
				inData = false
				reply("250 OK")
			}
			continue
		}
		cmd := strings.ToUpper(strings.TrimSpace(line))
		switch {
		case strings.HasPrefix(cmd, "EHLO"):
			reply("250 fake")
		case strings.HasPrefix(cmd, "RCPT"):
			reply(rcptReply)
		case cmd == "DATA":
			inData = true
			reply("354 go ahead")
		case cmd == "QUIT":
			reply("221 bye")
			return
		default:
			reply("250 OK")
		}
	}
}

// closedPort returns a local port with nothing listening on it.
func closedPort(t *testing.T) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	return port
}

func TestSMTPSenderPermanentErrors(t *testing.T) {
	tests := []struct {
		name          string
		rcptReply     string // empty means no server is listening
		to            string
		wantErr       bool
		wantPermanent bool
	}{
		{"accepted", "250 OK", "owner@example.com", false, false},
		{"recipient rejected", "550 5.1.1 no such user", "owner@example.com", true, true},
		{"recipient deferred", "450 4.2.1 mailbox busy", "owner@example.com", true, false},
		{"server unreachable", "", "owner@example.com", true, false},
		{"invalid address", "250 OK", "not an address", true, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			port := closedPort(t)
			if tt.rcptReply != "" {
				port = fakeSMTPServer(t, tt.rcptReply)
			}
			sender, err := NewSMTPSender(config.SMTP{
				Host: "127.0.0.1",
				Port: port,
				From: "Earendil <noreply@example.com>",
				TLS:  config.TLSNone,
			})
			if err != nil {
				t.Fatalf("NewSMTPSender() error = %v", err)
			}

			err = sender.Send(t.Context(), Email{To: tt.to, Subject: "test", Body: "hi\n"})
			if (err != nil) != tt.wantErr {
				t.Fatalf("Send() error = %v, wantErr %v", err, tt.wantErr)
			}
			if got := errors.Is(err, ErrPermanent); got != tt.wantPermanent {
				t.Errorf("errors.Is(err, ErrPermanent) = %v, want %v (err = %v)", got, tt.wantPermanent, err)
			}
		})
	}
}

// TestSMTPSenderImplicitTLS checks that implicit mode opens with a TLS
// handshake instead of waiting for the server's plain-text greeting.
func TestSMTPSenderImplicitTLS(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listening: %v", err)
	}
	t.Cleanup(func() { ln.Close() })

	firstByte := make(chan byte, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.SetReadDeadline(time.Now().Add(2 * time.Second))
		b := make([]byte, 1)
		if _, err := conn.Read(b); err == nil {
			firstByte <- b[0]
		}
	}()

	sender, err := NewSMTPSender(config.SMTP{
		Host: "127.0.0.1",
		Port: ln.Addr().(*net.TCPAddr).Port,
		From: "Earendil <noreply@example.com>",
		TLS:  config.TLSImplicit,
	})
	if err != nil {
		t.Fatalf("NewSMTPSender() error = %v", err)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	// the fake server cannot finish a handshake, so Send fails; only the
	// first byte matters
	_ = sender.Send(ctx, Email{To: "owner@example.com", Subject: "test", Body: "hi\n"})

	select {
	case b := <-firstByte:
		const tlsHandshake = 0x16
		if b != tlsHandshake {
			t.Errorf("first byte = %#x, want TLS handshake %#x", b, tlsHandshake)
		}
	default:
		t.Fatal("client sent nothing; want a TLS handshake")
	}
}

func TestNewSMTPSenderRejectsUnknownTLSMode(t *testing.T) {
	_, err := NewSMTPSender(config.SMTP{Host: "localhost", Port: 25, From: "noreply@example.com"})
	if err == nil {
		t.Fatal("NewSMTPSender() error = nil, want error for empty TLS mode")
	}
}
