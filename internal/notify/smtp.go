package notify

import (
	"context"
	"fmt"
	"time"

	"github.com/CdreKaputt/earendil/internal/config"
	"github.com/wneessen/go-mail"
)

// SMTPSender delivers email through an SMPT server: a transactional
// relay in production, or Mailpit in development.
type SMTPSender struct {
	client *mail.Client
	from   string
}

var _ Sender = (*SMTPSender)(nil)

// NewSMTPSender returns a Sender for the server described by cfg.
// It does not connect; each send dials the server.
func NewSMTPSender(cfg config.SMTP) (*SMTPSender, error) {
	policy := mail.TLSMandatory
	if !cfg.TLS {
		policy = mail.NoTLS
	}
	opts := []mail.Option{
		mail.WithPort(cfg.Port),
		mail.WithTLSPolicy(policy),
		mail.WithTimeout(15 * time.Second),
	}
	if cfg.Username != "" {
		opts = append(opts,
			mail.WithSMTPAuth(mail.SMTPAuthAutoDiscover),
			mail.WithUsername(cfg.Username),
			mail.WithPassword(cfg.Password),
		)
	}

	client, err := mail.NewClient(cfg.Host, opts...)
	if err != nil {
		return nil, fmt.Errorf("creating SMTP client: %w", err)
	}
	return &SMTPSender{client: client, from: cfg.From}, nil
}

// Send delivers e as a plain-text message.
func (s *SMTPSender) Send(ctx context.Context, e Email) error {
	msg := mail.NewMsg()
	if err := msg.From(s.from); err != nil {
		return fmt.Errorf("setting from address: %w", err)
	}
	if err := msg.To(e.To); err != nil {
		return fmt.Errorf("setting to address: %w", err)
	}
	if e.ReplyTo != "" {
		if err := msg.ReplyTo(e.ReplyTo); err != nil {
			return fmt.Errorf("setting reply-to address: %w", err)
		}
	}
	msg.Subject(e.Subject)
	msg.SetBodyString(mail.TypeTextPlain, e.Body)

	if err := s.client.DialAndSendWithContext(ctx, msg); err != nil {
		return fmt.Errorf("sending via SMTP: %w", err)
	}
	return nil
}
