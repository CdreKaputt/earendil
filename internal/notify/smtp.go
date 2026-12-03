package notify

import (
	"context"
	"errors"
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
	opts := []mail.Option{
		mail.WithPort(cfg.Port),
		mail.WithTimeout(15 * time.Second),
	}
	switch cfg.TLS {
	case config.TLSStartTLS:
		opts = append(opts, mail.WithTLSPolicy(mail.TLSMandatory))
	case config.TLSImplicit:
		opts = append(opts, mail.WithSSL())
	case config.TLSNone:
		opts = append(opts, mail.WithTLSPolicy(mail.NoTLS))
	default:
		return nil, fmt.Errorf("unknown SMTP TLS mode %q", cfg.TLS)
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
		return fmt.Errorf("%w: setting to address: %w", ErrPermanent, err)
	}
	if e.ReplyTo != "" {
		if err := msg.ReplyTo(e.ReplyTo); err != nil {
			return fmt.Errorf("setting reply-to address: %w", err)
		}
	}
	msg.Subject(e.Subject)
	msg.SetBodyString(mail.TypeTextPlain, e.Body)

	if err := s.client.DialAndSendWithContext(ctx, msg); err != nil {
		if rejectedRecipient(err) {
			return fmt.Errorf("%w: sending via SMTP: %w", ErrPermanent, err)
		}
		return fmt.Errorf("sending via SMTP: %w", err)
	}
	return nil
}

// rejectedRecipient reports whether err is the server refusing the
// recipient with a 5xx reply, which no retry will fix. Anything else,
// including network errors and 4xx replies, is worth retrying.
// SendError.IsTemp is no help here: it is false for network errors too.
func rejectedRecipient(err error) bool {
	var sendErr *mail.SendError
	if !errors.As(err, &sendErr) || sendErr.Reason != mail.ErrSMTPRcptTo {
		return false
	}
	code := sendErr.ErrorCode()
	return code >= 500 && code <= 599
}
