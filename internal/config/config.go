package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/mail"
	"net/url"
	"os"
	"strconv"
)

// Config holds all runtime settings, read from the environment at startup.
type Config struct {
	DatabaseURL string
	AdminAddr   string
	LogLevel    slog.Level
	SMTP        SMTP
	Queue       Queue
}

type SMTP struct {
	Host     string
	Port     int
	Username string // empty means no auth
	Password string
	From     string
	TLS      TLSMode
}

// Queue says where submissions are read from.
type Queue struct {
	Kind      QueueKind
	AccountID string // the rest are only used by QueueCloudflare
	QueueID   string
	Token     string
}

// QueueKind is which queue implementation to use.
type QueueKind string

const (
	QueueDev        QueueKind = "dev"        // in-memory queue seeded with a sample message
	QueueCloudflare QueueKind = "cloudflare" // a Cloudflare Queue, read over its HTTP pull API
)

// TLSMode is how the connection to the SMTP server is encrypted.
type TLSMode string

const (
	TLSStartTLS TLSMode = "starttls" // upgrade a plain connection, usually on port 587
	TLSImplicit TLSMode = "implicit" // TLS from the first byte, usually on port 465
	TLSNone     TLSMode = "none"     // no encryption; only for local Mailpit
)

// Load reads Config from environment variables. It reports every
// problem at once rather than stopping at the first.
func Load() (Config, error) {
	cfg := Config{
		AdminAddr: "127.0.0.1:8080",
		LogLevel:  slog.LevelInfo,
		SMTP: SMTP{
			TLS: TLSStartTLS,
		},
		Queue: Queue{
			Kind: QueueDev,
		},
	}
	var errs []error

	if v := os.Getenv("DATABASE_URL"); v != "" {
		cfg.DatabaseURL = v
	} else {
		errs = append(errs, errors.New("DATABASE_URL is required"))
	}

	if v := os.Getenv("ADMIN_ADDR"); v != "" {
		cfg.AdminAddr = v
	}

	if v := os.Getenv("LOG_LEVEL"); v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			errs = append(errs, fmt.Errorf("LOG_LEVEL: %w", err))
		}
	}

	if v := os.Getenv("SMTP_HOST"); v != "" {
		cfg.SMTP.Host = v
	} else {
		errs = append(errs, errors.New("SMTP_HOST is required"))
	}

	if v := os.Getenv("SMTP_TLS"); v != "" {
		switch mode := TLSMode(v); mode {
		case TLSStartTLS, TLSImplicit, TLSNone:
			cfg.SMTP.TLS = mode
		default:
			errs = append(errs, fmt.Errorf("SMTP_TLS: %q is not starttls, implicit or none", v))
		}
	}

	// the default port follows the TLS mode
	cfg.SMTP.Port = 587
	if cfg.SMTP.TLS == TLSImplicit {
		cfg.SMTP.Port = 465
	}
	if v := os.Getenv("SMTP_PORT"); v != "" {
		port, err := strconv.Atoi(v)
		if err != nil || port < 1 || port > 65535 {
			errs = append(errs, fmt.Errorf("SMTP_PORT: %q is not a valid port", v))
		} else {
			cfg.SMTP.Port = port
		}
	}

	cfg.SMTP.Username = os.Getenv("SMTP_USERNAME")
	cfg.SMTP.Password = os.Getenv("SMTP_PASSWORD")
	if (cfg.SMTP.Username == "") != (cfg.SMTP.Password == "") {
		errs = append(errs, errors.New("SMTP_USERNAME and SMTP_PASSWORD must be set together"))
	}

	if v := os.Getenv("SMTP_FROM"); v == "" {
		errs = append(errs, errors.New("SMTP_FROM is required"))
	} else if _, err := mail.ParseAddress(v); err != nil {
		errs = append(errs, fmt.Errorf("SMTP_FROM: %w", err))
	} else {
		cfg.SMTP.From = v
	}

	if v := os.Getenv("QUEUE"); v != "" {
		switch kind := QueueKind(v); kind {
		case QueueDev, QueueCloudflare:
			cfg.Queue.Kind = kind
		default:
			errs = append(errs, fmt.Errorf("QUEUE: %q is not dev or cloudflare", v))
		}
	}
	if cfg.Queue.Kind == QueueCloudflare {
		cfg.Queue.AccountID = os.Getenv("CF_ACCOUNT_ID")
		cfg.Queue.QueueID = os.Getenv("CF_QUEUE_ID")
		cfg.Queue.Token = os.Getenv("CF_API_TOKEN")
		for _, setting := range []struct{ name, value string }{
			{"CF_ACCOUNT_ID", cfg.Queue.AccountID},
			{"CF_QUEUE_ID", cfg.Queue.QueueID},
			{"CF_API_TOKEN", cfg.Queue.Token},
		} {
			if setting.value == "" {
				errs = append(errs, fmt.Errorf("%s is required when QUEUE is cloudflare", setting.name))
			}
		}
	}

	if err := errors.Join(errs...); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// Check to ensure Config includes LogValue() method
// Config must satisfy slog.LogValuer so logging it never leaks passwords
var _ slog.LogValuer = Config{}

// LogValue implements slog.LogValuer, so logging a Config never
// leaks the database or SMTP password or the queue's API token.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("database_url", redactURL(c.DatabaseURL)),
		slog.String("admin_addr", c.AdminAddr),
		slog.String("log_level", c.LogLevel.String()),
		slog.Group("smtp",
			slog.String("host", c.SMTP.Host),
			slog.Int("port", c.SMTP.Port),
			slog.String("from", c.SMTP.From),
			slog.String("tls", string(c.SMTP.TLS)),
			slog.Bool("auth", c.SMTP.Username != ""),
		),
		slog.Group("queue",
			slog.String("kind", string(c.Queue.Kind)),
			slog.String("account_id", c.Queue.AccountID),
			slog.String("queue_id", c.Queue.QueueID),
			slog.Bool("token", c.Queue.Token != ""),
		),
	)
}

func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme == "" {
		return "[redacted]"
	}
	return u.Redacted()
}
