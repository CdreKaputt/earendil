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
}

type SMTP struct {
	Host     string
	Port     int
	Username string // empty means no auth
	Password string
	From     string
	TLS      bool // require STARTTLS; disable only for local Mailpit
}

// Load reads Config from environment variables. It reports every
// problem at once rather than stopping at the first.
func Load() (Config, error) {
	cfg := Config{
		AdminAddr: "127.0.0.1:8080",
		LogLevel:  slog.LevelInfo,
		SMTP: SMTP{
			Port: 587,
			TLS:  true,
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

	if v := os.Getenv("SMTP_TLS"); v != "" {
		tls, err := strconv.ParseBool(v)
		if err != nil {
			errs = append(errs, fmt.Errorf("SMTP_TLS: %q is not true or false", v))
		} else {
			cfg.SMTP.TLS = tls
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
// leaks the database or SMTP password.
func (c Config) LogValue() slog.Value {
	return slog.GroupValue(
		slog.String("database_url", redactURL(c.DatabaseURL)),
		slog.String("admin_addr", c.AdminAddr),
		slog.String("log_level", c.LogLevel.String()),
		slog.Group("smtp",
			slog.String("host", c.SMTP.Host),
			slog.Int("port", c.SMTP.Port),
			slog.String("from", c.SMTP.From),
			slog.Bool("tls", c.SMTP.TLS),
			slog.Bool("auth", c.SMTP.Username != ""),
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
