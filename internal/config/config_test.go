package config

import (
	"bytes"
	"log/slog"
	"maps"
	"strings"
	"testing"
)

func TestLoad(t *testing.T) {
	const dsn = "postgres://localhost/earendil"
	const from = "Earendil <noreply@example.com>"

	// required holds the minimum env Load accepts.
	required := map[string]string{
		"DATABASE_URL": dsn,
		"SMTP_HOST":    "smtp.example.com",
		"SMTP_FROM":    from,
	}
	// with returns required plus overrides; an override of "" unsets a key.
	with := func(overrides map[string]string) map[string]string {
		env := maps.Clone(required)
		maps.Copy(env, overrides)
		return env
	}

	defaults := Config{
		DatabaseURL: dsn,
		AdminAddr:   "127.0.0.1:8080",
		LogLevel:    slog.LevelInfo,
		SMTP: SMTP{
			Host: "smtp.example.com",
			Port: 587,
			From: from,
			TLS:  TLSStartTLS,
		},
		Queue: Queue{Kind: QueueDev},
	}

	tests := []struct {
		name    string
		env     map[string]string
		want    Config
		wantErr []string
	}{
		{
			name: "defaults",
			env:  required,
			want: defaults,
		},
		{
			name: "overrides",
			env: with(map[string]string{
				"ADMIN_ADDR":    "127.0.0.1:9090",
				"LOG_LEVEL":     "debug",
				"SMTP_PORT":     "1025",
				"SMTP_USERNAME": "relay-user",
				"SMTP_PASSWORD": "relay-pass",
				"SMTP_TLS":      "none",
			}),
			want: Config{
				DatabaseURL: dsn,
				AdminAddr:   "127.0.0.1:9090",
				LogLevel:    slog.LevelDebug,
				SMTP: SMTP{
					Host:     "smtp.example.com",
					Port:     1025,
					Username: "relay-user",
					Password: "relay-pass",
					From:     from,
					TLS:      TLSNone,
				},
				Queue: Queue{Kind: QueueDev},
			},
		},
		{
			name: "implicit tls defaults to port 465",
			env:  with(map[string]string{"SMTP_TLS": "implicit"}),
			want: Config{
				DatabaseURL: dsn,
				AdminAddr:   "127.0.0.1:8080",
				LogLevel:    slog.LevelInfo,
				SMTP: SMTP{
					Host: "smtp.example.com",
					Port: 465,
					From: from,
					TLS:  TLSImplicit,
				},
				Queue: Queue{Kind: QueueDev},
			},
		},
		{
			name: "cloudflare queue",
			env: with(map[string]string{
				"QUEUE":         "cloudflare",
				"CF_ACCOUNT_ID": "acct123",
				"CF_QUEUE_ID":   "queue456",
				"CF_API_TOKEN":  "cf-token",
			}),
			want: func() Config {
				c := defaults
				c.Queue = Queue{Kind: QueueCloudflare, AccountID: "acct123", QueueID: "queue456", Token: "cf-token"}
				return c
			}(),
		},
		{
			name: "cloudflare settings ignored for dev queue",
			env:  with(map[string]string{"CF_ACCOUNT_ID": "acct123", "CF_API_TOKEN": "cf-token"}),
			want: defaults,
		},
		{
			name: "empty admin addr falls back to localhost",
			env:  with(map[string]string{"ADMIN_ADDR": ""}),
			want: defaults,
		},
		{
			name:    "missing required settings",
			env:     map[string]string{},
			wantErr: []string{"DATABASE_URL", "SMTP_HOST", "SMTP_FROM"},
		},
		{
			name:    "reports every error at once",
			env:     with(map[string]string{"LOG_LEVEL": "loud", "SMTP_PORT": "99999", "SMTP_TLS": "maybe"}),
			wantErr: []string{"LOG_LEVEL", "SMTP_PORT", "SMTP_TLS"},
		},
		{
			name:    "old boolean tls setting",
			env:     with(map[string]string{"SMTP_TLS": "true"}),
			wantErr: []string{"SMTP_TLS"},
		},
		{
			name:    "cloudflare queue missing settings",
			env:     with(map[string]string{"QUEUE": "cloudflare"}),
			wantErr: []string{"CF_ACCOUNT_ID", "CF_QUEUE_ID", "CF_API_TOKEN"},
		},
		{
			name:    "unknown queue",
			env:     with(map[string]string{"QUEUE": "sqs"}),
			wantErr: []string{"QUEUE"},
		},
		{
			name:    "username without password",
			env:     with(map[string]string{"SMTP_USERNAME": "relay-user"}),
			wantErr: []string{"SMTP_USERNAME and SMTP_PASSWORD"},
		},
		{
			name:    "invalid from address",
			env:     with(map[string]string{"SMTP_FROM": "not an address"}),
			wantErr: []string{"SMTP_FROM"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, k := range []string{
				"DATABASE_URL", "ADMIN_ADDR", "LOG_LEVEL",
				"SMTP_HOST", "SMTP_PORT", "SMTP_USERNAME", "SMTP_PASSWORD", "SMTP_FROM", "SMTP_TLS",
				"QUEUE", "CF_ACCOUNT_ID", "CF_QUEUE_ID", "CF_API_TOKEN",
			} {
				t.Setenv(k, "")
			}
			for k, v := range tt.env {
				t.Setenv(k, v)
			}

			got, err := Load()

			if len(tt.wantErr) > 0 {
				if err == nil {
					t.Fatalf("Load() error = nil, want error containing %q", tt.wantErr)
				}
				for _, s := range tt.wantErr {
					if !strings.Contains(err.Error(), s) {
						t.Errorf("Load() error = %q, want it to contain %q", err, s)
					}
				}
				return
			}

			if err != nil {
				t.Fatalf("Load() unexpected error: %v", err)
			}
			if got != tt.want {
				t.Errorf("Load() = %+v, want %+v", got, tt.want)
			}
		})
	}
}

func TestConfigLogValueRedactsPassword(t *testing.T) {
	tests := []struct {
		name string
		cfg  Config
	}{
		{"database url form", Config{DatabaseURL: "postgres://earendil:hunter2@localhost:5432/earendil"}},
		{"database key value form", Config{DatabaseURL: "host=localhost user=earendil password=hunter2"}},
		{"smtp password", Config{SMTP: SMTP{Username: "relay-user", Password: "hunter2"}}},
		{"queue api token", Config{Queue: Queue{Kind: QueueCloudflare, AccountID: "acct123", QueueID: "queue456", Token: "hunter2"}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&buf, nil))

			logger.Info("test", "config", tt.cfg)

			if strings.Contains(buf.String(), "hunter2") {
				t.Errorf("password leaked into log output: %s", buf.String())
			}
		})
	}
}
