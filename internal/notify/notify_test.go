package notify

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/jackc/pgx/v5/pgxpool"
)

func TestRetryDelay(t *testing.T) {
	tests := []struct {
		attempts int32
		want     time.Duration
	}{
		{0, time.Minute},
		{1, 2 * time.Minute},
		{2, 4 * time.Minute},
		{5, 32 * time.Minute},
		{6, time.Hour},
		{9, time.Hour},
		{1000, time.Hour},
	}
	for _, tt := range tests {
		if got := retryDelay(tt.attempts); got != tt.want {
			t.Errorf("retryDelay(%d) = %v, want %v", tt.attempts, got, tt.want)
		}
	}
}

// fakeSender records what it is asked to send and returns err.
type fakeSender struct {
	err  error
	sent []Email
}

func (s *fakeSender) Send(ctx context.Context, e Email) error {
	s.sent = append(s.sent, e)
	return s.err
}

// newTestNotifier connects to DATABASE_URL, or skips the test if it is unset.
func newTestNotifier(t *testing.T, sender Sender) (*Notifier, *pgxpool.Pool) {
	t.Helper()

	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL not set; skipping integration test")
	}

	pool, err := pgxpool.New(t.Context(), dsn)
	if err != nil {
		t.Fatalf("creating pool: %v", err)
	}
	t.Cleanup(pool.Close)

	logger := slog.New(slog.NewTextHandler(t.Output(), nil))
	return New(pool, sender, logger), pool
}

// createNotification inserts a test site with one entry and one pending
// notification that has already had attempts tries, and removes them
// when the test ends. It returns the notification's ID.
func createNotification(t *testing.T, pool *pgxpool.Pool, attempts int) int64 {
	t.Helper()
	siteID := "test-" + uuid.New().String()[:8]

	var id int64
	err := pool.QueryRow(t.Context(), `
		WITH site AS (
			INSERT INTO sites (id, allowed_recipient_domains)
			VALUES ($1, '{example.com}')
			RETURNING id
		), cfg AS (
			INSERT INTO site_config_versions (site_id, version, config, content_hash, source)
			SELECT id, 1, '{"forms":{"contact":{"recipients":["owner@example.com"],"subject":"New lead"}}}', 'test', 'manual'
			FROM site
			RETURNING site_id, version
		), entry AS (
			INSERT INTO entries (site_id, form_id, fields, idempotency_key, config_version, received_at)
			SELECT site_id, 'contact', '{"name":"Ada"}', gen_random_uuid(), version, now()
			FROM cfg
			RETURNING id
		)
		INSERT INTO notifications (entry_id, recipient, attempts)
		SELECT id, 'owner@example.com', $2 FROM entry
		RETURNING id`,
		siteID, attempts).Scan(&id)
	if err != nil {
		t.Fatalf("inserting notification: %v", err)
	}
	t.Cleanup(func() {
		ctx := context.Background()
		if _, err := pool.Exec(ctx, `DELETE FROM entries WHERE site_id = $1`, siteID); err != nil {
			t.Errorf("cleanup entries: %v", err)
		}
		if _, err := pool.Exec(ctx, `DELETE FROM sites WHERE id = $1`, siteID); err != nil {
			t.Errorf("cleanup site: %v", err)
		}
	})
	return id
}

// deliverOne delivers only notification id, so other due rows in the
// database are never touched.
func deliverOne(t *testing.T, n *Notifier, id int64) {
	t.Helper()
	rows, err := n.queries.ListDueNotifications(t.Context(), 1000)
	if err != nil {
		t.Fatalf("listing due notifications: %v", err)
	}
	for _, row := range rows {
		if row.ID == id {
			if err := n.deliver(t.Context(), row); err != nil {
				t.Fatalf("deliver() error = %v", err)
			}
			return
		}
	}
	t.Fatalf("notification %d is not due", id)
}

// notificationState is what deliver records on a notification row.
type notificationState struct {
	status    string
	attempts  int
	lastError string
	sent      bool
	retryIn   float64 // seconds until next_attempt_at
}

func loadState(t *testing.T, pool *pgxpool.Pool, id int64) notificationState {
	t.Helper()
	var s notificationState
	err := pool.QueryRow(t.Context(), `
		SELECT status, attempts, coalesce(last_error, ''), sent_at IS NOT NULL,
		       extract(epoch FROM next_attempt_at - now())::float8
		FROM notifications WHERE id = $1`, id).
		Scan(&s.status, &s.attempts, &s.lastError, &s.sent, &s.retryIn)
	if err != nil {
		t.Fatalf("loading notification %d: %v", id, err)
	}
	return s
}

func TestDeliverMarksSent(t *testing.T) {
	sender := &fakeSender{}
	n, pool := newTestNotifier(t, sender)
	id := createNotification(t, pool, 0)

	deliverOne(t, n, id)

	got := loadState(t, pool, id)
	if got.status != "sent" || !got.sent || got.attempts != 0 {
		t.Errorf("state = %+v, want sent with 0 attempts", got)
	}
	if len(sender.sent) != 1 || sender.sent[0].To != "owner@example.com" {
		t.Errorf("sent = %+v, want one email to owner@example.com", sender.sent)
	}
}

func TestDeliverSchedulesRetryOnTemporaryFailure(t *testing.T) {
	sender := &fakeSender{err: errors.New("connection refused")}
	n, pool := newTestNotifier(t, sender)
	id := createNotification(t, pool, 0)

	deliverOne(t, n, id)

	got := loadState(t, pool, id)
	if got.status != "pending" || got.attempts != 1 {
		t.Errorf("state = %+v, want pending with 1 attempt", got)
	}
	if !strings.Contains(got.lastError, "connection refused") {
		t.Errorf("last_error = %q, want it to contain %q", got.lastError, "connection refused")
	}
	// next_attempt_at is about a minute out; allow for slow test runs
	if got.retryIn < 55 || got.retryIn > 60 {
		t.Errorf("retry in %.1fs, want about 60s", got.retryIn)
	}
}

func TestDeliverMarksFailed(t *testing.T) {
	tests := []struct {
		name     string
		attempts int
		err      error
	}{
		{"attempts used up", maxAttempts - 1, errors.New("connection refused")},
		{"permanent error", 0, fmt.Errorf("%w: mailbox unavailable", ErrPermanent)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			n, pool := newTestNotifier(t, &fakeSender{err: tt.err})
			id := createNotification(t, pool, tt.attempts)

			deliverOne(t, n, id)

			got := loadState(t, pool, id)
			if got.status != "failed" || got.attempts != tt.attempts+1 {
				t.Errorf("state = %+v, want failed with %d attempts", got, tt.attempts+1)
			}
			if got.lastError != tt.err.Error() {
				t.Errorf("last_error = %q, want %q", got.lastError, tt.err.Error())
			}
		})
	}
}
