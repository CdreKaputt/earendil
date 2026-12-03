// Package notify sends the emails queued in the notifications table
// (the transactional outbox) that ingest.Accept writes.
package notify

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/CdreKaputt/earendil/internal/store"
)

// ErrPermanent marks a failure that retrying cannot fix, such as a
// rejected recipient. The notification is marked failed straight away.
var ErrPermanent = errors.New("permanent failure")

// maxAttempts is how many sends a notification gets before it is
// marked failed.
const maxAttempts = 10

// Email is one message ready to hand to a Sender.
type Email struct {
	To      string
	ReplyTo string // empty if the submission has no usable reply address
	Subject string
	Body    string
}

// Sender delivers an Email
type Sender interface {
	Send(ctx context.Context, e Email) error
}

// Notifier polls for due notifications and sends them
type Notifier struct {
	queries      *store.Queries
	sender       Sender
	logger       *slog.Logger
	batchSize    int
	pollInterval time.Duration
}

// New returns a Notifier that reads from pool and delivers with sender
func New(pool *pgxpool.Pool, sender Sender, logger *slog.Logger) *Notifier {
	return &Notifier{
		queries:      store.New(pool),
		sender:       sender,
		logger:       logger,
		batchSize:    10,
		pollInterval: 5 * time.Second,
	}
}

// Run sends due notifications until ctx is canceled. It returns nil on
// a clean shutdown.
func (n *Notifier) Run(ctx context.Context) error {
	n.logger.Info("notifier started")
	for {
		if err := n.processBatch(ctx); err != nil {
			n.logger.Error("processing notifications", "err", err)
		}

		select {
		case <-ctx.Done():
			n.logger.Info("notifier stopped")
			return nil
		case <-time.After(n.pollInterval):
		}
	}
}

// processBatch sends one batch of due notifications.
func (n *Notifier) processBatch(ctx context.Context) error {
	rows, err := n.queries.ListDueNotifications(ctx, int32(n.batchSize))
	if err != nil {
		return fmt.Errorf("listing due notifications: %w", err)
	}

	for _, row := range rows {
		if err := n.deliver(ctx, row); err != nil {
			return err
		}
	}
	return nil
}

// deliver sends one notification and records the outcome. It returns an
// error only if the outcome could not be saved.
func (n *Notifier) deliver(ctx context.Context, row store.ListDueNotificationsRow) error {
	log := n.logger.With("notification_id", row.ID, "site_id", row.SiteID, "form_id", row.FormID)

	email, err := buildEmail(row)
	if err != nil {
		return n.recordFailure(ctx, log, row, fmt.Errorf("%w: building email: %w", ErrPermanent, err))
	}
	if err := n.sender.Send(ctx, email); err != nil {
		if ctx.Err() != nil {
			return nil // shutting down; leave it pending for next time
		}
		return n.recordFailure(ctx, log, row, err)
	}
	if err := n.queries.MarkNotificationSent(ctx, row.ID); err != nil {
		return fmt.Errorf("marking notification %d sent: %w", row.ID, err)
	}
	log.Info("notification sent", "recipient", row.Recipient)
	return nil
}

// recordFailure schedules another attempt for row, or marks it failed if
// sendErr is permanent or row has used up its attempts.
func (n *Notifier) recordFailure(ctx context.Context, log *slog.Logger, row store.ListDueNotificationsRow, sendErr error) error {
	attempts := row.Attempts + 1

	if errors.Is(sendErr, ErrPermanent) || attempts >= maxAttempts {
		err := n.queries.MarkNotificationFailed(ctx, store.MarkNotificationFailedParams{
			ID:        row.ID,
			LastError: sendErr.Error(),
		})
		if err != nil {
			return fmt.Errorf("marking notification %d failed: %w", row.ID, err)
		}
		log.Error("notification failed", "attempts", attempts, "err", sendErr)
		return nil
	}

	delay := retryDelay(row.Attempts)
	err := n.queries.ScheduleNotificationRetry(ctx, store.ScheduleNotificationRetryParams{
		ID:                row.ID,
		LastError:         sendErr.Error(),
		RetryAfterSeconds: delay.Seconds(),
	})
	if err != nil {
		return fmt.Errorf("scheduling retry for notification %d: %w", row.ID, err)
	}
	log.Warn("sending failed, will retry", "attempts", attempts, "retry_in", delay, "err", sendErr)
	return nil
}

// retryDelay returns how long to wait after a failed send, given the
// number of earlier attempts: 1m, doubling each time, capped at 1h.
func retryDelay(attempts int32) time.Duration {
	const maxDelay = time.Hour
	delay := time.Minute
	for range attempts {
		delay *= 2
		if delay >= maxDelay {
			return maxDelay
		}
	}
	return delay
}
