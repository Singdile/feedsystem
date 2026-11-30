package outbox

import (
	"context"
	"fmt"
	"time"

	outboxmodel "feedsystem/internal/model/outbox"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Repo[T any] struct {
	db             *gorm.DB
	doneTimeColumn string
}

func NewRepo[T any](db *gorm.DB, doneTimeColumn string) *Repo[T] {
	return &Repo[T]{db: db, doneTimeColumn: doneTimeColumn}
}

func (s *Repo[T]) Claim(ctx context.Context, limit, maxAttempts int) ([]T, error) {
	var rows []T
	now := time.Now()

	err := s.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var ids []uint

		// 先锁id
		err := tx.Model(new(T)).Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("status = ? AND (next_retry_at IS NULL OR next_retry_at <= ?) AND attempts < ?", outboxmodel.StatusPending, now, maxAttempts).Order("id ASC").Limit(limit).Pluck("id", &ids).Error

		if err != nil {
			return err
		}

		if len(ids) == 0 {
			rows = nil
			return nil
		}

		if err := tx.Model(new(T)).Where("id IN ?", ids).Updates(map[string]any{
			"status":     outboxmodel.StatusPublishing,
			"claimed_at": now,
			"attempts":   gorm.Expr("attempts + 1"),
			"last_error": "",
		}).Error; err != nil {
			return err
		}

		return tx.Model(new(T)).Where("id IN ?", ids).Order("id ASC").Find(&rows).Error
	})

	if err != nil {
		return nil, err
	}
	return rows, nil

}

func (s *Repo[T]) MarkDone(ctx context.Context, id uint) error {
	return s.db.WithContext(ctx).Model(new(T)).
		Where("id = ? AND status = ?", id, outboxmodel.StatusPublishing).
		Updates(map[string]any{
			"status":        outboxmodel.StatusDone,
			"claimed_at":    nil,
			"next_retry_at": nil,
		}).Error
}

func (s *Repo[T]) MarkFailed(
	ctx context.Context,
	id uint,
	retryAfter time.Duration,
	cause error,
) error {
	lastErr := ""
	if cause != nil {
		lastErr = truncate(cause.Error(), 512)
	}

	updates := map[string]any{
		"claimed_at": nil,
		"last_error": lastErr,
	}

	if retryAfter > 0 {
		updates["status"] = outboxmodel.StatusPending
		updates["next_retry_at"] = time.Now().Add(retryAfter)
	} else {
		updates["status"] = outboxmodel.StatusFailed
		updates["next_retry_at"] = nil
	}

	return s.db.WithContext(ctx).Model(new(T)).
		Where("id = ? AND status = ?", id, outboxmodel.StatusPublishing).
		Updates(updates).Error
}

func (s *Repo[T]) DeleteDoneBefore(ctx context.Context, before time.Time) (int64, error) {
	if s.doneTimeColumn != "created_at" && s.doneTimeColumn != "create_time" {
		return 0, fmt.Errorf("unsupported done time column %q", s.doneTimeColumn)
	}

	res := s.db.WithContext(ctx).
		Where("status = ? AND "+s.doneTimeColumn+"< ?", outboxmodel.StatusDone, before).
		Delete(new(T))

	return res.RowsAffected, res.Error
}

func (s *Repo[T]) Reclaim(
	ctx context.Context,
	olderThan time.Duration,
	maxAttempts int,
) (int64, error) {
	cutoff := time.Now().Add(-olderThan)

	res := s.db.WithContext(ctx).Model(new(T)).
		Where("status = ? AND claimed_at < ?", outboxmodel.StatusPublishing, cutoff).
		Updates(map[string]any{
			"status": gorm.Expr(
				"IF(attempts >= ?, ?, ?)",
				maxAttempts,
				outboxmodel.StatusFailed,
				outboxmodel.StatusPending,
			),
			"claimed_at":    nil,
			"next_retry_at": nil,
		})

	return res.RowsAffected, res.Error
}

func truncate(s string, n int) string {
	r := []rune(s)
	if len(r) <= n {
		return s
	}
	return string(r[:n])
}

type OutboxRepo = Repo[outboxmodel.Msg]

func NewOutboxRepo(db *gorm.DB) *OutboxRepo {
	return NewRepo[outboxmodel.Msg](db, "create_time")
}

type RatingOutboxRepo = Repo[outboxmodel.RatingOutbox]

func NewRatingOutboxRepo(db *gorm.DB) *RatingOutboxRepo {
	return NewRepo[outboxmodel.RatingOutbox](db, "created_at")
}
