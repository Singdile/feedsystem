package worker

import (
	"context"
	"feedsystem/internal/messaging"
	outboxmodel "feedsystem/internal/model/outbox"
	"feedsystem/internal/model/video"
	"log"
	"time"
)

type RatingOutboxStore interface {
	// 认领一批任务
	Claim(ctx context.Context, limit, maxAttempts int) ([]outboxmodel.RatingOutbox, error)

	// 标记完成
	MarkDone(ctx context.Context, id uint) error

	// 尝试标记失败
	MarkFailed(ctx context.Context, id uint, retryAfter time.Duration, cause error) error

	// 清理一些长时间未处理完成的任务
	Reclaim(ctx context.Context, olderThan time.Duration, maxAttempts int) (int64, error)

	// 清理已经完成且超过保留期的记录
	DeleteDoneBefore(ctx context.Context, before time.Time) (int64, error)
}

type RatingOutboxConfig struct {
	BatchSize      int           //每次处理规模
	PublishTimeout time.Duration //发布最长容忍时间
	PollInterval   time.Duration // 批处理间隔
	ReclaimAfter   time.Duration // 认领超时阈值：publishing 超过该时长视为持有者已死亡
	MaxAttempts    int           // 最大重试发布次数

	Retention     time.Duration // done 记录保留时长
	PurgeInterval time.Duration // 清理 done 记录的间隔
}

type RatingOutboxPoller struct {
	store RatingOutboxStore
	pub   messaging.Publisher
	cfg   RatingOutboxConfig
}

func NewRatingOutboxPoller(store RatingOutboxStore, pub messaging.Publisher, cfg RatingOutboxConfig) *RatingOutboxPoller {
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 100
	}
	if cfg.PublishTimeout <= 0 {
		cfg.PublishTimeout = 5 * time.Second
	}
	if cfg.PollInterval <= 0 {
		cfg.PollInterval = time.Second
	}
	if cfg.ReclaimAfter <= 0 {
		cfg.ReclaimAfter = 5 * time.Minute
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 10
	}
	if cfg.Retention <= 0 {
		cfg.Retention = 7 * 24 * time.Hour
	}
	if cfg.PurgeInterval <= 0 {
		cfg.PurgeInterval = time.Hour
	}

	return &RatingOutboxPoller{store: store, pub: pub, cfg: cfg}
}

func (p *RatingOutboxPoller) Run(ctx context.Context) {
	var (
		lastwarn  time.Time
		lastpurge time.Time
	)

	for {
		if ctx.Err() != nil {
			return
		}

		if time.Since(lastpurge) >= p.cfg.PurgeInterval {
			cutoff := time.Now().Add(-p.cfg.Retention)
			n, err := p.store.DeleteDoneBefore(ctx, cutoff)
			if err != nil {
				log.Printf("rating outbox: purge done failed: %v", err)
			} else if n > 0 {
				log.Printf("rating outbox: purged %d done records", n)
			}
			lastpurge = time.Now()
		}

		if p.pub == nil {
			if time.Since(lastwarn) >= time.Minute {
				log.Printf("rating outbox: publisher not ready,skip claiming")
				lastwarn = time.Now()
			}
			if !sleepCtx(ctx, p.cfg.PollInterval) {
				return
			}

			continue
		}

		if n, err := p.store.Reclaim(ctx, p.cfg.ReclaimAfter, p.cfg.MaxAttempts); err != nil {
			log.Printf("rating outbox: reclaim failed: %v", err)
		} else if n > 0 {
			log.Printf("rating outbox: reclaimed %d stale records", n)
		}

		rows, err := p.store.Claim(ctx, p.cfg.BatchSize, p.cfg.MaxAttempts)

		if err != nil {
			log.Printf("rating outbox: claim failed: %v", err)
			if !sleepCtx(ctx, p.cfg.PollInterval) {
				return
			}

			continue
		}

		if len(rows) == 0 {
			if !sleepCtx(ctx, p.cfg.PollInterval) {
				return
			}
			continue
		}

		p.publishBatch(ctx, rows)

	}
}

func (p *RatingOutboxPoller) publishBatch(ctx context.Context, msgs []outboxmodel.RatingOutbox) {
	okCount, failedCount := 0, 0

	for _, msg := range msgs {
		// 发布
		if err := p.publishOne(ctx, msg); err != nil {
			failedCount++

			var retryAfter time.Duration

			// 计算可重试时间间隔
			if msg.Attempts < p.cfg.MaxAttempts {
				retryAfter = outboxBackoff(msg.Attempts)
			}

			if err := p.store.MarkFailed(ctx, msg.ID, retryAfter, err); err != nil {
				log.Printf("rating outbox: mark failed id = %d: %v", msg.ID, err)
			}

			continue
		}

		// 发布成功
		if err := p.store.MarkDone(ctx, msg.ID); err != nil {
			log.Printf("rating outbox: mark done id = %d err: %v", msg.ID, err)
			continue
		}
		okCount++
	}

	log.Printf("rating outbox: batch=%d ok=%d failed=%d", len(msgs), okCount, failedCount)
}

// 发送事件到MQ
func (p *RatingOutboxPoller) publishOne(ctx context.Context, row outboxmodel.RatingOutbox) error {
	event := video.RatingChangedEvent{
		AccountID:  row.AccountID,
		VideoID:    row.VideoID,
		Version:    row.Version,
		OldStatus:  row.OldStatus,
		NewStatus:  row.NewStatus,
		OccurredAt: row.OccurredAt,
	}

	envelope, err := messaging.NewEnvelopeAt(
		row.EventID,
		messaging.EventTypeRatingChanged,
		messaging.CurrentEventVersion,
		event.OccurredAt,
		event,
	)
	if err != nil {
		return err
	}

	pubCtx, cancel := context.WithTimeout(ctx, p.cfg.PublishTimeout)
	defer cancel()

	return p.pub.Publish(pubCtx, envelope)
}
