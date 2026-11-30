package worker

import (
	"context"
	"encoding/json"
	"feedsystem/internal/messaging"
	"feedsystem/internal/model/video"
	"log"
	"time"
)

const popularityRequeueBackoff = 500 * time.Millisecond

type cacheSetter interface {
	UpdatePopularity(ctx context.Context, videoID uint, change float64, occurredAt time.Time) error
	SetNX(ctx context.Context, key string, val any, ttl time.Duration) (bool, error)
	Del(ctx context.Context, key string) error
}

// PopularityHandler 从popularityMQ 中取出并消费 popularity 事件，增加cache中的热度
func PopularityHandler(cache cacheSetter) messaging.Handler {
	return func(ctx context.Context, msg messaging.Message) error {
		env, err := messaging.UnmarshalEnvelope(msg.Body())
		if err != nil {
			_ = msg.Accept(ctx)
			return nil
		}

		var (
			videoID    uint
			delta      int64
			occurredAt = env.OccurredAt
		)

		switch env.Type {
		case messaging.EventTypeRatingChanged:
			var event video.RatingChangedEvent

			if err := json.Unmarshal(env.Payload, &event); err != nil {
				_ = msg.Accept(ctx)
				return nil
			}

			videoID = event.VideoID
			delta = likeWeight(event.NewStatus) - likeWeight(event.OldStatus)
			if !event.OccurredAt.IsZero() {
				occurredAt = event.OccurredAt
			}

		case messaging.EventTypePopularity:
			var event video.PopularityEvent
			if err := json.Unmarshal(env.Payload, &event); err != nil {
				_ = msg.Accept(ctx)
				return nil
			}

			videoID = event.VideoID
			delta = event.Change
		default:
			_ = msg.Accept(ctx)
			return nil
		}

		if delta == 0 {
			_ = msg.Accept(ctx)
			return nil
		}
		// 调用cache进行写操作
		key := "idem:popularity:" + env.ID // 热度事件幂等标记
		ok, err := cache.SetNX(ctx, key, "1", 24*time.Hour)
		if err != nil {
			log.Printf("popularity: setnx %s failed, requeue event=%s: %v",
				key, env.ID, err)
			requeuePopularity(ctx, msg)
			return nil
		}

		if !ok { //已经被处理了
			_ = msg.Accept(ctx)
			return nil
		}

		// 首次失败后最多再重试 3 次；仍失败则释放幂等标记并丢弃（热度是近似值）
		if err := cache.UpdatePopularity(ctx, videoID, float64(delta), occurredAt); err != nil {
			err = retryWithBackOffCtx(ctx, 3, 100*time.Millisecond, func() error {
				return cache.UpdatePopularity(ctx, videoID, float64(delta), occurredAt)
			})
			if err != nil {
				cleanUpCtx, cancel := messaging.SettleContext(ctx)
				if derr := cache.Del(cleanUpCtx, key); derr != nil {
					log.Printf("popularity: release idem key %s failed: %v", key, derr)
				}
				cancel()

				log.Printf("popularity: 重试后丢弃 video=%d event=%s: %v",
					videoID, env.ID, err)
				_ = msg.Accept(ctx)
				return nil
			}
		}

		return msg.Accept(ctx)
	}
}

// requeuePopularity 在 requeue 前等待一小段时间，避免 Redis 故障时热循环。
func requeuePopularity(ctx context.Context, msg messaging.Message) {
	// ctx 已超时就没有等待的必要，直接 requeue
	if ctx.Err() == nil {
		select {
		case <-time.After(popularityRequeueBackoff):
		case <-ctx.Done():
		}
	}

	if err := msg.Requeue(ctx); err != nil { // rmqDelivery 内部会用 SettleContext
		log.Printf("popularity: requeue failed: %v", err)
	}
}
func likeWeight(status int8) int64 {
	if status == video.StatusLike {
		return 1
	}
	return 0
}
