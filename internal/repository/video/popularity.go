package video

import (
	"context"
	"feedsystem/internal/data"
	"strconv"
	"time"
)

type PopularityRepo struct {
	rdb *data.RedisClient
}

func NewPopularityRepo(cache *data.RedisClient) *PopularityRepo {
	return &PopularityRepo{
		rdb: cache,
	}
}

// UpdatePopularity 分钟桶增添元素或者修改元素
func (r *PopularityRepo) UpdatePopularity(ctx context.Context, videoID uint, change float64, occurredAt time.Time) error {
	now := time.Now().UTC().Truncate(time.Minute)

	if occurredAt.IsZero() {
		occurredAt = now
	}

	if occurredAt.After(now) {
		occurredAt = now
	}

	bucket := occurredAt.UTC().Truncate(time.Minute)
	key := r.rdb.Key("hot:video:1m:%s", bucket.Format("200601021504"))
	err := r.rdb.ZIncrBy(ctx, key, strconv.FormatUint(uint64(videoID), 10), change)
	_ = r.rdb.Expire(ctx, key, time.Duration(2)*time.Hour)
	return err
}

func (r *PopularityRepo) SetNX(ctx context.Context, key string, val any, ttl time.Duration) (bool, error) {
	return r.rdb.SetNX(ctx, key, val, ttl)
}
func (r *PopularityRepo) Del(ctx context.Context, key string) error {
	return r.rdb.Del(ctx, key)
}
