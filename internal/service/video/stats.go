package video

import (
	"context"
	"encoding/json"
	"errors"
	"feedsystem/internal/data"
	"feedsystem/internal/model/video"
	"time"
)

const videoStatsTTL = time.Second

type videoStatsRepo interface {
	GetStatsByIDs(ctx context.Context, ids []uint) (map[uint]video.VideoStats, error)
}
type VideoStatsProvider interface {
	GetStats(ctx context.Context, videoIDs []uint) (map[uint]video.VideoStats, error)
}

type videoStatsCache struct {
	cache *data.RedisClient
	repo  videoStatsRepo
}

func NewVideoStatsCache(
	cache *data.RedisClient,
	repo videoStatsRepo,
) *videoStatsCache {
	return &videoStatsCache{cache: cache, repo: repo}
}

func (s *videoStatsCache) GetStats(ctx context.Context, videoIDs []uint) (map[uint]video.VideoStats, error) {
	result := make(map[uint]video.VideoStats, len(videoIDs))
	if len(videoIDs) == 0 {
		return result, nil
	}

	if s.repo == nil {
		return nil, errors.New("video stats repo not ready")
	}

	// 缓存不可用时直接查 DB。
	if s.cache == nil {
		return s.repo.GetStatsByIDs(ctx, dedupeIDs(videoIDs))
	}

	ids := dedupeIDs(videoIDs)

	// 1. Redis MGET
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = s.cache.Key("video:stats:%d", id)
	}

	values, err := s.cache.MGet(ctx, keys...)
	if err != nil {
		// Redis 异常：直接查 DB
		return s.repo.GetStatsByIDs(ctx, ids)
	}

	missed := make([]uint, 0, len(ids))
	for i, value := range values {
		if i >= len(ids) {
			break
		}

		if value == nil {
			missed = append(missed, ids[i])
			continue
		}

		raw, ok := value.(string)
		if !ok {
			missed = append(missed, ids[i])
			continue
		}

		var stats video.VideoStats
		if err := json.Unmarshal([]byte(raw), &stats); err != nil {
			missed = append(missed, ids[i])
			continue
		}
		result[ids[i]] = stats
	}

	// 2. 未命中合并成一次 DB 查询
	if len(missed) > 0 {
		fromDB, err := s.repo.GetStatsByIDs(ctx, missed)
		if err != nil {
			return nil, err
		}

		for id, stats := range fromDB {
			result[id] = stats

			if b, err := json.Marshal(stats); err == nil {
				_ = s.cache.SetBytes(
					ctx,
					s.cache.Key("video:stats:%d", id),
					b,
					videoStatsTTL,
				)
			}
		}
	}

	return result, nil
}

func dedupeIDs(ids []uint) []uint {
	unique := make([]uint, 0, len(ids))
	seen := make(map[uint]struct{}, len(ids))

	for _, id := range ids {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		unique = append(unique, id)
	}

	return unique
}
