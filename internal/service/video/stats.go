package video

import (
	"context"
	"encoding/json"
	"errors"
	"feedsystem/internal/data"
	"feedsystem/internal/model/video"
	"math/rand/v2"
	"slices"
	"strconv"
	"strings"
	"time"

	"golang.org/x/sync/singleflight"
)

const (
	videoStatsTTL          = time.Second
	videoStatsTTLJitter    = 200 * time.Millisecond
	videoStatsFetchTimeout = 2 * time.Second
)

type videoStatsRepo interface {
	GetStatsByIDs(ctx context.Context, ids []uint) (map[uint]video.VideoStats, error)
}
type VideoStatsProvider interface {
	GetStats(ctx context.Context, videoIDs []uint) (map[uint]video.VideoStats, error)
}

type videoStatsCache struct {
	cache *data.RedisClient
	repo  videoStatsRepo
	group singleflight.Group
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

	ids := dedupeIDs(videoIDs)
	// 缓存不可用时直接查 DB。
	if s.cache == nil {
		return s.repo.GetStatsByIDs(ctx, ids)
	}

	// 1. Redis MGET
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = s.cache.Key("video:stats:%d", id)
	}

	values, err := s.cache.MGet(ctx, keys...)
	if err != nil {
		// Redis 异常：仍然走 singleflight 合并回源，避免 DB 雪崩。
		return s.fetchShared(ctx, ids)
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

	if len(missed) == 0 {
		return result, nil
	}

	// 2. 未命中合并成一次 DB 查询
	fromDB, err := s.fetchShared(ctx, missed)
	if err != nil {
		return nil, err
	}

	for id, stats := range fromDB {
		result[id] = stats
	}

	return result, nil
}

func (s *videoStatsCache) fetchShared(ctx context.Context, ids []uint) (map[uint]video.VideoStats, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	key := statsFlightKey(ids)

	ch := s.group.DoChan(key, func() (any, error) {
		fetchCtx, cancel := context.WithTimeout(
			context.WithoutCancel(ctx),
			videoStatsFetchTimeout,
		)
		defer cancel()

		fromDB, err := s.repo.GetStatsByIDs(fetchCtx, ids)
		if err != nil {
			return nil, err
		}

		for id, stats := range fromDB {
			body, err := json.Marshal(stats)
			if err != nil {
				continue
			}

			if s.cache == nil {
				continue
			}

			_ = s.cache.SetBytes(fetchCtx, s.cache.Key("video:stats:%d", id), body, jitterStatsTTL())
		}
		return fromDB, nil
	})

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case res, ok := <-ch:
		if !ok {
			return nil, errors.New("video stats flight closed")
		}

		if res.Err != nil {
			return nil, res.Err
		}

		stats, ok := res.Val.(map[uint]video.VideoStats)
		if !ok {
			return nil, errors.New("video stats flight returned unexpected type")
		}
		return stats, nil
	}
}

// statsFlightKey 生成与顺序无关的 flight key。
func statsFlightKey(ids []uint) string {
	sorted := append([]uint(nil), ids...)
	slices.Sort(sorted)

	var b strings.Builder
	b.Grow(len(sorted) * 8)
	for _, id := range sorted {
		b.WriteString(strconv.FormatUint(uint64(id), 10))
		b.WriteByte(',')
	}
	return b.String()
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

// jitterStatsTTL 在 1s 基础上加 0~200ms 随机抖动，避免同批 key 同时过期。
func jitterStatsTTL() time.Duration {
	return videoStatsTTL + rand.N(videoStatsTTLJitter)
}
