package video

import (
	"context"
	"encoding/json"
	"net"
	"strconv"
	"testing"
	"time"

	"feedsystem/internal/config"
	"feedsystem/internal/data"
	videomodel "feedsystem/internal/model/video"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"
)

func newStatsTestCache(t *testing.T) (*data.RedisClient, *miniredis.Miniredis) {
	t.Helper()

	mr := miniredis.RunT(t)
	host, portStr, _ := net.SplitHostPort(mr.Addr())
	port, _ := strconv.Atoi(portStr)

	cache, err := data.NewRedis(config.RedisConfig{
		Host: host,
		Port: port,
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = cache.Close()
	})

	return cache, mr
}

type fakeVideoStatsRepo struct {
	calls [][]uint
	stats map[uint]videomodel.VideoStats
	err   error
}

func (f *fakeVideoStatsRepo) GetStatsByIDs(
	ctx context.Context,
	ids []uint,
) (map[uint]videomodel.VideoStats, error) {
	f.calls = append(f.calls, append([]uint(nil), ids...))
	if f.err != nil {
		return nil, f.err
	}

	result := make(map[uint]videomodel.VideoStats, len(ids))
	for _, id := range ids {
		if stats, ok := f.stats[id]; ok {
			result[id] = stats
		}
	}
	return result, nil
}

func cacheVideoStats(
	t *testing.T,
	mr *miniredis.Miniredis,
	cache *data.RedisClient,
	id uint,
	stats videomodel.VideoStats,
) {
	t.Helper()

	body, err := json.Marshal(stats)
	require.NoError(t, err)
	mr.Set(cache.Key("video:stats:%d", id), string(body))
}

func TestVideoStatsCacheAllHit(t *testing.T) {
	cache, mr := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{}
	provider := NewVideoStatsCache(cache, repo)

	cacheVideoStats(t, mr, cache, 1, videomodel.VideoStats{LikedCount: 5, DislikedCount: 2})
	cacheVideoStats(t, mr, cache, 2, videomodel.VideoStats{LikedCount: 7, DislikedCount: 1})

	stats, err := provider.GetStats(t.Context(), []uint{1, 2})

	require.NoError(t, err)
	require.Equal(t, map[uint]videomodel.VideoStats{
		1: {LikedCount: 5, DislikedCount: 2},
		2: {LikedCount: 7, DislikedCount: 1},
	}, stats)
	require.Empty(t, repo.calls, "全部命中时不应查 DB")
}

func TestVideoStatsCachePartialHit(t *testing.T) {
	cache, mr := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{stats: map[uint]videomodel.VideoStats{
		2: {LikedCount: 7, DislikedCount: 1},
	}}
	provider := NewVideoStatsCache(cache, repo)

	cacheVideoStats(t, mr, cache, 1, videomodel.VideoStats{LikedCount: 5, DislikedCount: 2})

	stats, err := provider.GetStats(t.Context(), []uint{1, 2})

	require.NoError(t, err)
	require.Equal(t, map[uint]videomodel.VideoStats{
		1: {LikedCount: 5, DislikedCount: 2},
		2: {LikedCount: 7, DislikedCount: 1},
	}, stats)
	require.Equal(t, [][]uint{{2}}, repo.calls, "只应查询未命中的 ID")

	ttl := mr.TTL(cache.Key("video:stats:%d", 2))
	require.True(t, ttl > 0 && ttl <= videoStatsTTL, "TTL=%v", ttl)
}

func TestVideoStatsCacheAllMiss(t *testing.T) {
	cache, mr := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{stats: map[uint]videomodel.VideoStats{
		1: {LikedCount: 5, DislikedCount: 2},
		2: {LikedCount: 7, DislikedCount: 1},
	}}
	provider := NewVideoStatsCache(cache, repo)

	stats, err := provider.GetStats(t.Context(), []uint{1, 2})

	require.NoError(t, err)
	require.Equal(t, map[uint]videomodel.VideoStats{
		1: {LikedCount: 5, DislikedCount: 2},
		2: {LikedCount: 7, DislikedCount: 1},
	}, stats)
	require.Equal(t, [][]uint{{1, 2}}, repo.calls)

	require.True(t, mr.Exists(cache.Key("video:stats:%d", 1)))
	require.True(t, mr.Exists(cache.Key("video:stats:%d", 2)))
}

func TestVideoStatsCacheRedisErrorFallsBackToDB(t *testing.T) {
	cache, mr := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{stats: map[uint]videomodel.VideoStats{
		1: {LikedCount: 5, DislikedCount: 2},
	}}
	provider := NewVideoStatsCache(cache, repo)

	mr.SetError("redis down")

	stats, err := provider.GetStats(t.Context(), []uint{1})

	require.NoError(t, err)
	require.Equal(t, map[uint]videomodel.VideoStats{
		1: {LikedCount: 5, DislikedCount: 2},
	}, stats)
	require.Equal(t, [][]uint{{1}}, repo.calls)
}

func TestVideoStatsCacheDBError(t *testing.T) {
	cache, _ := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{err: context.DeadlineExceeded}
	provider := NewVideoStatsCache(cache, repo)

	stats, err := provider.GetStats(t.Context(), []uint{1})

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Nil(t, stats)
}

func TestVideoStatsCacheEmptyInput(t *testing.T) {
	cache, _ := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{}
	provider := NewVideoStatsCache(cache, repo)

	stats, err := provider.GetStats(t.Context(), nil)

	require.NoError(t, err)
	require.Empty(t, stats)
	require.Empty(t, repo.calls)
}

func TestVideoStatsCacheNilCacheFallsBackToDB(t *testing.T) {
	repo := &fakeVideoStatsRepo{stats: map[uint]videomodel.VideoStats{
		1: {LikedCount: 5, DislikedCount: 2},
	}}
	provider := NewVideoStatsCache(nil, repo)

	stats, err := provider.GetStats(t.Context(), []uint{1})

	require.NoError(t, err)
	require.Equal(t, map[uint]videomodel.VideoStats{
		1: {LikedCount: 5, DislikedCount: 2},
	}, stats)
	require.Equal(t, [][]uint{{1}}, repo.calls)
}

func TestVideoStatsCacheDeduplicatesIDs(t *testing.T) {
	cache, _ := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{}
	provider := NewVideoStatsCache(cache, repo)

	_, err := provider.GetStats(t.Context(), []uint{1, 1, 2, 2})

	require.NoError(t, err)
	require.Equal(t, [][]uint{{1, 2}}, repo.calls)
}

func TestVideoStatsCacheTTL(t *testing.T) {
	require.Equal(t, time.Second, videoStatsTTL)
}
