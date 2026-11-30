package video

import (
	"context"
	"encoding/json"
	"net"
	"strconv"
	"sync"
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
	mu    sync.Mutex
	calls [][]uint
	stats map[uint]videomodel.VideoStats
	err   error
	delay time.Duration
}

func (f *fakeVideoStatsRepo) GetStatsByIDs(
	ctx context.Context,
	ids []uint,
) (map[uint]videomodel.VideoStats, error) {
	f.mu.Lock()
	f.calls = append(f.calls, append([]uint(nil), ids...))
	err := f.err
	f.mu.Unlock()

	if f.delay > 0 {
		select {
		case <-time.After(f.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}

	if err != nil {
		return nil, err
	}

	result := make(map[uint]videomodel.VideoStats, len(ids))
	for _, id := range ids {
		if stats, ok := f.stats[id]; ok {
			result[id] = stats
		}
	}
	return result, nil
}

// callSnapshot 返回加锁后的调用记录副本，避免 -race 检测到并发读写。
func (f *fakeVideoStatsRepo) callSnapshot() [][]uint {
	f.mu.Lock()
	defer f.mu.Unlock()

	out := make([][]uint, len(f.calls))
	for i, ids := range f.calls {
		out[i] = append([]uint(nil), ids...)
	}
	return out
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
	require.Empty(t, repo.callSnapshot(), "全部命中时不应查 DB")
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
	require.Equal(t, [][]uint{{2}}, repo.callSnapshot(), "只应查询未命中的 ID")

	ttl := mr.TTL(cache.Key("video:stats:%d", 2))
	require.GreaterOrEqual(t, ttl, videoStatsTTL, "TTL=%v", ttl)
	require.LessOrEqual(t, ttl, videoStatsTTL+videoStatsTTLJitter, "TTL=%v", ttl)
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
	require.Equal(t, [][]uint{{1, 2}}, repo.callSnapshot())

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
	require.Equal(t, [][]uint{{1}}, repo.callSnapshot())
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
	require.Empty(t, repo.callSnapshot())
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
	require.Equal(t, [][]uint{{1}}, repo.callSnapshot())
}

func TestVideoStatsCacheDeduplicatesIDs(t *testing.T) {
	cache, _ := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{}
	provider := NewVideoStatsCache(cache, repo)

	_, err := provider.GetStats(t.Context(), []uint{1, 1, 2, 2})

	require.NoError(t, err)
	require.Equal(t, [][]uint{{1, 2}}, repo.callSnapshot())
}

func TestVideoStatsCacheTTL(t *testing.T) {
	require.Equal(t, time.Second, videoStatsTTL)
	require.Positive(t, videoStatsTTLJitter)
}

// TestVideoStatsCacheSingleflightMergesConcurrent 验证同一批 miss 并发时只回源一次。
func TestVideoStatsCacheSingleflightMergesConcurrent(t *testing.T) {
	cache, _ := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{
		stats: map[uint]videomodel.VideoStats{
			1: {LikedCount: 5, DislikedCount: 2},
			2: {LikedCount: 7, DislikedCount: 1},
			3: {LikedCount: 9, DislikedCount: 0},
		},
		delay: 50 * time.Millisecond,
	}
	provider := NewVideoStatsCache(cache, repo)

	const callers = 20
	start := make(chan struct{})
	errCh := make(chan error, callers)

	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start

			stats, err := provider.GetStats(context.Background(), []uint{1, 2, 3})
			if err == nil && len(stats) != 3 {
				err = context.DeadlineExceeded
			}
			errCh <- err
		}()
	}

	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		require.NoError(t, err)
	}
	require.Len(t, repo.callSnapshot(), 1, "并发 miss 应合并为一次 DB 查询")
}

// TestVideoStatsCacheSingleflightKeyIgnoresOrder 验证 ID 顺序不同仍会合并。
func TestVideoStatsCacheSingleflightKeyIgnoresOrder(t *testing.T) {
	cache, _ := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{
		stats: map[uint]videomodel.VideoStats{
			1: {LikedCount: 5},
			2: {LikedCount: 7},
			3: {LikedCount: 9},
		},
		delay: 50 * time.Millisecond,
	}
	provider := NewVideoStatsCache(cache, repo)

	start := make(chan struct{})
	errCh := make(chan error, 2)

	var wg sync.WaitGroup
	for _, ids := range [][]uint{{1, 2, 3}, {3, 2, 1}} {
		wg.Add(1)
		go func(ids []uint) {
			defer wg.Done()
			<-start

			_, err := provider.GetStats(context.Background(), ids)
			errCh <- err
		}(ids)
	}

	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		require.NoError(t, err)
	}
	require.Len(t, repo.callSnapshot(), 1, "顺序不同也应用同一个 flight key")
}

// TestVideoStatsCacheRedisErrorMerged 验证 Redis 故障时也只回源一次。
func TestVideoStatsCacheRedisErrorMerged(t *testing.T) {
	cache, mr := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{
		stats: map[uint]videomodel.VideoStats{
			1: {LikedCount: 5},
			2: {LikedCount: 7},
		},
		delay: 50 * time.Millisecond,
	}
	provider := NewVideoStatsCache(cache, repo)

	mr.SetError("redis down")

	const callers = 20
	start := make(chan struct{})
	errCh := make(chan error, callers)

	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start

			_, err := provider.GetStats(context.Background(), []uint{1, 2})
			errCh <- err
		}()
	}

	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		require.NoError(t, err)
	}
	require.Len(t, repo.callSnapshot(), 1, "Redis 故障时也应合并回源")
}

// TestVideoStatsCacheCallerCancelDoesNotAffectOthers 验证调用方取消不影响其他等待者。
func TestVideoStatsCacheCallerCancelDoesNotAffectOthers(t *testing.T) {
	cache, _ := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{
		stats: map[uint]videomodel.VideoStats{
			1: {LikedCount: 5},
			2: {LikedCount: 7},
		},
		delay: 100 * time.Millisecond,
	}
	provider := NewVideoStatsCache(cache, repo)

	ctx1, cancel1 := context.WithCancel(context.Background())
	defer cancel1()

	done1 := make(chan error, 1)
	go func() {
		_, err := provider.GetStats(ctx1, []uint{1, 2})
		done1 <- err
	}()

	// 等 flight 真正开始回源，再取消第一个调用方。
	require.Eventually(t, func() bool {
		return len(repo.callSnapshot()) == 1
	}, time.Second, 5*time.Millisecond)

	cancel1()

	stats, err := provider.GetStats(context.Background(), []uint{1, 2})

	require.NoError(t, err, "第二个调用方不应被第一个的取消影响")
	require.Equal(t, map[uint]videomodel.VideoStats{
		1: {LikedCount: 5},
		2: {LikedCount: 7},
	}, stats)

	require.ErrorIs(t, <-done1, context.Canceled)
	require.Len(t, repo.callSnapshot(), 1, "第二个调用方应复用进行中的 flight")
}

// TestJitterStatsTTL 验证抖动落在 [1s, 1.2s) 区间。
func TestJitterStatsTTL(t *testing.T) {
	for i := 0; i < 500; i++ {
		ttl := jitterStatsTTL()
		require.GreaterOrEqual(t, ttl, videoStatsTTL)
		require.LessOrEqual(t, ttl, videoStatsTTL+videoStatsTTLJitter)
	}
}

// TestVideoStatsCacheTTLJitter 验证回填到 Redis 的 TTL 带抖动。
func TestVideoStatsCacheTTLJitter(t *testing.T) {
	cache, mr := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{stats: map[uint]videomodel.VideoStats{
		1: {LikedCount: 5},
	}}
	provider := NewVideoStatsCache(cache, repo)

	_, err := provider.GetStats(t.Context(), []uint{1})
	require.NoError(t, err)

	ttl := mr.TTL(cache.Key("video:stats:%d", 1))
	require.GreaterOrEqual(t, ttl, videoStatsTTL, "TTL=%v", ttl)
	require.LessOrEqual(t, ttl, videoStatsTTL+videoStatsTTLJitter, "TTL=%v", ttl)
}

// TestVideoStatsCacheCanceledBeforeCall 验证入口 ctx 已取消时不启动回源。
func TestVideoStatsCacheCanceledBeforeCall(t *testing.T) {
	cache, _ := newStatsTestCache(t)
	repo := &fakeVideoStatsRepo{stats: map[uint]videomodel.VideoStats{
		1: {LikedCount: 5},
	}}
	provider := NewVideoStatsCache(cache, repo)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := provider.fetchShared(ctx, []uint{1})

	require.ErrorIs(t, err, context.Canceled)
	require.Empty(t, repo.callSnapshot())
}
