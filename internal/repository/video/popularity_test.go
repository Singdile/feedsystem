package video

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func popularityBucketKey(cache keyMaker, at time.Time) string {
	return cache.Key("hot:video:1m:%s", at.UTC().Truncate(time.Minute).Format("200601021504"))
}

type keyMaker interface {
	Key(format string, a ...any) string
}

func TestPopularityRepoUpdateUsesOccurredAtBucket(t *testing.T) {
	cache, mr := newTestRedis(t)
	repo := NewPopularityRepo(cache)

	occurredAt := time.Now().UTC().Add(-10 * time.Minute).Truncate(time.Minute)
	err := repo.UpdatePopularity(t.Context(), 7, 2, occurredAt)
	require.NoError(t, err)

	score, err := mr.ZScore(popularityBucketKey(cache, occurredAt), "7")
	require.NoError(t, err)
	require.Equal(t, float64(2), score)

	currentKey := popularityBucketKey(cache, time.Now())
	require.False(t, mr.Exists(currentKey), "延迟事件不应写入当前分钟")
}

func TestPopularityRepoUpdateFallsBackToNow(t *testing.T) {
	cache, mr := newTestRedis(t)
	repo := NewPopularityRepo(cache)

	before := time.Now().UTC().Truncate(time.Minute)
	err := repo.UpdatePopularity(t.Context(), 8, 1, time.Time{})
	require.NoError(t, err)
	after := time.Now().UTC().Truncate(time.Minute)

	found := false
	for _, at := range []time.Time{before, after} {
		score, err := mr.ZScore(popularityBucketKey(cache, at), "8")
		if err == nil && score == 1 {
			found = true
		}
	}
	require.True(t, found, "零值 occurredAt 应使用当前分钟")
}

func TestPopularityRepoUpdateClampsFuture(t *testing.T) {
	cache, mr := newTestRedis(t)
	repo := NewPopularityRepo(cache)

	future := time.Now().UTC().Add(5 * time.Minute).Truncate(time.Minute)
	before := time.Now().UTC().Truncate(time.Minute)
	err := repo.UpdatePopularity(t.Context(), 9, 1, future)
	require.NoError(t, err)
	after := time.Now().UTC().Truncate(time.Minute)

	require.False(t, mr.Exists(popularityBucketKey(cache, future)), "未来时间应被 clamp")

	found := false
	for _, at := range []time.Time{before, after} {
		score, err := mr.ZScore(popularityBucketKey(cache, at), "9")
		if err == nil && score == 1 {
			found = true
		}
	}
	require.True(t, found, "clamp 后应写入当前分钟")
}

func TestPopularityRepoUpdateSetsTTL(t *testing.T) {
	cache, mr := newTestRedis(t)
	repo := NewPopularityRepo(cache)

	at := time.Now().UTC().Add(-time.Minute)
	err := repo.UpdatePopularity(t.Context(), 10, 1, at)
	require.NoError(t, err)

	ttl := mr.TTL(popularityBucketKey(cache, at))
	require.True(t, ttl > 0 && ttl <= 2*time.Hour, "ttl=%v", ttl)
}
