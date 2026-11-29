package data

import (
	"feedsystem/internal/config"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"
)

func newRedisTest(t *testing.T) (*RedisClient, *miniredis.Miniredis) {
	t.Helper()
	mr := miniredis.RunT(t)
	host, portStr, _ := net.SplitHostPort(mr.Addr())
	port, _ := strconv.Atoi(portStr)
	rdb, err := NewRedis(config.RedisConfig{Host: host, Port: port})
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = rdb.Close()
	})
	return rdb, mr
}
func TestIncrementWithExpire(t *testing.T) {
	cache, mr := newRedisTest(t)

	key := cache.Key("ratelimit:test:1")
	// 测试连续调用两次
	n, err := cache.IncrementWithExpire(t.Context(), key, time.Minute)
	require.NoError(t, err)
	n, err = cache.IncrementWithExpire(t.Context(), key, time.Minute)
	require.NoError(t, err)
	require.Equal(t, int64(2), n)
	// 测试第一次调用是否正确设置过期时间
	key2 := cache.Key("ratelimit:test:2")
	_, _ = cache.IncrementWithExpire(t.Context(), key2, time.Minute)
	ttl := mr.TTL(key2)
	require.True(t, ttl > 0 && ttl <= time.Minute, "ttl=%v", ttl)
	// 测试过期之后是否会重置次数
	mr.FastForward(time.Minute + time.Second)
	n, err = cache.IncrementWithExpire(t.Context(), key, time.Minute)
	require.NoError(t, err)
	require.Equal(t, int64(1), n)
}

func TestIncrFrom(t *testing.T) {
	t.Run("key 不存在时使用 seed 初始化", func(t *testing.T) {
		cache, _ := newRedisTest(t)
		key := cache.Key("rating:ver:1:1")

		v, err := cache.IncrFrom(t.Context(), key, 5, time.Hour)
		require.NoError(t, err)
		require.Equal(t, int64(6), v)
	})

	t.Run("已有计数时只做 INCR", func(t *testing.T) {
		cache, _ := newRedisTest(t)
		key := cache.Key("rating:ver:1:2")

		_, err := cache.IncrFrom(t.Context(), key, 0, time.Hour)
		require.NoError(t, err)

		v, err := cache.IncrFrom(t.Context(), key, 0, time.Hour)
		require.NoError(t, err)
		require.Equal(t, int64(2), v)
	})

	t.Run("当前值小于 seed 时抬到 seed 再递增", func(t *testing.T) {
		cache, _ := newRedisTest(t)
		key := cache.Key("rating:ver:1:3")

		_, err := cache.IncrFrom(t.Context(), key, 0, time.Hour) // 1
		require.NoError(t, err)

		v, err := cache.IncrFrom(t.Context(), key, 5, time.Hour) // 抬到 5 再 INCR
		require.NoError(t, err)
		require.Equal(t, int64(6), v)
	})

	t.Run("当前值大于 seed 时不降级", func(t *testing.T) {
		cache, _ := newRedisTest(t)
		key := cache.Key("rating:ver:1:4")

		_, err := cache.IncrFrom(t.Context(), key, 10, time.Hour) // 11
		require.NoError(t, err)

		v, err := cache.IncrFrom(t.Context(), key, 5, time.Hour) // 12
		require.NoError(t, err)
		require.Equal(t, int64(12), v)
	})

	t.Run("刷新过期时间", func(t *testing.T) {
		cache, mr := newRedisTest(t)
		key := cache.Key("rating:ver:1:5")

		_, err := cache.IncrFrom(t.Context(), key, 0, time.Hour)
		require.NoError(t, err)

		ttl := mr.TTL(key)
		require.True(t, ttl > 0 && ttl <= time.Hour, "ttl=%v", ttl)
	})
}

func TestHGetAll(t *testing.T) {
	t.Run("key 不存在时返回空 map", func(t *testing.T) {
		cache, _ := newRedisTest(t)

		values, err := cache.HGetAll(t.Context(), cache.Key("hash:missing"))

		require.NoError(t, err)
		require.Empty(t, values)
	})

	t.Run("返回全部字段", func(t *testing.T) {
		cache, mr := newRedisTest(t)
		key := cache.Key("hash:existing")
		mr.HSet(key, "a", "1", "b", "2")

		values, err := cache.HGetAll(t.Context(), key)

		require.NoError(t, err)
		require.Equal(t, map[string]string{"a": "1", "b": "2"}, values)
	})
}

func TestHMGetFields(t *testing.T) {
	t.Run("空 keys 不访问 Redis", func(t *testing.T) {
		cache, _ := newRedisTest(t)

		rows, err := cache.HMGetFields(t.Context(), nil, "status")

		require.NoError(t, err)
		require.Nil(t, rows)
	})

	t.Run("混合存在与不存在的 key", func(t *testing.T) {
		cache, mr := newRedisTest(t)
		existing := cache.Key("hash:1")
		missing := cache.Key("hash:2")
		partial := cache.Key("hash:3")

		mr.HSet(existing, "status", "1", "version", "6")
		mr.HSet(partial, "status", "-1")

		rows, err := cache.HMGetFields(
			t.Context(),
			[]string{existing, missing, partial},
			"status", "version",
		)

		require.NoError(t, err)
		require.Len(t, rows, 3)
		require.Equal(t, []any{"1", "6"}, rows[0])
		require.Equal(t, []any{nil, nil}, rows[1])
		require.Equal(t, []any{"-1", nil}, rows[2])
	})

	t.Run("redis 错误时返回错误", func(t *testing.T) {
		cache, mr := newRedisTest(t)
		mr.SetError("boom")

		rows, err := cache.HMGetFields(
			t.Context(),
			[]string{cache.Key("hash:1")},
			"status",
		)

		require.Error(t, err)
		require.Nil(t, rows)
	})
}
