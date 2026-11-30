package video

import (
	"testing"
	"time"

	modelvideo "feedsystem/internal/model/video"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type ratingStreamTestEnv struct {
	source *ratingStreamSource
	store  *ratingCommandStore
	mr     *miniredis.Miniredis
	raw    *redis.Client
	keys   RatingRedisKeys
}

func newRatingStreamTestEnv(t *testing.T) *ratingStreamTestEnv {
	t.Helper()

	cache, mr := newTestRedis(t)

	keySpace, err := NewRatingKeySpace(1)
	require.NoError(t, err)

	store, err := NewRatingCommandStore(cache, keySpace, time.Hour)
	require.NoError(t, err)
	store.now = func() time.Time { return time.UnixMilli(testRatingNowMillis) }

	source, err := NewRatingStreamSource(cache, keySpace, testRatingConsumerGroup)
	require.NoError(t, err)

	keys, err := keySpace.KeysFor(testRatingAccountID, testRatingVideoID)
	require.NoError(t, err)

	raw := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		_ = raw.Close()
	})

	return &ratingStreamTestEnv{
		source: source,
		store:  store,
		mr:     mr,
		raw:    raw,
		keys:   keys,
	}
}

func (e *ratingStreamTestEnv) applyLike(t *testing.T) {
	t.Helper()
	_, err := e.store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusLike,
		&modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: 5},
	)
	require.NoError(t, err)
}

func (e *ratingStreamTestEnv) ensureGroup(t *testing.T) {
	t.Helper()
	require.NoError(t, e.source.EnsureGroup(t.Context(), e.keys.Shard))
}

func (e *ratingStreamTestEnv) read(t *testing.T, consumer string) []RatingStreamMessage {
	t.Helper()
	msgs, err := e.source.Read(t.Context(), e.keys.Shard, consumer, 10, -1)
	require.NoError(t, err)
	return msgs
}

func TestNewRatingStreamSource(t *testing.T) {
	cache, _ := newTestRedis(t)
	keySpace, err := NewRatingKeySpace(1)
	require.NoError(t, err)

	t.Run("rejects nil cache", func(t *testing.T) {
		source, err := NewRatingStreamSource(nil, keySpace, testRatingConsumerGroup)
		require.Error(t, err)
		require.Nil(t, source)
	})

	t.Run("rejects zero value keyspace", func(t *testing.T) {
		source, err := NewRatingStreamSource(cache, RatingKeySpace{}, testRatingConsumerGroup)
		require.ErrorIs(t, err, ErrInvalidRatingCommandShards)
		require.Nil(t, source)
	})

	t.Run("rejects blank consumer group", func(t *testing.T) {
		source, err := NewRatingStreamSource(cache, keySpace, "   ")
		require.Error(t, err)
		require.Nil(t, source)
	})

	t.Run("accepts valid dependencies", func(t *testing.T) {
		source, err := NewRatingStreamSource(cache, keySpace, "  "+testRatingConsumerGroup+"  ")
		require.NoError(t, err)
		require.NotNil(t, source)
		require.Equal(t, testRatingConsumerGroup, source.group)
	})
}

func TestRatingStreamSourceEnsureGroupIsIdempotent(t *testing.T) {
	env := newRatingStreamTestEnv(t)

	require.NoError(t, env.source.EnsureGroup(t.Context(), env.keys.Shard))
	require.NoError(t, env.source.EnsureGroup(t.Context(), env.keys.Shard))
	require.True(t, env.mr.Exists(env.keys.CommandStream))
}

func TestRatingStreamSourceEnsureGroupRejectsInvalidShard(t *testing.T) {
	env := newRatingStreamTestEnv(t)

	err := env.source.EnsureGroup(t.Context(), env.keys.Shard+1)
	require.Error(t, err)
}

func TestRatingStreamSourceReadParsesCommand(t *testing.T) {
	env := newRatingStreamTestEnv(t)
	env.applyLike(t)
	env.ensureGroup(t)

	msgs := env.read(t, "worker-a")

	require.Len(t, msgs, 1)
	require.NotEmpty(t, msgs[0].ID)
	require.NoError(t, msgs[0].ParseErr)
	require.Equal(t, "rating:7:10:6", msgs[0].Command.EventID)
	require.Equal(t, testRatingAccountID, msgs[0].Command.AccountID)
	require.Equal(t, testRatingVideoID, msgs[0].Command.VideoID)
	require.Equal(t, modelvideo.StatusLike, msgs[0].Command.Status)
	require.Equal(t, int64(6), msgs[0].Command.Version)
	require.Equal(t, time.UnixMilli(testRatingNowMillis), msgs[0].Command.OccurredAt)
	require.NotNil(t, msgs[0].Values)
}

func TestRatingStreamSourceReadReturnsEmptyWhenNoMessages(t *testing.T) {
	env := newRatingStreamTestEnv(t)
	env.ensureGroup(t)

	msgs := env.read(t, "worker-a")
	require.Empty(t, msgs)
}

func TestRatingStreamSourceReadKeepsParseError(t *testing.T) {
	env := newRatingStreamTestEnv(t)
	env.ensureGroup(t)

	_, err := env.raw.XAdd(t.Context(), &redis.XAddArgs{
		Stream: env.keys.CommandStream,
		Values: map[string]any{
			"event_id":    "rating:7:10:42",
			"account_id":  "7",
			"video_id":    "10",
			"status":      "257",
			"version":     "42",
			"occurred_at": "1795400000000",
		},
	}).Result()
	require.NoError(t, err)

	msgs := env.read(t, "worker-a")

	require.Len(t, msgs, 1)
	require.Error(t, msgs[0].ParseErr)
	require.Equal(t, modelvideo.RatingCommand{}, msgs[0].Command)
}

func TestRatingStreamSourceClaimTransfersOwnership(t *testing.T) {
	env := newRatingStreamTestEnv(t)
	env.applyLike(t)
	env.ensureGroup(t)

	first := env.read(t, "worker-a")
	require.Len(t, first, 1)

	claimed, next, err := env.source.Claim(
		t.Context(),
		env.keys.Shard,
		"worker-b",
		0,
		"0-0",
		10,
	)
	require.NoError(t, err)
	require.NotEmpty(t, next)
	require.Len(t, claimed, 1)
	require.Equal(t, first[0].ID, claimed[0].ID)
	require.NoError(t, claimed[0].ParseErr)
	require.Equal(t, first[0].Command, claimed[0].Command)

	count, err := env.source.DeliveryCount(t.Context(), env.keys.Shard, claimed[0].ID)
	require.NoError(t, err)
	require.Equal(t, int64(2), count)
}

func TestRatingStreamSourceMoveToFailed(t *testing.T) {
	env := newRatingStreamTestEnv(t)
	env.applyLike(t)
	env.ensureGroup(t)

	msgs := env.read(t, "worker-a")
	require.Len(t, msgs, 1)

	require.NoError(t, env.source.MoveToFailed(
		t.Context(),
		env.keys.Shard,
		msgs[0],
		"invalid status",
	))

	failedLen, err := env.raw.XLen(t.Context(), env.keys.FailedStream).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), failedLen)

	mainLen, err := env.raw.XLen(t.Context(), env.keys.CommandStream).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), mainLen, "XACK 不应删除 Stream entry")

	pending, err := env.raw.XPendingExt(t.Context(), &redis.XPendingExtArgs{
		Stream: env.keys.CommandStream,
		Group:  testRatingConsumerGroup,
		Start:  "-",
		End:    "+",
		Count:  10,
	}).Result()
	require.NoError(t, err)
	require.Empty(t, pending, "MoveToFailed 后不应再有 pending")

	failed, err := env.raw.XRange(t.Context(), env.keys.FailedStream, "-", "+").Result()
	require.NoError(t, err)
	require.Len(t, failed, 1)
	require.Equal(t, msgs[0].ID, failed[0].Values["source_stream_id"])
	require.Equal(t, "invalid status", failed[0].Values["error"])
	require.Contains(t, failed[0].Values, "failed_at")
	require.Equal(t, "rating:7:10:6", failed[0].Values["event_id"])
}

func TestRatingStreamSourceDeliveryCount(t *testing.T) {
	env := newRatingStreamTestEnv(t)
	env.applyLike(t)
	env.ensureGroup(t)

	msgs := env.read(t, "worker-a")
	require.Len(t, msgs, 1)

	count, err := env.source.DeliveryCount(t.Context(), env.keys.Shard, msgs[0].ID)
	require.NoError(t, err)
	require.Equal(t, int64(1), count)

	claimed, _, err := env.source.Claim(
		t.Context(),
		env.keys.Shard,
		"worker-b",
		0,
		"0-0",
		10,
	)
	require.NoError(t, err)
	require.Len(t, claimed, 1)

	count, err = env.source.DeliveryCount(t.Context(), env.keys.Shard, msgs[0].ID)
	require.NoError(t, err)
	require.Equal(t, int64(2), count)

	acked, err := env.raw.XAck(
		t.Context(),
		env.keys.CommandStream,
		testRatingConsumerGroup,
		msgs[0].ID,
	).Result()
	require.NoError(t, err)
	require.Equal(t, int64(1), acked)

	count, err = env.source.DeliveryCount(t.Context(), env.keys.Shard, msgs[0].ID)
	require.NoError(t, err)
	require.Equal(t, int64(0), count)
}

func TestParseRatingCommandRejectsInvalidFields(t *testing.T) {
	valid := map[string]any{
		"event_id":    "rating:7:10:42",
		"account_id":  "7",
		"video_id":    "10",
		"status":      "1",
		"version":     "42",
		"occurred_at": "1795400000000",
	}

	t.Run("valid", func(t *testing.T) {
		command, err := parseRatingCommand(valid)
		require.NoError(t, err)
		require.Equal(t, uint(7), command.AccountID)
		require.Equal(t, uint(10), command.VideoID)
		require.Equal(t, modelvideo.StatusLike, command.Status)
		require.Equal(t, int64(42), command.Version)
	})

	tests := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{
			name: "missing event id",
			mutate: func(values map[string]any) {
				delete(values, "event_id")
			},
		},
		{
			name: "empty event id",
			mutate: func(values map[string]any) {
				values["event_id"] = ""
			},
		},
		{
			name: "invalid account id",
			mutate: func(values map[string]any) {
				values["account_id"] = "0"
			},
		},
		{
			name: "invalid video id",
			mutate: func(values map[string]any) {
				values["video_id"] = "abc"
			},
		},
		{
			name: "invalid status",
			mutate: func(values map[string]any) {
				values["status"] = "9"
			},
		},
		{
			name: "status overflows int8",
			mutate: func(values map[string]any) {
				values["status"] = "257"
			},
		},
		{
			name: "invalid version",
			mutate: func(values map[string]any) {
				values["version"] = "0"
			},
		},
		{
			name: "invalid occurred at",
			mutate: func(values map[string]any) {
				values["occurred_at"] = "0"
			},
		},
		{
			name: "non-string account id",
			mutate: func(values map[string]any) {
				values["account_id"] = 7
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values := make(map[string]any, len(valid))
			for k, v := range valid {
				values[k] = v
			}
			tt.mutate(values)

			_, err := parseRatingCommand(values)
			require.Error(t, err)
		})
	}
}
