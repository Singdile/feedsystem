package video

import (
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

const testRatingConsumerGroup = "rating-db-workers"

func TestNewRatingCommandFinalizer(t *testing.T) {
	keySpace, err := NewRatingKeySpace(1)
	require.NoError(t, err)

	t.Run("rejects nil cache", func(t *testing.T) {
		finalizer, err := NewRatingCommandFinalizer(
			nil,
			keySpace,
			testRatingConsumerGroup,
			time.Hour,
		)
		require.Error(t, err)
		require.Nil(t, finalizer)
	})

	t.Run("rejects zero value keyspace", func(t *testing.T) {
		cache, _ := newTestRedis(t)

		finalizer, err := NewRatingCommandFinalizer(
			cache,
			RatingKeySpace{},
			testRatingConsumerGroup,
			time.Hour,
		)
		require.ErrorIs(t, err, ErrInvalidRatingCommandShards)
		require.Nil(t, finalizer)
	})

	t.Run("rejects blank consumer group", func(t *testing.T) {
		cache, _ := newTestRedis(t)

		finalizer, err := NewRatingCommandFinalizer(
			cache,
			keySpace,
			"   ",
			time.Hour,
		)
		require.Error(t, err)
		require.Nil(t, finalizer)
	})

	t.Run("rejects zero state ttl", func(t *testing.T) {
		cache, _ := newTestRedis(t)

		finalizer, err := NewRatingCommandFinalizer(
			cache,
			keySpace,
			testRatingConsumerGroup,
			0,
		)
		require.Error(t, err)
		require.Nil(t, finalizer)
	})

	t.Run("accepts valid dependencies and trims group", func(t *testing.T) {
		cache, _ := newTestRedis(t)

		finalizer, err := NewRatingCommandFinalizer(
			cache,
			keySpace,
			"  "+testRatingConsumerGroup+"  ",
			time.Hour,
		)
		require.NoError(t, err)
		require.NotNil(t, finalizer)
		require.Equal(t, testRatingConsumerGroup, finalizer.consumerGroup)
	})
}

func TestRatingCommandFinalizerFinalizesLatestVersion(t *testing.T) {
	finalizer, _, raw, keys := newRatingCommandFinalizerTest(t)
	seedRatingFinalizeState(t, raw, keys, 5, 4)
	require.NoError(t, raw.ZAdd(t.Context(), keys.PersistPending, redis.Z{
		Score:  5,
		Member: keys.PendingMember,
	}).Err())
	streamID := putRatingMessageInPEL(t, raw, keys)

	result, err := finalizer.Finalize(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		5,
		streamID,
	)

	require.NoError(t, err)
	require.Equal(t, RatingFinalizeResult{
		PersistedVersion: 5,
		PendingRemoved:   true,
		Acked:            true,
	}, result)
	require.Equal(t, "5", raw.HGet(t.Context(), keys.State, "persisted_version").Val())
	require.ErrorIs(
		t,
		raw.ZScore(t.Context(), keys.PersistPending, keys.PendingMember).Err(),
		redis.Nil,
	)
	requireRatingPendingCount(t, raw, keys, 0)
}

func TestRatingCommandFinalizerKeepsNewerPendingVersion(t *testing.T) {
	finalizer, _, raw, keys := newRatingCommandFinalizerTest(t)
	seedRatingFinalizeState(t, raw, keys, 7, 4)
	require.NoError(t, raw.ZAdd(t.Context(), keys.PersistPending, redis.Z{
		Score:  7,
		Member: keys.PendingMember,
	}).Err())
	streamID := putRatingMessageInPEL(t, raw, keys)

	result, err := finalizer.Finalize(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		5,
		streamID,
	)

	require.NoError(t, err)
	require.Equal(t, RatingFinalizeResult{
		PersistedVersion: 5,
		PendingRemoved:   false,
		Acked:            true,
	}, result)
	require.Equal(t, "5", raw.HGet(t.Context(), keys.State, "persisted_version").Val())
	pendingVersion, err := raw.ZScore(
		t.Context(),
		keys.PersistPending,
		keys.PendingMember,
	).Result()
	require.NoError(t, err)
	require.Equal(t, float64(7), pendingVersion)
	requireRatingPendingCount(t, raw, keys, 0)
}

func TestRatingCommandFinalizerDoesNotRegressPersistedVersion(t *testing.T) {
	finalizer, _, raw, keys := newRatingCommandFinalizerTest(t)
	seedRatingFinalizeState(t, raw, keys, 7, 7)
	require.NoError(t, raw.ZAdd(t.Context(), keys.PersistPending, redis.Z{
		Score:  7,
		Member: keys.PendingMember,
	}).Err())
	streamID := putRatingMessageInPEL(t, raw, keys)

	result, err := finalizer.Finalize(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		5,
		streamID,
	)

	require.NoError(t, err)
	require.Equal(t, RatingFinalizeResult{
		PersistedVersion: 7,
		PendingRemoved:   true,
		Acked:            true,
	}, result)
	require.Equal(t, "7", raw.HGet(t.Context(), keys.State, "persisted_version").Val())
	requireRatingPendingCount(t, raw, keys, 0)
}

func TestRatingCommandFinalizerRejectsMissingStateWithoutAck(t *testing.T) {
	finalizer, _, raw, keys := newRatingCommandFinalizerTest(t)
	require.NoError(t, raw.ZAdd(t.Context(), keys.PersistPending, redis.Z{
		Score:  5,
		Member: keys.PendingMember,
	}).Err())
	streamID := putRatingMessageInPEL(t, raw, keys)

	result, err := finalizer.Finalize(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		5,
		streamID,
	)

	require.ErrorIs(t, err, ErrRatingFinalizeStateMissing)
	require.Equal(t, RatingFinalizeResult{}, result)
	pendingVersion, scoreErr := raw.ZScore(
		t.Context(),
		keys.PersistPending,
		keys.PendingMember,
	).Result()
	require.NoError(t, scoreErr)
	require.Equal(t, float64(5), pendingVersion)
	requireRatingPendingCount(t, raw, keys, 1)
}

func TestRatingCommandFinalizerRejectsPersistedVersionAheadWithoutAck(t *testing.T) {
	tests := []struct {
		name                    string
		stateVersion            int64
		currentPersistedVersion int64
		persistedVersion        int64
	}{
		{
			name:                    "incoming mysql version is ahead",
			stateVersion:            5,
			currentPersistedVersion: 4,
			persistedVersion:        6,
		},
		{
			name:                    "stored persisted version is ahead",
			stateVersion:            5,
			currentPersistedVersion: 6,
			persistedVersion:        5,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			finalizer, _, raw, keys := newRatingCommandFinalizerTest(t)
			seedRatingFinalizeState(
				t,
				raw,
				keys,
				tt.stateVersion,
				tt.currentPersistedVersion,
			)
			require.NoError(t, raw.ZAdd(t.Context(), keys.PersistPending, redis.Z{
				Score:  5,
				Member: keys.PendingMember,
			}).Err())
			streamID := putRatingMessageInPEL(t, raw, keys)

			result, err := finalizer.Finalize(
				t.Context(),
				testRatingAccountID,
				testRatingVideoID,
				tt.persistedVersion,
				streamID,
			)

			require.ErrorIs(t, err, ErrRatingPersistedAhead)
			require.Equal(t, RatingFinalizeResult{}, result)
			require.Equal(
				t,
				strconv.FormatInt(tt.currentPersistedVersion, 10),
				raw.HGet(t.Context(), keys.State, "persisted_version").Val(),
			)
			pendingVersion, scoreErr := raw.ZScore(
				t.Context(),
				keys.PersistPending,
				keys.PendingMember,
			).Result()
			require.NoError(t, scoreErr)
			require.Equal(t, float64(5), pendingVersion)
			requireRatingPendingCount(t, raw, keys, 1)
		})
	}
}

func TestRatingCommandFinalizerAcksWhenPendingMemberIsMissing(t *testing.T) {
	finalizer, _, raw, keys := newRatingCommandFinalizerTest(t)
	seedRatingFinalizeState(t, raw, keys, 5, 4)
	streamID := putRatingMessageInPEL(t, raw, keys)

	result, err := finalizer.Finalize(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		5,
		streamID,
	)

	require.NoError(t, err)
	require.Equal(t, RatingFinalizeResult{
		PersistedVersion: 5,
		PendingRemoved:   false,
		Acked:            true,
	}, result)
	require.Equal(t, "5", raw.HGet(t.Context(), keys.State, "persisted_version").Val())
	requireRatingPendingCount(t, raw, keys, 0)
}

func TestRatingCommandFinalizerIsIdempotent(t *testing.T) {
	finalizer, _, raw, keys := newRatingCommandFinalizerTest(t)
	seedRatingFinalizeState(t, raw, keys, 5, 4)
	require.NoError(t, raw.ZAdd(t.Context(), keys.PersistPending, redis.Z{
		Score:  5,
		Member: keys.PendingMember,
	}).Err())
	streamID := putRatingMessageInPEL(t, raw, keys)

	first, err := finalizer.Finalize(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		5,
		streamID,
	)
	require.NoError(t, err)
	require.True(t, first.PendingRemoved)
	require.True(t, first.Acked)

	second, err := finalizer.Finalize(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		5,
		streamID,
	)
	require.NoError(t, err)
	require.Equal(t, RatingFinalizeResult{
		PersistedVersion: 5,
		PendingRemoved:   false,
		Acked:            false,
	}, second)
	requireRatingPendingCount(t, raw, keys, 0)
}

func TestRatingCommandFinalizerRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name             string
		accountID        uint
		videoID          uint
		persistedVersion int64
		streamID         string
	}{
		{
			name:             "missing account id",
			videoID:          testRatingVideoID,
			persistedVersion: 1,
			streamID:         "1-0",
		},
		{
			name:             "missing video id",
			accountID:        testRatingAccountID,
			persistedVersion: 1,
			streamID:         "1-0",
		},
		{
			name:             "negative persisted version",
			accountID:        testRatingAccountID,
			videoID:          testRatingVideoID,
			persistedVersion: -1,
			streamID:         "1-0",
		},
		{
			name:             "missing stream id",
			accountID:        testRatingAccountID,
			videoID:          testRatingVideoID,
			persistedVersion: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			finalizer, mr, _, _ := newRatingCommandFinalizerTest(t)

			result, err := finalizer.Finalize(
				t.Context(),
				tt.accountID,
				tt.videoID,
				tt.persistedVersion,
				tt.streamID,
			)

			require.Error(t, err)
			require.Equal(t, RatingFinalizeResult{}, result)
			require.Empty(t, mr.Keys())
		})
	}
}

func TestParseRatingFinalizeResultRejectsUnexpectedResult(t *testing.T) {
	tests := []struct {
		name   string
		result any
	}{
		{name: "wrong result type", result: "not-an-array"},
		{name: "wrong result length", result: []any{int64(0)}},
		{name: "wrong code type", result: []any{"0", int64(5), int64(1), int64(1)}},
		{name: "unknown code", result: []any{int64(99), int64(5), int64(1), int64(1)}},
		{name: "wrong persisted version type", result: []any{int64(0), "5", int64(1), int64(1)}},
		{name: "wrong pending result type", result: []any{int64(0), int64(5), "1", int64(1)}},
		{name: "wrong ack result type", result: []any{int64(0), int64(5), int64(1), "1"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := parseRatingFinalizeResult(tt.result)
			require.Error(t, err)
			require.Equal(t, RatingFinalizeResult{}, result)
		})
	}

	result, err := parseRatingFinalizeResult([]any{
		int64(1),
		int64(0),
		int64(0),
		int64(0),
	})
	require.ErrorIs(t, err, ErrRatingFinalizeStateMissing)
	require.Equal(t, RatingFinalizeResult{}, result)

	result, err = parseRatingFinalizeResult([]any{
		int64(2),
		int64(5),
		int64(0),
		int64(0),
	})
	require.ErrorIs(t, err, ErrRatingPersistedAhead)
	require.Equal(t, RatingFinalizeResult{}, result)
}

func newRatingCommandFinalizerTest(
	t *testing.T,
) (*ratingCommandFinalizer, *miniredis.Miniredis, *redis.Client, RatingRedisKeys) {
	t.Helper()

	cache, mr := newTestRedis(t)
	keySpace, err := NewRatingKeySpace(1)
	require.NoError(t, err)
	finalizer, err := NewRatingCommandFinalizer(
		cache,
		keySpace,
		testRatingConsumerGroup,
		time.Hour,
	)
	require.NoError(t, err)
	keys, err := keySpace.KeysFor(testRatingAccountID, testRatingVideoID)
	require.NoError(t, err)

	raw := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() {
		require.NoError(t, raw.Close())
	})

	return finalizer, mr, raw, keys
}

func seedRatingFinalizeState(
	t *testing.T,
	raw *redis.Client,
	keys RatingRedisKeys,
	stateVersion int64,
	persistedVersion int64,
) {
	t.Helper()
	require.NoError(t, raw.HSet(t.Context(), keys.State, map[string]any{
		"status":            1,
		"version":           stateVersion,
		"enqueued_version":  stateVersion,
		"persisted_version": persistedVersion,
	}).Err())
}

func putRatingMessageInPEL(
	t *testing.T,
	raw *redis.Client,
	keys RatingRedisKeys,
) string {
	t.Helper()
	ctx := t.Context()

	require.NoError(t, raw.XGroupCreateMkStream(
		ctx,
		keys.CommandStream,
		testRatingConsumerGroup,
		"0",
	).Err())

	streamID, err := raw.XAdd(ctx, &redis.XAddArgs{
		Stream: keys.CommandStream,
		Values: map[string]any{
			"event_id":   "rating:7:10:5",
			"account_id": testRatingAccountID,
			"video_id":   testRatingVideoID,
			"status":     1,
			"version":    5,
		},
	}).Result()
	require.NoError(t, err)

	streams, err := raw.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    testRatingConsumerGroup,
		Consumer: "worker-1",
		Streams:  []string{keys.CommandStream, ">"},
		Count:    1,
	}).Result()
	require.NoError(t, err)
	require.Len(t, streams, 1)
	require.Len(t, streams[0].Messages, 1)
	require.Equal(t, streamID, streams[0].Messages[0].ID)

	return streamID
}

func requireRatingPendingCount(
	t *testing.T,
	raw *redis.Client,
	keys RatingRedisKeys,
	want int64,
) {
	t.Helper()
	pending, err := raw.XPending(
		t.Context(),
		keys.CommandStream,
		testRatingConsumerGroup,
	).Result()
	require.NoError(t, err)
	require.Equal(t, want, pending.Count)
}

func TestRatingCommandFinalizerDeletesStreamEntry(t *testing.T) {
	finalizer, _, raw, keys := newRatingCommandFinalizerTest(t)
	seedRatingFinalizeState(t, raw, keys, 5, 4)
	require.NoError(t, raw.ZAdd(t.Context(), keys.PersistPending, redis.Z{
		Score:  5,
		Member: keys.PendingMember,
	}).Err())
	streamID := putRatingMessageInPEL(t, raw, keys)

	require.Equal(
		t,
		int64(1),
		raw.XLen(t.Context(), keys.CommandStream).Val(),
		"Finalize 前消息应存在",
	)

	first, err := finalizer.Finalize(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		5,
		streamID,
	)
	require.NoError(t, err)
	require.True(t, first.Acked)
	require.Equal(
		t,
		int64(0),
		raw.XLen(t.Context(), keys.CommandStream).Val(),
		"落库后应删除 Stream Entry，避免无限增长",
	)

	// 重复 Finalize 不应报错，也不应重新创建消息。
	second, err := finalizer.Finalize(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		5,
		streamID,
	)
	require.NoError(t, err)
	require.False(t, second.Acked)
	require.Equal(
		t,
		int64(0),
		raw.XLen(t.Context(), keys.CommandStream).Val(),
	)
}

func TestRatingCommandFinalizerStateTTL(t *testing.T) {
	t.Run("落库追平后设置 TTL", func(t *testing.T) {
		finalizer, mr, raw, keys := newRatingCommandFinalizerTest(t)
		seedRatingFinalizeState(t, raw, keys, 5, 4)
		require.NoError(t, raw.ZAdd(t.Context(), keys.PersistPending, redis.Z{
			Score:  5,
			Member: keys.PendingMember,
		}).Err())
		streamID := putRatingMessageInPEL(t, raw, keys)

		_, err := finalizer.Finalize(
			t.Context(),
			testRatingAccountID,
			testRatingVideoID,
			5,
			streamID,
		)
		require.NoError(t, err)
		require.Positive(t, mr.TTL(keys.State))
	})

	t.Run("无 pending 且追平后设置 TTL", func(t *testing.T) {
		finalizer, mr, raw, keys := newRatingCommandFinalizerTest(t)
		seedRatingFinalizeState(t, raw, keys, 5, 4)
		streamID := putRatingMessageInPEL(t, raw, keys)

		_, err := finalizer.Finalize(
			t.Context(),
			testRatingAccountID,
			testRatingVideoID,
			5,
			streamID,
		)
		require.NoError(t, err)
		require.Positive(t, mr.TTL(keys.State))
	})

	t.Run("State 已前进时不设置 TTL", func(t *testing.T) {
		finalizer, mr, raw, keys := newRatingCommandFinalizerTest(t)
		seedRatingFinalizeState(t, raw, keys, 7, 4)
		require.NoError(t, raw.ZAdd(t.Context(), keys.PersistPending, redis.Z{
			Score:  7,
			Member: keys.PendingMember,
		}).Err())
		streamID := putRatingMessageInPEL(t, raw, keys)

		_, err := finalizer.Finalize(
			t.Context(),
			testRatingAccountID,
			testRatingVideoID,
			5,
			streamID,
		)
		require.NoError(t, err)
		require.Zero(t, mr.TTL(keys.State))
	})
}
