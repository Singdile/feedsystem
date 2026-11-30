package video

import (
	"strconv"
	"testing"
	"time"

	modelvideo "feedsystem/internal/model/video"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"
)

func newRatingStreamRepairerTest(
	t *testing.T,
) (*ratingStreamRepairer, *miniredis.Miniredis, RatingRedisKeys, *ratingCommandStore) {
	t.Helper()

	store, mr, keys := newRatingCommandStoreTest(t)

	repairer, err := NewRatingStreamRepairer(store.cache, store.keySpace, time.Minute, time.Hour)
	require.NoError(t, err)
	repairer.now = func() time.Time { return time.UnixMilli(testRatingNowMillis) }

	return repairer, mr, keys, store
}

func seedRepairState(
	t *testing.T,
	mr *miniredis.Miniredis,
	keys RatingRedisKeys,
	status, version, enqueuedVersion, persistedVersion int64,
	updatedAt string,
	pendingScore float64,
) {
	t.Helper()

	mr.HSet(keys.State,
		"status", strconv.FormatInt(status, 10),
		"version", strconv.FormatInt(version, 10),
		"enqueued_version", strconv.FormatInt(enqueuedVersion, 10),
		"persisted_version", strconv.FormatInt(persistedVersion, 10),
		"updated_at", updatedAt,
		"enqueued_at", updatedAt,
	)

	_, err := mr.ZAdd(keys.PersistPending, pendingScore, keys.PendingMember)
	require.NoError(t, err)
}

func onlyStreamValues(t *testing.T, mr *miniredis.Miniredis, key string) map[string]string {
	t.Helper()

	entries, err := mr.Stream(key)
	require.NoError(t, err)
	require.Len(t, entries, 1)

	return streamValues(entries[0].Values)
}

func TestNewRatingStreamRepairer(t *testing.T) {
	keySpace, err := NewRatingKeySpace(1)
	require.NoError(t, err)

	t.Run("rejects nil cache", func(t *testing.T) {
		repairer, err := NewRatingStreamRepairer(nil, keySpace, time.Minute, time.Hour)
		require.Error(t, err)
		require.Nil(t, repairer)
	})

	t.Run("rejects zero value keyspace", func(t *testing.T) {
		cache, _ := newTestRedis(t)
		repairer, err := NewRatingStreamRepairer(cache, RatingKeySpace{}, time.Minute, time.Hour)
		require.ErrorIs(t, err, ErrInvalidRatingCommandShards)
		require.Nil(t, repairer)
	})

	t.Run("rejects zero persist sla", func(t *testing.T) {
		cache, _ := newTestRedis(t)
		repairer, err := NewRatingStreamRepairer(cache, keySpace, 0, time.Hour)
		require.Error(t, err)
		require.Nil(t, repairer)
	})

	t.Run("rejects zero state ttl", func(t *testing.T) {
		cache, _ := newTestRedis(t)
		repairer, err := NewRatingStreamRepairer(cache, keySpace, time.Minute, 0)
		require.Error(t, err)
		require.Nil(t, repairer)
	})

	t.Run("accepts valid dependencies", func(t *testing.T) {
		cache, _ := newTestRedis(t)
		repairer, err := NewRatingStreamRepairer(cache, keySpace, time.Minute, time.Hour)
		require.NoError(t, err)
		require.NotNil(t, repairer)
		require.Len(t, repairer.offsets, 1)
	})
}

func TestParsePendingMember(t *testing.T) {
	t.Run("valid", func(t *testing.T) {
		accountID, videoID, err := parsePendingMember("7:10")
		require.NoError(t, err)
		require.Equal(t, uint(7), accountID)
		require.Equal(t, uint(10), videoID)
	})

	tests := []struct {
		name   string
		member string
	}{
		{name: "empty", member: ""},
		{name: "missing video", member: "7"},
		{name: "missing video id", member: "7:"},
		{name: "missing account id", member: ":10"},
		{name: "zero account id", member: "0:10"},
		{name: "zero video id", member: "7:0"},
		{name: "non numeric account", member: "a:10"},
		{name: "non numeric video", member: "7:b"},
		{name: "too many parts", member: "7:10:20"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, _, err := parsePendingMember(tt.member)
			require.Error(t, err)
		})
	}
}

func TestRatingStreamRepairerRejectsZeroLimit(t *testing.T) {
	repairer, _, _, _ := newRatingStreamRepairerTest(t)

	_, err := repairer.RepairBatch(t.Context(), 0)
	require.Error(t, err)
}

func TestRatingStreamRepairerEnqueuesMissingCommand(t *testing.T) {
	repairer, mr, keys, store := newRatingStreamRepairerTest(t)

	// 让 XADD 失败，制造“State 已更新、Stream 无命令”
	require.NoError(t, mr.Set(keys.CommandStream, "not-a-stream"))
	_, err := store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusLike,
		&modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: 5},
	)
	require.Error(t, err)

	// 恢复成合法 stream
	mr.Del(keys.CommandStream)

	repaired, err := repairer.RepairBatch(t.Context(), 10)
	require.NoError(t, err)
	require.Equal(t, 1, repaired)

	values := onlyStreamValues(t, mr, keys.CommandStream)
	require.Equal(t, "rating:7:10:6", values["event_id"])
	require.Equal(t, "7", values["account_id"])
	require.Equal(t, "10", values["video_id"])
	require.Equal(t, "1", values["status"])
	require.Equal(t, "6", values["version"])

	require.Equal(t, "6", mr.HGet(keys.State, "enqueued_version"))
	require.NotEmpty(t, mr.HGet(keys.State, "last_stream_id"))

	// pending 仍保留，等待 Finalizer 落库后清理
	score, err := mr.ZScore(keys.PersistPending, keys.PendingMember)
	require.NoError(t, err)
	require.Equal(t, float64(6), score)
}

func TestRatingStreamRepairerSkipsAlreadyEnqueued(t *testing.T) {
	repairer, mr, keys, store := newRatingStreamRepairerTest(t)

	_, err := store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusLike,
		&modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: 5},
	)
	require.NoError(t, err)

	entriesBefore, err := mr.Stream(keys.CommandStream)
	require.NoError(t, err)
	require.Len(t, entriesBefore, 1)

	repaired, err := repairer.RepairBatch(t.Context(), 10)
	require.NoError(t, err)
	require.Zero(t, repaired)

	entriesAfter, err := mr.Stream(keys.CommandStream)
	require.NoError(t, err)
	require.Len(t, entriesAfter, 1, "已入队时不应重复 XADD")
}

func TestRatingStreamRepairerSkipsMissingState(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)

	_, err := mr.ZAdd(keys.PersistPending, 6, keys.PendingMember)
	require.NoError(t, err)

	repaired, err := repairer.RepairBatch(t.Context(), 10)
	require.NoError(t, err)
	require.Zero(t, repaired)

	require.False(t, mr.Exists(keys.CommandStream))

	score, err := mr.ZScore(keys.PersistPending, keys.PendingMember)
	require.NoError(t, err)
	require.Equal(t, float64(6), score, "State 缺失时应保留 pending")
}

func TestRatingStreamRepairerRejectsInvalidStatus(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
	seedRepairState(t, mr, keys, 9, 6, 5, 5, "1795400000000", 6)

	repaired, err := repairer.RepairBatch(t.Context(), 10)
	require.NoError(t, err)
	require.Zero(t, repaired)
	require.False(t, mr.Exists(keys.CommandStream))
}

func TestRatingStreamRepairerRejectsStateOlderThanPending(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
	seedRepairState(t, mr, keys, 1, 5, 5, 5, "1795400000000", 6)

	repaired, err := repairer.RepairBatch(t.Context(), 10)
	require.NoError(t, err)
	require.Zero(t, repaired)
	require.False(t, mr.Exists(keys.CommandStream))
}

func TestRatingStreamRepairerUsesNowWhenUpdatedAtEmpty(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
	seedRepairState(t, mr, keys, 1, 6, 5, 5, "", 6)

	repaired, err := repairer.RepairBatch(t.Context(), 10)
	require.NoError(t, err)
	require.Equal(t, 1, repaired)

	values := onlyStreamValues(t, mr, keys.CommandStream)
	require.Equal(t, strconv.FormatInt(testRatingNowMillis, 10), values["occurred_at"])
}

func TestRatingStreamRepairerIsIdempotent(t *testing.T) {
	repairer, mr, keys, store := newRatingStreamRepairerTest(t)

	require.NoError(t, mr.Set(keys.CommandStream, "not-a-stream"))
	_, err := store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusLike,
		&modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: 5},
	)
	require.Error(t, err)
	mr.Del(keys.CommandStream)

	first, err := repairer.RepairBatch(t.Context(), 10)
	require.NoError(t, err)
	require.Equal(t, 1, first)

	second, err := repairer.RepairBatch(t.Context(), 10)
	require.NoError(t, err)
	require.Zero(t, second)

	entries, err := mr.Stream(keys.CommandStream)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

func TestRatingStreamRepairerSkipsInvalidMember(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)

	seedRepairState(t, mr, keys, 1, 6, 5, 5, "1795400000000", 6)
	_, err := mr.ZAdd(keys.PersistPending, 1, "bad-member")
	require.NoError(t, err)

	repaired, err := repairer.RepairBatch(t.Context(), 10)
	require.NoError(t, err)
	require.Equal(t, 1, repaired)

	entries, err := mr.Stream(keys.CommandStream)
	require.NoError(t, err)
	require.Len(t, entries, 1)

	_, err = mr.ZScore(keys.PersistPending, "bad-member")
	require.NoError(t, err, "非法 member 不应被删除")
}

func TestRatingStreamRepairerCursorAdvances(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)

	keySpace := repairer.keySpace
	secondKeys, err := keySpace.KeysFor(8, 20)
	require.NoError(t, err)
	require.Equal(t, keys.Shard, secondKeys.Shard, "两个 member 必须在同一 shard")

	seedRepairState(t, mr, keys, 1, 6, 5, 5, "1795400000000", 6)
	seedRepairState(t, mr, secondKeys, 1, 6, 5, 5, "1795400000000", 6)

	first, err := repairer.RepairBatch(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, first)

	second, err := repairer.RepairBatch(t.Context(), 1)
	require.NoError(t, err)
	require.Equal(t, 1, second)

	entries, err := mr.Stream(keys.CommandStream)
	require.NoError(t, err)
	require.Len(t, entries, 2, "两轮应分别处理两个 member")
}

func TestRatingStreamRepairerSkipsWithinSLA(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
	enqueuedAt := strconv.FormatInt(testRatingNowMillis-1_000, 10)

	seedRepairState(t, mr, keys, 1, 6, 6, 5, enqueuedAt, 6)

	repaired, err := repairer.RepairBatch(t.Context(), 10)

	require.NoError(t, err)
	require.Zero(t, repaired)
	require.False(t, mr.Exists(keys.CommandStream))
}

func TestRatingStreamRepairerRepairsAfterSLA(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
	enqueuedAt := strconv.FormatInt(testRatingNowMillis-61_000, 10)

	seedRepairState(t, mr, keys, 1, 6, 6, 5, enqueuedAt, 6)

	repaired, err := repairer.RepairBatch(t.Context(), 10)

	require.NoError(t, err)
	require.Equal(t, 1, repaired)

	values := onlyStreamValues(t, mr, keys.CommandStream)
	require.Equal(t, "6", values["version"])
	require.Equal(
		t,
		strconv.FormatInt(testRatingNowMillis, 10),
		mr.HGet(keys.State, "enqueued_at"),
		"补发后应刷新 enqueued_at",
	)
}

func TestRatingStreamRepairerUsesUpdatedAtWhenEnqueuedAtMissing(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
	updatedAt := strconv.FormatInt(testRatingNowMillis-1_000, 10)

	seedRepairState(t, mr, keys, 1, 6, 6, 5, updatedAt, 6)
	mr.HDel(keys.State, "enqueued_at")

	repaired, err := repairer.RepairBatch(t.Context(), 10)

	require.NoError(t, err)
	require.Zero(t, repaired)
	require.False(t, mr.Exists(keys.CommandStream))
}

func TestRatingStreamRepairerRepairsWhenAllTimestampsMissing(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)

	seedRepairState(t, mr, keys, 1, 6, 6, 5, "", 6)

	repaired, err := repairer.RepairBatch(t.Context(), 10)

	require.NoError(t, err)
	require.Equal(t, 1, repaired)

	entries, err := mr.Stream(keys.CommandStream)
	require.NoError(t, err)
	require.Len(t, entries, 1)
}

func TestRatingStreamRepairerClearsPersistedPending(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
	enqueuedAt := strconv.FormatInt(testRatingNowMillis, 10)

	seedRepairState(t, mr, keys, 1, 6, 6, 6, enqueuedAt, 6)

	repaired, err := repairer.RepairBatch(t.Context(), 10)

	require.NoError(t, err)
	require.Zero(t, repaired)
	require.False(t, mr.Exists(keys.CommandStream))
	require.False(t, mr.Exists(keys.PersistPending), "已落库的 member 应被清理")
}

func TestRatingStreamRepairerRejectsPersistedAhead(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
	enqueuedAt := strconv.FormatInt(testRatingNowMillis, 10)

	seedRepairState(t, mr, keys, 1, 6, 6, 7, enqueuedAt, 6)

	repaired, err := repairer.RepairBatch(t.Context(), 10)

	require.NoError(t, err)
	require.Zero(t, repaired)
	require.False(t, mr.Exists(keys.CommandStream))

	members, err := mr.ZMembers(keys.PersistPending)
	require.NoError(t, err)
	require.Len(t, members, 1, "状态损坏时不能清理 pending")
}

func TestRatingStreamRepairerStateTTL(t *testing.T) {
	t.Run("清理已落库的残留 pending 后设置 TTL", func(t *testing.T) {
		repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
		seedRepairState(t, mr, keys, 1, 6, 6, 6, "1795400000000", 6)

		repaired, err := repairer.RepairBatch(t.Context(), 10)

		require.NoError(t, err)
		require.Zero(t, repaired)
		require.Positive(t, mr.TTL(keys.State))
	})

	t.Run("补发命令时清除 TTL", func(t *testing.T) {
		repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
		seedRepairState(t, mr, keys, 1, 6, 5, 5, "1795400000000", 6)

		repaired, err := repairer.RepairBatch(t.Context(), 10)

		require.NoError(t, err)
		require.Equal(t, 1, repaired)
		require.Zero(t, mr.TTL(keys.State))
	})

	t.Run("已入队且未超 SLA 时不设置 TTL", func(t *testing.T) {
		repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
		seedRepairState(t, mr, keys, 1, 6, 6, 5, "1795400000000", 6)

		repaired, err := repairer.RepairBatch(t.Context(), 10)

		require.NoError(t, err)
		require.Zero(t, repaired)
		require.Zero(t, mr.TTL(keys.State))
	})
}

func TestRatingStreamRepairerClearsTTLWhenAlreadyEnqueued(t *testing.T) {
	repairer, mr, keys, _ := newRatingStreamRepairerTest(t)
	seedRepairState(t, mr, keys, 1, 6, 6, 5, "1795400000000", 6)
	mr.SetTTL(keys.State, time.Hour)

	repaired, err := repairer.RepairBatch(t.Context(), 10)

	require.NoError(t, err)
	require.Zero(t, repaired)
	require.Zero(t, mr.TTL(keys.State), "仍有 pending 时应清除 TTL")
}
