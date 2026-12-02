package video

import (
	"context"
	modelvideo "feedsystem/internal/model/video"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"
)

const (
	testRatingAccountID = uint(7)
	testRatingVideoID   = uint(10)
	testRatingNowMillis = int64(1_795_400_000_000)
)

func TestNewRatingCommandStore(t *testing.T) {
	keySpace, err := NewRatingKeySpace(1)
	require.NoError(t, err)

	t.Run("rejects nil cache", func(t *testing.T) {
		store, err := NewRatingCommandStore(nil, keySpace, time.Hour)
		require.Error(t, err)
		require.Nil(t, store)
	})

	t.Run("rejects zero value keyspace", func(t *testing.T) {
		cache, _ := newTestRedis(t)

		store, err := NewRatingCommandStore(cache, RatingKeySpace{}, time.Hour)
		require.ErrorIs(t, err, ErrInvalidRatingCommandShards)
		require.Nil(t, store)
	})

	t.Run("accepts valid dependencies", func(t *testing.T) {
		cache, _ := newTestRedis(t)

		store, err := NewRatingCommandStore(cache, keySpace, time.Hour)
		require.NoError(t, err)
		require.NotNil(t, store)
	})
}

func TestRatingCommandStoreApplyRequiresSeedForMissingState(t *testing.T) {
	store, mr, keys := newRatingCommandStoreTest(t)

	accepted, err := store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusLike,
		nil,
	)

	require.ErrorIs(t, err, ErrRatingStateMissing)
	require.Equal(t, modelvideo.RatingAccepted{}, accepted)
	require.False(t, mr.Exists(keys.State))
	require.False(t, mr.Exists(keys.CommandStream))
	require.False(t, mr.Exists(keys.PersistPending))
}

func TestRatingCommandStoreApplyInitializesUnchangedSeed(t *testing.T) {
	store, mr, keys := newRatingCommandStoreTest(t)
	seed := &modelvideo.RatingSeed{
		Status:  modelvideo.StatusNone,
		Version: 5,
	}

	accepted, err := store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusNone,
		seed,
	)

	require.NoError(t, err)
	require.Equal(t, modelvideo.RatingAccepted{
		Status:  modelvideo.StatusNone,
		Version: 5,
		Changed: false,
	}, accepted)
	requireRatingState(t, mr, keys, map[string]string{
		"status":            "0",
		"version":           "5",
		"enqueued_version":  "5",
		"persisted_version": "5",
		"updated_at":        "1795400000000",
	})
	require.False(t, mr.Exists(keys.CommandStream))
	require.False(t, mr.Exists(keys.PersistPending))
}

func TestRatingCommandStoreApplyCreatesCommandAndSkipsDuplicate(t *testing.T) {
	store, mr, keys := newRatingCommandStoreTest(t)
	seed := &modelvideo.RatingSeed{
		Status:  modelvideo.StatusNone,
		Version: 5,
	}

	accepted, err := store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusLike,
		seed,
	)
	require.NoError(t, err)
	require.Equal(t, modelvideo.RatingAccepted{
		Status:  modelvideo.StatusLike,
		Version: 6,
		Changed: true,
	}, accepted)

	entries, err := mr.Stream(keys.CommandStream)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	require.Equal(t, map[string]string{
		"event_id":    "rating:7:10:6",
		"account_id":  "7",
		"video_id":    "10",
		"status":      "1",
		"version":     "6",
		"occurred_at": "1795400000000",
	}, streamValues(entries[0].Values))

	requireRatingState(t, mr, keys, map[string]string{
		"status":            "1",
		"version":           "6",
		"enqueued_version":  "6",
		"persisted_version": "5",
		"updated_at":        "1795400000000",
		"enqueued_at":       "1795400000000",
		"last_stream_id":    entries[0].ID,
	})
	pendingScore, err := mr.ZScore(keys.PersistPending, keys.PendingMember)
	require.NoError(t, err)
	require.Equal(t, float64(6), pendingScore)

	duplicate, err := store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusLike,
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, modelvideo.RatingAccepted{
		Status:  modelvideo.StatusLike,
		Version: 6,
		Changed: false,
	}, duplicate)

	entries, err = mr.Stream(keys.CommandStream)
	require.NoError(t, err)
	require.Len(t, entries, 1)
	pendingScore, err = mr.ZScore(keys.PersistPending, keys.PendingMember)
	require.NoError(t, err)
	require.Equal(t, float64(6), pendingScore)
}

func TestRatingCommandStoreApplyAdvancesExistingState(t *testing.T) {
	store, mr, keys := newRatingCommandStoreTest(t)
	seed := &modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: 5}

	_, err := store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusLike,
		seed,
	)
	require.NoError(t, err)

	accepted, err := store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusDislike,
		nil,
	)
	require.NoError(t, err)
	require.Equal(t, modelvideo.RatingAccepted{
		Status:  modelvideo.StatusDislike,
		Version: 7,
		Changed: true,
	}, accepted)

	entries, err := mr.Stream(keys.CommandStream)
	require.NoError(t, err)
	require.Len(t, entries, 2)
	require.Equal(t, "rating:7:10:7", streamValues(entries[1].Values)["event_id"])
	require.Equal(t, "-1", streamValues(entries[1].Values)["status"])

	require.Equal(t, "-1", mr.HGet(keys.State, "status"))
	require.Equal(t, "7", mr.HGet(keys.State, "version"))
	require.Equal(t, "7", mr.HGet(keys.State, "enqueued_version"))
	require.Equal(t, "5", mr.HGet(keys.State, "persisted_version"))
	pendingScore, err := mr.ZScore(keys.PersistPending, keys.PendingMember)
	require.NoError(t, err)
	require.Equal(t, float64(7), pendingScore)
}

func TestRatingCommandStoreApplyLeavesRepairableStateWhenXAddFails(t *testing.T) {
	store, mr, keys := newRatingCommandStoreTest(t)
	require.NoError(t, mr.Set(keys.CommandStream, "not-a-stream"))

	accepted, err := store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusLike,
		&modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: 5},
	)

	require.Error(t, err)
	require.Equal(t, modelvideo.RatingAccepted{}, accepted)
	require.Equal(t, "1", mr.HGet(keys.State, "status"))
	require.Equal(t, "6", mr.HGet(keys.State, "version"))
	require.Equal(t, "5", mr.HGet(keys.State, "enqueued_version"))
	require.Equal(t, "5", mr.HGet(keys.State, "persisted_version"))
	require.Equal(t, "", mr.HGet(keys.State, "enqueued_at"))
	require.Equal(t, "", mr.HGet(keys.State, "last_stream_id"))
	pendingScore, scoreErr := mr.ZScore(keys.PersistPending, keys.PendingMember)
	require.NoError(t, scoreErr)
	require.Equal(t, float64(6), pendingScore)
}

func TestRatingCommandStoreApplyRejectsInvalidInput(t *testing.T) {
	tests := []struct {
		name      string
		accountID uint
		videoID   uint
		status    int8
		seed      *modelvideo.RatingSeed
	}{
		{
			name:      "missing account id",
			accountID: 0,
			videoID:   testRatingVideoID,
			status:    modelvideo.StatusLike,
		},
		{
			name:      "missing video id",
			accountID: testRatingAccountID,
			videoID:   0,
			status:    modelvideo.StatusLike,
		},
		{
			name:      "invalid requested status",
			accountID: testRatingAccountID,
			videoID:   testRatingVideoID,
			status:    2,
		},
		{
			name:      "negative seed version",
			accountID: testRatingAccountID,
			videoID:   testRatingVideoID,
			status:    modelvideo.StatusLike,
			seed:      &modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: -1},
		},
		{
			name:      "invalid seed status",
			accountID: testRatingAccountID,
			videoID:   testRatingVideoID,
			status:    modelvideo.StatusLike,
			seed:      &modelvideo.RatingSeed{Status: 2, Version: 0},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, mr, _ := newRatingCommandStoreTest(t)

			accepted, err := store.Apply(
				t.Context(),
				tt.accountID,
				tt.videoID,
				tt.status,
				tt.seed,
			)

			require.Error(t, err)
			require.Equal(t, modelvideo.RatingAccepted{}, accepted)
			require.Empty(t, mr.Keys())
		})
	}
}

func TestParseApplyRatingResultRejectsUnexpectedResult(t *testing.T) {
	tests := []struct {
		name   string
		result any
	}{
		{name: "wrong result type", result: "not-an-array"},
		{name: "wrong result length", result: []any{int64(0)}},
		{name: "wrong code type", result: []any{"0", int64(1), int64(2), int64(1)}},
		{name: "unknown code", result: []any{int64(99), int64(1), int64(2), int64(1)}},
		{name: "wrong status type", result: []any{int64(0), "1", int64(2), int64(1)}},
		{name: "wrong version type", result: []any{int64(0), int64(1), "2", int64(1)}},
		{name: "wrong changed type", result: []any{int64(0), int64(1), int64(2), "1"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			accepted, err := parseApplyRatingResult(tt.result)
			require.Error(t, err)
			require.Equal(t, modelvideo.RatingAccepted{}, accepted)
		})
	}

	accepted, err := parseApplyRatingResult([]any{
		int64(1),
		int64(0),
		int64(0),
		int64(0),
	})
	require.ErrorIs(t, err, ErrRatingStateMissing)
	require.Equal(t, modelvideo.RatingAccepted{}, accepted)
}

func newRatingCommandStoreTest(t *testing.T) (*ratingCommandStore, *miniredis.Miniredis, RatingRedisKeys) {
	t.Helper()

	cache, mr := newTestRedis(t)
	keySpace, err := NewRatingKeySpace(1)
	require.NoError(t, err)
	store, err := NewRatingCommandStore(cache, keySpace, time.Hour)
	require.NoError(t, err)
	store.now = func() time.Time { return time.UnixMilli(testRatingNowMillis) }
	keys, err := keySpace.KeysFor(testRatingAccountID, testRatingVideoID)
	require.NoError(t, err)

	return store, mr, keys
}

func requireRatingState(
	t *testing.T,
	mr *miniredis.Miniredis,
	keys RatingRedisKeys,
	want map[string]string,
) {
	t.Helper()
	for field, value := range want {
		require.Equal(t, value, mr.HGet(keys.State, field), field)
	}
}

func streamValues(values []string) map[string]string {
	result := make(map[string]string, len(values)/2)
	for i := 0; i+1 < len(values); i += 2 {
		result[values[i]] = values[i+1]
	}
	return result
}

func TestRatingCommandStoreApplyStateTTL(t *testing.T) {
	ctx := t.Context()
	seed := &modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: 5}

	t.Run("seed 初始化且状态不变时设置 TTL", func(t *testing.T) {
		store, mr, keys := newRatingCommandStoreTest(t)

		_, err := store.Apply(ctx, testRatingAccountID, testRatingVideoID, modelvideo.StatusNone, seed)
		require.NoError(t, err)
		require.Positive(t, mr.TTL(keys.State))
	})

	t.Run("seed 初始化且状态变化时不设置 TTL", func(t *testing.T) {
		store, mr, keys := newRatingCommandStoreTest(t)

		_, err := store.Apply(ctx, testRatingAccountID, testRatingVideoID, modelvideo.StatusLike, seed)
		require.NoError(t, err)
		require.Zero(t, mr.TTL(keys.State))
	})

	t.Run("状态变化会清除已有 TTL", func(t *testing.T) {
		store, mr, keys := newRatingCommandStoreTest(t)

		_, err := store.Apply(ctx, testRatingAccountID, testRatingVideoID, modelvideo.StatusNone, seed)
		require.NoError(t, err)
		require.Positive(t, mr.TTL(keys.State))

		_, err = store.Apply(ctx, testRatingAccountID, testRatingVideoID, modelvideo.StatusLike, nil)
		require.NoError(t, err)
		require.Zero(t, mr.TTL(keys.State))
	})

	t.Run("状态不变但仍有 pending 时不设置 TTL", func(t *testing.T) {
		store, mr, keys := newRatingCommandStoreTest(t)

		_, err := store.Apply(ctx, testRatingAccountID, testRatingVideoID, modelvideo.StatusLike, seed)
		require.NoError(t, err)

		_, err = store.Apply(ctx, testRatingAccountID, testRatingVideoID, modelvideo.StatusLike, nil)
		require.NoError(t, err)
		require.Zero(t, mr.TTL(keys.State))
	})

	t.Run("状态不变且已追平后设置 TTL", func(t *testing.T) {
		store, mr, keys := newRatingCommandStoreTest(t)

		_, err := store.Apply(ctx, testRatingAccountID, testRatingVideoID, modelvideo.StatusLike, seed)
		require.NoError(t, err)

		mr.HSet(keys.State, "persisted_version", "6")
		_, err = mr.ZRem(keys.PersistPending, keys.PendingMember)
		require.NoError(t, err)

		_, err = store.Apply(ctx, testRatingAccountID, testRatingVideoID, modelvideo.StatusLike, nil)
		require.NoError(t, err)
		require.Positive(t, mr.TTL(keys.State))
	})
}

func TestRatingCommandStoreSeedStateIfAbsentCreatesState(t *testing.T) {
	store, mr, keys := newRatingCommandStoreTest(t)
	seed := modelvideo.RatingSeed{Status: modelvideo.StatusLike, Version: 5}

	state, err := store.SeedStateIfAbsent(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		seed,
	)

	require.NoError(t, err)
	require.Equal(t, testRatingAccountID, state.AccountID)
	require.Equal(t, testRatingVideoID, state.VideoID)
	require.Equal(t, modelvideo.StatusLike, state.Status)
	require.Equal(t, int64(5), state.Version)

	requireRatingState(t, mr, keys, map[string]string{
		"status":            "1",
		"version":           "5",
		"enqueued_version":  "5",
		"persisted_version": "5",
		"updated_at":        strconv.FormatInt(testRatingNowMillis, 10),
	})

	ttl := mr.TTL(keys.State)
	require.Positive(t, ttl)
	require.LessOrEqual(t, ttl, time.Hour)

	require.False(t, mr.Exists(keys.CommandStream), "回填不应产生 Stream 命令")
	require.False(t, mr.Exists(keys.PersistPending), "回填不应写 pending")
}

func TestRatingCommandStoreSeedStateIfAbsentKeepsExisting(t *testing.T) {
	store, mr, keys := newRatingCommandStoreTest(t)

	mr.HSet(keys.State,
		"status", "1",
		"version", "9",
		"persisted_version", "9",
	)
	mr.SetTTL(keys.State, time.Minute)

	state, err := store.SeedStateIfAbsent(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: 5},
	)

	require.NoError(t, err)
	require.Equal(t, modelvideo.StatusLike, state.Status)
	require.Equal(t, int64(9), state.Version, "已存在的状态不应被 DB seed 覆盖")
	require.Equal(t, "1", mr.HGet(keys.State, "status"))
	require.Equal(t, "9", mr.HGet(keys.State, "version"))
	require.Equal(t, time.Minute, mr.TTL(keys.State), "已存在时不应修改 TTL")
}

func TestRatingCommandStoreSeedStateIfAbsentRejectsInvalidArgs(t *testing.T) {
	store, mr, keys := newRatingCommandStoreTest(t)

	tests := []struct {
		name      string
		accountID uint
		videoID   uint
		seed      modelvideo.RatingSeed
	}{
		{name: "zero account", accountID: 0, videoID: 1},
		{name: "zero video", accountID: 1, videoID: 0},
		{name: "negative version", accountID: 1, videoID: 1, seed: modelvideo.RatingSeed{Version: -1}},
		{name: "invalid status", accountID: 1, videoID: 1, seed: modelvideo.RatingSeed{Status: 2}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := store.SeedStateIfAbsent(t.Context(), tt.accountID, tt.videoID, tt.seed)
			require.Error(t, err)
			require.False(t, mr.Exists(keys.State))
		})
	}
}

func TestRatingCommandStoreSeedStateIfAbsentMalformedState(t *testing.T) {
	store, mr, keys := newRatingCommandStoreTest(t)

	// 缺少 version 字段，视为损坏。
	mr.HSet(keys.State, "status", "1")

	_, err := store.SeedStateIfAbsent(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: 0},
	)

	require.Error(t, err)
}

func TestRatingCommandStoreSeedStateIfAbsentDoesNotOverrideApply(t *testing.T) {
	store, mr, keys := newRatingCommandStoreTest(t)

	seed := &modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: 0}
	accepted, err := store.Apply(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.StatusLike,
		seed,
	)
	require.NoError(t, err)
	require.True(t, accepted.Changed)

	state, err := store.SeedStateIfAbsent(
		t.Context(),
		testRatingAccountID,
		testRatingVideoID,
		modelvideo.RatingSeed{Status: modelvideo.StatusNone, Version: 0},
	)

	require.NoError(t, err)
	require.Equal(t, modelvideo.StatusLike, state.Status)
	require.Equal(t, accepted.Version, state.Version)
	require.Equal(t, "1", mr.HGet(keys.State, "version"))

	entries, err := mr.Stream(keys.CommandStream)
	require.NoError(t, err)
	require.Len(t, entries, 1, "回填不应追加命令")

	_, err = mr.ZScore(keys.PersistPending, keys.PendingMember)
	require.NoError(t, err, "回填不应清理 pending")

	require.Zero(t, mr.TTL(keys.State), "存在 pending 时不应设置 TTL")
}

func TestRatingCommandStoreSeedStateIfAbsentConcurrent(t *testing.T) {
	store, mr, keys := newRatingCommandStoreTest(t)

	const workers = 20
	errs := make(chan error, workers)

	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()

			status := modelvideo.StatusLike
			if i%2 == 0 {
				status = modelvideo.StatusNone
			}

			_, err := store.SeedStateIfAbsent(
				context.Background(),
				testRatingAccountID,
				testRatingVideoID,
				modelvideo.RatingSeed{Status: status, Version: 5},
			)
			errs <- err
		}(i)
	}

	wg.Wait()
	close(errs)

	for err := range errs {
		require.NoError(t, err)
	}

	require.Equal(t, "5", mr.HGet(keys.State, "version"))
	require.Equal(t, "5", mr.HGet(keys.State, "enqueued_version"))
	require.Equal(t, "5", mr.HGet(keys.State, "persisted_version"))
	require.Contains(t, []string{"0", "1"}, mr.HGet(keys.State, "status"))
	require.False(t, mr.Exists(keys.CommandStream))
	require.False(t, mr.Exists(keys.PersistPending))
}

func TestParseSeedRatingResultErrors(t *testing.T) {
	tests := []struct {
		name   string
		result any
	}{
		{name: "not a slice", result: "bad"},
		{name: "wrong length", result: []any{int64(1), int64(0)}},
		{name: "wrong code type", result: []any{"1", int64(0), int64(0)}},
		{name: "malformed marker", result: []any{int64(-1), int64(0), int64(0)}},
		{name: "wrong status type", result: []any{int64(0), "1", int64(0)}},
		{name: "wrong version type", result: []any{int64(0), int64(1), "0"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			state, err := parseSeedRatingResult(testRatingAccountID, testRatingVideoID, tt.result)
			require.Error(t, err)
			require.Equal(t, modelvideo.RatingState{}, state)
		})
	}
}

func TestParseSeedRatingResult(t *testing.T) {
	state, err := parseSeedRatingResult(
		testRatingAccountID,
		testRatingVideoID,
		[]any{int64(0), int64(1), int64(5)},
	)

	require.NoError(t, err)
	require.Equal(t, modelvideo.RatingState{
		AccountID: testRatingAccountID,
		VideoID:   testRatingVideoID,
		Status:    modelvideo.StatusLike,
		Version:   5,
	}, state)
}
