package video

import (
	"testing"
	"time"

	modelvideo "feedsystem/internal/model/video"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"
)

// seedReaderState 直接写入 state hash，用于构造合法或损坏的 state。
func seedReaderState(
	t *testing.T,
	store *ratingCommandStore,
	mr *miniredis.Miniredis,
	accountID, videoID uint,
	values map[string]string,
) {
	t.Helper()

	keys, err := store.keySpace.KeysFor(accountID, videoID)
	require.NoError(t, err)

	args := make([]string, 0, len(values)*2)
	for field, value := range values {
		args = append(args, field, value)
	}
	mr.HSet(keys.State, args...)
}

func TestRatingCommandStoreGetStateMissing(t *testing.T) {
	store, _, _ := newRatingCommandStoreTest(t)

	state, err := store.GetState(t.Context(), testRatingAccountID, testRatingVideoID)

	require.ErrorIs(t, err, ErrRatingStateMissing)
	require.Equal(t, modelvideo.RatingState{}, state)
}

func TestRatingCommandStoreGetStateAfterApply(t *testing.T) {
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

	entries, err := mr.Stream(keys.CommandStream)
	require.NoError(t, err)
	require.Len(t, entries, 1)

	state, err := store.GetState(t.Context(), testRatingAccountID, testRatingVideoID)
	require.NoError(t, err)
	require.Equal(t, modelvideo.RatingState{
		AccountID:        testRatingAccountID,
		VideoID:          testRatingVideoID,
		Status:           modelvideo.StatusLike,
		Version:          6,
		EnqueuedVersion:  6,
		PersistedVersion: 5,
		UpdatedAt:        time.UnixMilli(testRatingNowMillis),
		EnqueuedAt:       time.UnixMilli(testRatingNowMillis),
		LastStreamID:     entries[0].ID,
	}, state)
}

func TestRatingCommandStoreGetStateAllowsOptionalFieldsMissing(t *testing.T) {
	store, mr, _ := newRatingCommandStoreTest(t)
	seedReaderState(t, store, mr, testRatingAccountID, testRatingVideoID, map[string]string{
		"status":  "0",
		"version": "9",
	})

	state, err := store.GetState(t.Context(), testRatingAccountID, testRatingVideoID)
	require.NoError(t, err)
	require.Equal(t, int8(0), state.Status)
	require.Equal(t, int64(9), state.Version)
	require.Zero(t, state.EnqueuedVersion)
	require.Zero(t, state.PersistedVersion)
	require.True(t, state.UpdatedAt.IsZero())
	require.True(t, state.EnqueuedAt.IsZero())
	require.Empty(t, state.LastStreamID)
}

func TestRatingCommandStoreGetStateRejectsInvalidState(t *testing.T) {
	tests := []struct {
		name   string
		values map[string]string
	}{
		{
			name:   "missing status",
			values: map[string]string{"version": "1"},
		},
		{
			name:   "invalid status text",
			values: map[string]string{"status": "like", "version": "1"},
		},
		{
			name:   "status out of range",
			values: map[string]string{"status": "5", "version": "1"},
		},
		{
			name:   "missing version",
			values: map[string]string{"status": "1"},
		},
		{
			name:   "invalid version",
			values: map[string]string{"status": "1", "version": "x"},
		},
		{
			name:   "invalid enqueued_version",
			values: map[string]string{"status": "1", "version": "1", "enqueued_version": "x"},
		},
		{
			name:   "invalid persisted_version",
			values: map[string]string{"status": "1", "version": "1", "persisted_version": "x"},
		},
		{
			name:   "invalid updated_at",
			values: map[string]string{"status": "1", "version": "1", "updated_at": "x"},
		},
		{
			name:   "invalid enqueued_at",
			values: map[string]string{"status": "1", "version": "1", "enqueued_at": "x"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			store, mr, _ := newRatingCommandStoreTest(t)
			seedReaderState(t, store, mr, testRatingAccountID, testRatingVideoID, tt.values)

			state, err := store.GetState(t.Context(), testRatingAccountID, testRatingVideoID)

			require.Error(t, err)
			require.Equal(t, modelvideo.RatingState{}, state)
		})
	}
}

func TestRatingCommandStoreGetStates(t *testing.T) {
	const (
		videoLike    = uint(10)
		videoDislike = uint(20)
		videoMissing = uint(30)
	)

	store, mr, _ := newRatingCommandStoreTest(t)
	seedReaderState(t, store, mr, testRatingAccountID, videoLike, map[string]string{
		"status": "1",
	})
	seedReaderState(t, store, mr, testRatingAccountID, videoDislike, map[string]string{
		"status": "-1",
	})

	statuses, err := store.GetStates(
		t.Context(),
		testRatingAccountID,
		[]uint{videoLike, videoMissing, videoDislike},
	)

	require.NoError(t, err)
	require.Equal(t, map[uint]int8{
		videoLike:    modelvideo.StatusLike,
		videoDislike: modelvideo.StatusDislike,
	}, statuses)
}

func TestRatingCommandStoreGetStatesEmpty(t *testing.T) {
	store, _, _ := newRatingCommandStoreTest(t)

	statuses, err := store.GetStates(t.Context(), testRatingAccountID, nil)

	require.NoError(t, err)
	require.Empty(t, statuses)
}

func TestRatingCommandStoreGetStatesDeduplicates(t *testing.T) {
	store, mr, _ := newRatingCommandStoreTest(t)
	seedReaderState(t, store, mr, testRatingAccountID, testRatingVideoID, map[string]string{
		"status": "1",
	})

	statuses, err := store.GetStates(
		t.Context(),
		testRatingAccountID,
		[]uint{testRatingVideoID, testRatingVideoID},
	)

	require.NoError(t, err)
	require.Equal(t, map[uint]int8{
		testRatingVideoID: modelvideo.StatusLike,
	}, statuses)
}

func TestRatingCommandStoreGetStatesRejectsInvalidStatus(t *testing.T) {
	store, mr, _ := newRatingCommandStoreTest(t)
	seedReaderState(t, store, mr, testRatingAccountID, testRatingVideoID, map[string]string{
		"status": "5",
	})

	statuses, err := store.GetStates(
		t.Context(),
		testRatingAccountID,
		[]uint{testRatingVideoID},
	)

	require.Error(t, err)
	require.Nil(t, statuses)
}

func TestRatingCommandStoreGetStatesRejectsZeroIDs(t *testing.T) {
	store, _, _ := newRatingCommandStoreTest(t)

	t.Run("zero account", func(t *testing.T) {
		statuses, err := store.GetStates(t.Context(), 0, []uint{testRatingVideoID})
		require.Error(t, err)
		require.Nil(t, statuses)
	})

	t.Run("zero video", func(t *testing.T) {
		statuses, err := store.GetStates(
			t.Context(),
			testRatingAccountID,
			[]uint{testRatingVideoID, 0},
		)
		require.Error(t, err)
		require.Nil(t, statuses)
	})
}
