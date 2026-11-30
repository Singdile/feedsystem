package video

import (
	"testing"
	"time"

	outboxmodel "feedsystem/internal/model/outbox"
	modelvideo "feedsystem/internal/model/video"

	"github.com/stretchr/testify/require"
)

func TestRatingCommandPersistenceWritesOutbox(t *testing.T) {
	db, store := newRatingCommandPersistenceTest(t)
	seedVideo(t, db, modelvideo.Video{ID: 301, AuthorID: 1})

	occurredAt := time.UnixMilli(1_795_400_000_123)
	result, err := store.Persist(t.Context(), modelvideo.RatingCommand{
		AccountID:  401,
		VideoID:    301,
		Status:     modelvideo.StatusLike,
		Version:    1,
		OccurredAt: occurredAt,
	})
	require.NoError(t, err)
	require.True(t, result.Applied)

	var row outboxmodel.RatingOutbox
	require.NoError(t, db.First(&row).Error)
	require.Equal(t, "rating-changed:401:301:1", row.EventID)
	require.Equal(t, uint(401), row.AccountID)
	require.Equal(t, uint(301), row.VideoID)
	require.Equal(t, int64(1), row.Version)
	require.Equal(t, modelvideo.StatusNone, row.OldStatus)
	require.Equal(t, modelvideo.StatusLike, row.NewStatus)
	require.Equal(t, outboxmodel.StatusPending, row.Status)
	require.Zero(t, row.Attempts)
	require.Nil(t, row.ClaimedAt)
	require.Nil(t, row.NextRetryAt)
	require.Empty(t, row.LastError)
	require.Equal(t, occurredAt.UnixMilli(), row.OccurredAt.UnixMilli())
}

func TestRatingCommandPersistenceSkipsOutboxForDuplicateVersion(t *testing.T) {
	db, store := newRatingCommandPersistenceTest(t)
	seedVideo(t, db, modelvideo.Video{ID: 302, AuthorID: 1})

	command := modelvideo.RatingCommand{
		AccountID: 402,
		VideoID:   302,
		Status:    modelvideo.StatusLike,
		Version:   1,
	}

	first, err := store.Persist(t.Context(), command)
	require.NoError(t, err)
	require.True(t, first.Applied)

	duplicate, err := store.Persist(t.Context(), command)
	require.NoError(t, err)
	require.False(t, duplicate.Applied)

	var count int64
	require.NoError(t, db.Model(&outboxmodel.RatingOutbox{}).Count(&count).Error)
	require.Equal(t, int64(1), count, "重复版本不应产生第二条事件")
}

func TestRatingCommandPersistenceSkipsOutboxForSameStatus(t *testing.T) {
	db, store := newRatingCommandPersistenceTest(t)
	seedVideo(t, db, modelvideo.Video{ID: 303, AuthorID: 1})
	require.NoError(t, db.Create(&modelvideo.VideoRating{
		VideoID:   303,
		AccountID: 403,
		Status:    modelvideo.StatusLike,
		Version:   3,
	}).Error)

	result, err := store.Persist(t.Context(), modelvideo.RatingCommand{
		AccountID: 403,
		VideoID:   303,
		Status:    modelvideo.StatusLike,
		Version:   8,
	})
	require.NoError(t, err)
	require.True(t, result.Applied)
	require.False(t, result.Ischanged())

	var count int64
	require.NoError(t, db.Model(&outboxmodel.RatingOutbox{}).Count(&count).Error)
	require.Zero(t, count, "状态没有变化时不应产生事件")
}

func TestRatingCommandPersistenceWritesOrderedOutboxRows(t *testing.T) {
	db, store := newRatingCommandPersistenceTest(t)
	seedVideo(t, db, modelvideo.Video{ID: 304, AuthorID: 1})

	steps := []struct {
		status  int8
		version int64
	}{
		{status: modelvideo.StatusLike, version: 1},
		{status: modelvideo.StatusDislike, version: 2},
		{status: modelvideo.StatusNone, version: 3},
	}

	for _, step := range steps {
		_, err := store.Persist(t.Context(), modelvideo.RatingCommand{
			AccountID: 404,
			VideoID:   304,
			Status:    step.status,
			Version:   step.version,
		})
		require.NoError(t, err)
	}

	var rows []outboxmodel.RatingOutbox
	require.NoError(t, db.Order("id ASC").Find(&rows).Error)
	require.Len(t, rows, 3)

	require.Equal(t, "rating-changed:404:304:1", rows[0].EventID)
	require.Equal(t, modelvideo.StatusNone, rows[0].OldStatus)
	require.Equal(t, modelvideo.StatusLike, rows[0].NewStatus)

	require.Equal(t, "rating-changed:404:304:2", rows[1].EventID)
	require.Equal(t, modelvideo.StatusLike, rows[1].OldStatus)
	require.Equal(t, modelvideo.StatusDislike, rows[1].NewStatus)

	require.Equal(t, "rating-changed:404:304:3", rows[2].EventID)
	require.Equal(t, modelvideo.StatusDislike, rows[2].OldStatus)
	require.Equal(t, modelvideo.StatusNone, rows[2].NewStatus)
}
