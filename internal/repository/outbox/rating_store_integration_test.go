package outbox

import (
	"errors"
	"fmt"
	"testing"
	"time"

	outboxmodel "feedsystem/internal/model/outbox"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func seedRatingOutboxPending(t *testing.T, db *gorm.DB, n int) []uint {
	t.Helper()

	ids := make([]uint, 0, n)
	for i := 0; i < n; i++ {
		row := outboxmodel.RatingOutbox{
			EventID:    fmt.Sprintf("rating-changed:%d:%d:1", 700+i, 900+i),
			AccountID:  uint(700 + i),
			VideoID:    uint(900 + i),
			Version:    1,
			OldStatus:  0,
			NewStatus:  1,
			Status:     outboxmodel.StatusPending,
			OccurredAt: time.Now(),
		}
		require.NoError(t, db.Create(&row).Error)
		ids = append(ids, row.ID)
	}
	return ids
}

func getRatingOutboxRow(t *testing.T, db *gorm.DB, id uint) outboxmodel.RatingOutbox {
	t.Helper()

	var row outboxmodel.RatingOutbox
	require.NoError(t, db.First(&row, id).Error)
	return row
}

func TestRatingOutboxClaim(t *testing.T) {
	db := newOutboxTestDB(t)
	store := NewRatingOutboxRepo(db)
	ids := seedRatingOutboxPending(t, db, 2)

	rows, err := store.Claim(t.Context(), 10, 10)
	require.NoError(t, err)
	require.Len(t, rows, 2)
	require.ElementsMatch(t, ids, []uint{rows[0].ID, rows[1].ID})

	for _, row := range rows {
		require.Equal(t, outboxmodel.StatusPublishing, row.Status)
		require.Equal(t, 1, row.Attempts)
	}

	for _, id := range ids {
		row := getRatingOutboxRow(t, db, id)
		require.Equal(t, outboxmodel.StatusPublishing, row.Status)
		require.Equal(t, 1, row.Attempts)
		require.NotNil(t, row.ClaimedAt)
	}

	second, err := store.Claim(t.Context(), 10, 10)
	require.NoError(t, err)
	require.Empty(t, second, "已认领的记录不应被再次认领")
}

func TestRatingOutboxClaimRespectsMaxAttempts(t *testing.T) {
	db := newOutboxTestDB(t)
	store := NewRatingOutboxRepo(db)

	row := outboxmodel.RatingOutbox{
		EventID:    "rating-changed:1:2:1",
		AccountID:  1,
		VideoID:    2,
		Version:    1,
		Status:     outboxmodel.StatusPending,
		Attempts:   3,
		OccurredAt: time.Now(),
	}
	require.NoError(t, db.Create(&row).Error)

	rows, err := store.Claim(t.Context(), 10, 3)
	require.NoError(t, err)
	require.Empty(t, rows)
}

func TestRatingOutboxMarkDone(t *testing.T) {
	db := newOutboxTestDB(t)
	store := NewRatingOutboxRepo(db)
	ids := seedRatingOutboxPending(t, db, 1)

	rows, err := store.Claim(t.Context(), 10, 10)
	require.NoError(t, err)
	require.Len(t, rows, 1)

	require.NoError(t, store.MarkDone(t.Context(), ids[0]))

	row := getRatingOutboxRow(t, db, ids[0])
	require.Equal(t, outboxmodel.StatusDone, row.Status)
	require.Nil(t, row.ClaimedAt)
	require.Nil(t, row.NextRetryAt)
	require.Equal(t, 1, row.Attempts)
}

func TestRatingOutboxMarkFailedRetries(t *testing.T) {
	db := newOutboxTestDB(t)
	store := NewRatingOutboxRepo(db)
	ids := seedRatingOutboxPending(t, db, 1)

	_, err := store.Claim(t.Context(), 10, 10)
	require.NoError(t, err)

	require.NoError(t, store.MarkFailed(
		t.Context(),
		ids[0],
		time.Minute,
		errors.New("mq down"),
	))

	row := getRatingOutboxRow(t, db, ids[0])
	require.Equal(t, outboxmodel.StatusPending, row.Status)
	require.Nil(t, row.ClaimedAt)
	require.NotNil(t, row.NextRetryAt)
	require.Contains(t, row.LastError, "mq down")
}

func TestRatingOutboxMarkFailedExhausted(t *testing.T) {
	db := newOutboxTestDB(t)
	store := NewRatingOutboxRepo(db)
	ids := seedRatingOutboxPending(t, db, 1)

	_, err := store.Claim(t.Context(), 10, 10)
	require.NoError(t, err)

	require.NoError(t, store.MarkFailed(
		t.Context(),
		ids[0],
		0,
		errors.New("mq down"),
	))

	row := getRatingOutboxRow(t, db, ids[0])
	require.Equal(t, outboxmodel.StatusFailed, row.Status)
	require.Nil(t, row.ClaimedAt)
	require.Nil(t, row.NextRetryAt)
}

func TestRatingOutboxReclaim(t *testing.T) {
	db := newOutboxTestDB(t)
	store := NewRatingOutboxRepo(db)

	stale := time.Now().Add(-2 * time.Minute)
	retry := outboxmodel.RatingOutbox{
		EventID:    "rating-changed:10:20:1",
		AccountID:  10,
		VideoID:    20,
		Version:    1,
		Status:     outboxmodel.StatusPublishing,
		Attempts:   1,
		ClaimedAt:  &stale,
		OccurredAt: time.Now(),
	}
	exhausted := outboxmodel.RatingOutbox{
		EventID:    "rating-changed:11:21:1",
		AccountID:  11,
		VideoID:    21,
		Version:    1,
		Status:     outboxmodel.StatusPublishing,
		Attempts:   10,
		ClaimedAt:  &stale,
		OccurredAt: time.Now(),
	}
	require.NoError(t, db.Create(&retry).Error)
	require.NoError(t, db.Create(&exhausted).Error)

	n, err := store.Reclaim(t.Context(), time.Minute, 10)
	require.NoError(t, err)
	require.Equal(t, int64(2), n)

	retryRow := getRatingOutboxRow(t, db, retry.ID)
	require.Equal(t, outboxmodel.StatusPending, retryRow.Status)
	require.Nil(t, retryRow.ClaimedAt)
	require.Equal(t, 1, retryRow.Attempts, "回收不应重置 attempts")

	exhaustedRow := getRatingOutboxRow(t, db, exhausted.ID)
	require.Equal(t, outboxmodel.StatusFailed, exhaustedRow.Status)
	require.Nil(t, exhaustedRow.ClaimedAt)
}

func TestRatingOutboxDeleteDoneBefore(t *testing.T) {
	db := newOutboxTestDB(t)
	store := NewRatingOutboxRepo(db)

	oldTime := time.Now().Add(-8 * 24 * time.Hour)
	recentTime := time.Now().Add(-time.Hour)

	oldDone := outboxmodel.RatingOutbox{
		EventID:    "rating-changed:20:30:1",
		AccountID:  20,
		VideoID:    30,
		Version:    1,
		Status:     outboxmodel.StatusDone,
		OccurredAt: oldTime,
		CreatedAt:  oldTime,
	}
	recentDone := outboxmodel.RatingOutbox{
		EventID:    "rating-changed:21:31:1",
		AccountID:  21,
		VideoID:    31,
		Version:    1,
		Status:     outboxmodel.StatusDone,
		OccurredAt: recentTime,
		CreatedAt:  recentTime,
	}
	oldPending := outboxmodel.RatingOutbox{
		EventID:    "rating-changed:22:32:1",
		AccountID:  22,
		VideoID:    32,
		Version:    1,
		Status:     outboxmodel.StatusPending,
		OccurredAt: oldTime,
		CreatedAt:  oldTime,
	}
	oldFailed := outboxmodel.RatingOutbox{
		EventID:    "rating-changed:23:33:1",
		AccountID:  23,
		VideoID:    33,
		Version:    1,
		Status:     outboxmodel.StatusFailed,
		OccurredAt: oldTime,
		CreatedAt:  oldTime,
	}

	for _, row := range []*outboxmodel.RatingOutbox{&oldDone, &recentDone, &oldPending, &oldFailed} {
		require.NoError(t, db.Create(row).Error)
		require.NoError(t, db.Model(row).Update("created_at", row.CreatedAt).Error)
	}

	n, err := store.DeleteDoneBefore(t.Context(), time.Now().Add(-7*24*time.Hour))
	require.NoError(t, err)
	require.Equal(t, int64(1), n)

	var count int64
	require.NoError(t, db.Model(&outboxmodel.RatingOutbox{}).Count(&count).Error)
	require.Equal(t, int64(3), count)

	var deleted int64
	require.NoError(t, db.Model(&outboxmodel.RatingOutbox{}).
		Where("event_id = ?", oldDone.EventID).
		Count(&deleted).Error)
	require.Zero(t, deleted)
}
