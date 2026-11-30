package outbox

import (
	"testing"
	"time"

	outboxmodel "feedsystem/internal/model/outbox"

	"github.com/stretchr/testify/require"
)

func TestOutboxDeleteDoneBefore(t *testing.T) {
	db := newOutboxTestDB(t)
	store := NewOutboxRepo(db)

	oldTime := time.Now().Add(-8 * 24 * time.Hour)
	recentTime := time.Now().Add(-time.Hour)

	rows := []*outboxmodel.Msg{
		{
			EventType:  outboxmodel.EventTypePublish,
			VideoID:    10,
			AuthorID:   1,
			Status:     outboxmodel.StatusDone,
			CreateTime: oldTime,
		},
		{
			EventType:  outboxmodel.EventTypePublish,
			VideoID:    11,
			AuthorID:   1,
			Status:     outboxmodel.StatusDone,
			CreateTime: recentTime,
		},
		{
			EventType:  outboxmodel.EventTypePublish,
			VideoID:    12,
			AuthorID:   1,
			Status:     outboxmodel.StatusPending,
			CreateTime: oldTime,
		},
		{
			EventType:  outboxmodel.EventTypePublish,
			VideoID:    13,
			AuthorID:   1,
			Status:     outboxmodel.StatusFailed,
			CreateTime: oldTime,
		},
	}

	for _, row := range rows {
		require.NoError(t, db.Create(row).Error)
		require.NoError(t, db.Model(row).Update("create_time", row.CreateTime).Error)
	}

	n, err := store.DeleteDoneBefore(t.Context(), time.Now().Add(-7*24*time.Hour))
	require.NoError(t, err)
	require.Equal(t, int64(1), n)

	var count int64
	require.NoError(t, db.Model(&outboxmodel.Msg{}).Count(&count).Error)
	require.Equal(t, int64(3), count)

	var deleted int64
	require.NoError(t, db.Model(&outboxmodel.Msg{}).
		Where("video_id = ?", 10).
		Count(&deleted).Error)
	require.Zero(t, deleted, "过期 done 应被删除")

	var kept int64
	require.NoError(t, db.Model(&outboxmodel.Msg{}).
		Where("video_id = ?", 11).
		Count(&kept).Error)
	require.Equal(t, int64(1), kept, "新 done 应保留")
}

func TestOutboxDeleteDoneBeforeRejectsUnknownColumn(t *testing.T) {
	db := newOutboxTestDB(t)
	store := NewRepo[outboxmodel.Msg](db, "wrong_column")

	n, err := store.DeleteDoneBefore(t.Context(), time.Now())

	require.Error(t, err)
	require.Zero(t, n)
}
