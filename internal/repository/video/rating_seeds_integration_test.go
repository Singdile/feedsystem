package video

import (
	"testing"

	"feedsystem/internal/model/video"

	"github.com/stretchr/testify/require"
)

// TestGetRatingSeeds 验证批量 seed 查询按 video_id 返回 status 与 version，
// 并为没有记录的视频补 none/0。
func TestGetRatingSeeds(t *testing.T) {
	db := newTestDB(t)
	repo := NewRatingRepo(db)

	require.NoError(t, db.Create(&video.VideoRating{
		VideoID: 1, AccountID: 7, Status: video.StatusLike, Version: 5,
	}).Error)
	require.NoError(t, db.Create(&video.VideoRating{
		VideoID: 2, AccountID: 7, Status: video.StatusDislike, Version: 3,
	}).Error)
	// 其他账号的数据不应混入。
	require.NoError(t, db.Create(&video.VideoRating{
		VideoID: 1, AccountID: 8, Status: video.StatusDislike, Version: 9,
	}).Error)

	seeds, err := repo.GetRatingSeeds(t.Context(), 7, []uint{1, 2, 3})

	require.NoError(t, err)
	require.Equal(t, map[uint]video.RatingSeed{
		1: {Status: video.StatusLike, Version: 5},
		2: {Status: video.StatusDislike, Version: 3},
		3: {Status: video.StatusNone, Version: 0},
	}, seeds)
}

func TestGetRatingSeedsEmpty(t *testing.T) {
	db := newTestDB(t)
	repo := NewRatingRepo(db)

	for _, ids := range [][]uint{nil, {}} {
		seeds, err := repo.GetRatingSeeds(t.Context(), 7, ids)
		require.NoError(t, err)
		require.NotNil(t, seeds)
		require.Empty(t, seeds)
	}
}
