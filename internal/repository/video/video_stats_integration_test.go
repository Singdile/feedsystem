package video

import (
	"testing"

	"feedsystem/internal/model/video"

	"github.com/stretchr/testify/require"
)

// TestGetStatsByIDsIncludesCommentCount 验证统计回源同时返回点赞、点踩和评论计数。
func TestGetStatsByIDsIncludesCommentCount(t *testing.T) {
	db := newTestDB(t)
	repo := NewVideoRepo(nil, db)

	seedVideo(t, db, video.Video{
		ID: 1, AuthorID: 1, Username: "u", Title: "t1",
		VideoKey: "videos/1.mp4", CoverKey: "covers/1.jpg",
		LikedCount: 5, DislikedCount: 2, CommentCount: 7,
	})
	seedVideo(t, db, video.Video{
		ID: 2, AuthorID: 1, Username: "u", Title: "t2",
		VideoKey: "videos/2.mp4", CoverKey: "covers/2.jpg",
		LikedCount: 3, DislikedCount: 1, CommentCount: 0,
	})

	stats, err := repo.GetStatsByIDs(t.Context(), []uint{1, 2})

	require.NoError(t, err)
	require.Equal(t, map[uint]video.VideoStats{
		1: {LikedCount: 5, DislikedCount: 2, CommentCount: 7},
		2: {LikedCount: 3, DislikedCount: 1, CommentCount: 0},
	}, stats)
}

// TestGetStatsByIDsSkipsMissingAndDeleted 验证不存在的和软删除的视频不会出现在结果里。
func TestGetStatsByIDsSkipsMissingAndDeleted(t *testing.T) {
	db := newTestDB(t)
	repo := NewVideoRepo(nil, db)

	seedVideo(t, db, video.Video{
		ID: 1, AuthorID: 1, Username: "u", Title: "t1",
		VideoKey: "videos/1.mp4", CoverKey: "covers/1.jpg",
		LikedCount: 5, CommentCount: 7,
	})
	seedVideo(t, db, video.Video{
		ID: 2, AuthorID: 1, Username: "u", Title: "t2",
		VideoKey: "videos/2.mp4", CoverKey: "covers/2.jpg",
		LikedCount: 9, CommentCount: 3,
	})
	require.NoError(t, db.Delete(&video.Video{}, 2).Error)

	stats, err := repo.GetStatsByIDs(t.Context(), []uint{1, 2, 99})

	require.NoError(t, err)
	require.Equal(t, map[uint]video.VideoStats{
		1: {LikedCount: 5, CommentCount: 7},
	}, stats)
}

func TestGetStatsByIDsEmptyInput(t *testing.T) {
	db := newTestDB(t)
	repo := NewVideoRepo(nil, db)

	stats, err := repo.GetStatsByIDs(t.Context(), nil)

	require.NoError(t, err)
	require.Empty(t, stats)
}
