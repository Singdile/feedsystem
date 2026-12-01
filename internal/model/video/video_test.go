package video

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

// TestVideoEntityCacheRoundTripDropsCounts 验证实体缓存只承载静态信息，
// 计数在转入/转出缓存时都被丢弃。
func TestVideoEntityCacheRoundTripDropsCounts(t *testing.T) {
	v := Video{
		ID:            42,
		AuthorID:      7,
		Username:      "author",
		Title:         "video-42",
		Description:   "a video",
		VideoKey:      "videos/42.mp4",
		CoverKey:      "covers/42.jpg",
		CreatedAt:     time.Date(2026, time.November, 5, 8, 0, 0, 0, time.UTC),
		LikedCount:    5,
		DislikedCount: 2,
		CommentCount:  8,
		TagIDs:        []uint{1, 2},
	}

	entity := v.ToVideoEntityCache()
	got := entity.ToVideo()

	body, err := json.Marshal(entity)
	require.NoError(t, err)
	require.NotContains(t, string(body), "liked_count", "实体缓存不应再序列化计数")
	require.NotContains(t, string(body), "disliked_count", "实体缓存不应再序列化计数")
	require.NotContains(t, string(body), "comment_count", "实体缓存不应再序列化计数")

	require.Zero(t, got.LikedCount, "计数不应进入读模型")
	require.Zero(t, got.DislikedCount)
	require.Zero(t, got.CommentCount)

	require.Equal(t, v.ID, got.ID)
	require.Equal(t, v.Title, got.Title)
	require.Equal(t, v.VideoKey, got.VideoKey)
	require.Equal(t, v.CoverKey, got.CoverKey)
	require.Equal(t, v.TagIDs, got.TagIDs)
}

// TestVideoEntityCacheIgnoresLegacyCountFields 验证旧版本写入的缓存 JSON
// 仍然可以反序列化，计数不会回流到读模型。
func TestVideoEntityCacheIgnoresLegacyCountFields(t *testing.T) {
	legacy := `{
		"id": 42,
		"author_id": 7,
		"username": "author",
		"title": "video-42",
		"video_key": "videos/42.mp4",
		"cover_key": "covers/42.jpg",
		"liked_count": 5,
		"disliked_count": 2,
		"comment_count": 8,
		"tag_ids": [1, 2]
	}`

	var entity VideoEntityCache
	require.NoError(t, json.Unmarshal([]byte(legacy), &entity))

	got := entity.ToVideo()
	require.Zero(t, got.LikedCount)
	require.Zero(t, got.DislikedCount)
	require.Zero(t, got.CommentCount)
	require.Equal(t, uint(42), got.ID)
	require.Equal(t, "video-42", got.Title)
	require.Equal(t, []uint{1, 2}, got.TagIDs)
}
