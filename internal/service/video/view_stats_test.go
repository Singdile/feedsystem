package video

import (
	"context"
	"errors"
	"testing"

	videomodel "feedsystem/internal/model/video"

	"github.com/stretchr/testify/require"
)

type viewTestStats struct {
	ids   []uint
	stats map[uint]videomodel.VideoStats
	err   error
}

func (s *viewTestStats) GetStats(
	ctx context.Context,
	ids []uint,
) (map[uint]videomodel.VideoStats, error) {
	s.ids = append([]uint(nil), ids...)
	if s.err != nil {
		return nil, s.err
	}
	return s.stats, nil
}

func TestVideoViewBuilderBuildOneUsesStats(t *testing.T) {
	signer := &viewTestSigner{}
	tags := &viewTestTags{}
	stats := &viewTestStats{stats: map[uint]videomodel.VideoStats{
		42: {LikedCount: 9, DislikedCount: 4, CommentCount: 12},
	}}

	builder := NewVideoViewBuilder(signer, tags, stats)
	view, err := builder.BuildOne(t.Context(), viewTestVideo(42))

	require.NoError(t, err)
	require.Equal(t, []uint{42}, stats.ids)
	require.Equal(t, uint(9), view.LikedCount)
	require.Equal(t, uint(4), view.DislikedCount)
	require.Equal(t, uint(12), view.CommentCount)
}

func TestVideoViewBuilderBuildSomeUsesPartialStats(t *testing.T) {
	signer := &viewTestSigner{}
	tags := &viewTestTags{}
	stats := &viewTestStats{stats: map[uint]videomodel.VideoStats{
		42: {LikedCount: 9, DislikedCount: 4, CommentCount: 12},
	}}

	builder := NewVideoViewBuilder(signer, tags, stats)
	result := builder.BuildSome(t.Context(), []videomodel.Video{
		viewTestVideo(42),
		viewTestVideo(43),
	})

	require.Empty(t, result.Failures)
	require.Len(t, result.Items, 2)
	require.Equal(t, []uint{42, 43}, stats.ids)

	require.Equal(t, uint(9), result.Items[0].LikedCount)
	require.Equal(t, uint(4), result.Items[0].DislikedCount)
	require.Equal(t, uint(12), result.Items[0].CommentCount)

	require.Equal(t, uint(5), result.Items[1].LikedCount, "未命中 stats 时保留传入值")
	require.Equal(t, uint(2), result.Items[1].DislikedCount)
	require.Equal(t, uint(8), result.Items[1].CommentCount)
}

// TestVideoViewBuilderStatsErrorKeepsIncomingCounts 验证 stats 失败时不覆盖传入值。
// 生产路径上 Reader 已剥离计数，因此用户最终会看到 0。
func TestVideoViewBuilderStatsErrorKeepsIncomingCounts(t *testing.T) {
	signer := &viewTestSigner{}
	tags := &viewTestTags{}
	stats := &viewTestStats{err: errors.New("stats unavailable")}

	builder := NewVideoViewBuilder(signer, tags, stats)
	result := builder.BuildSome(t.Context(), []videomodel.Video{viewTestVideo(42)})

	require.Empty(t, result.Failures)
	require.Len(t, result.Items, 1)
	require.Equal(t, uint(5), result.Items[0].LikedCount)
	require.Equal(t, uint(2), result.Items[0].DislikedCount)
	require.Equal(t, uint(8), result.Items[0].CommentCount)
}

func TestVideoViewBuilderNilStatsKeepsIncomingCounts(t *testing.T) {
	signer := &viewTestSigner{}
	tags := &viewTestTags{}

	builder := NewVideoViewBuilder(signer, tags, nil)
	view, err := builder.BuildOne(t.Context(), viewTestVideo(42))

	require.NoError(t, err)
	require.Equal(t, uint(5), view.LikedCount)
	require.Equal(t, uint(2), view.DislikedCount)
	require.Equal(t, uint(8), view.CommentCount)
}

// TestVideoViewBuilderEmptyStatsKeepsZeroCounts 模拟生产路径：Reader 已剥离计数，
// stats 又没有命中时，视图计数保持 0 而不是凭空产生。
func TestVideoViewBuilderEmptyStatsKeepsZeroCounts(t *testing.T) {
	signer := &viewTestSigner{}
	tags := &viewTestTags{}
	stats := &viewTestStats{stats: map[uint]videomodel.VideoStats{}}

	video := viewTestVideo(42)
	video.LikedCount = 0
	video.DislikedCount = 0
	video.CommentCount = 0

	builder := NewVideoViewBuilder(signer, tags, stats)
	view, err := builder.BuildOne(t.Context(), video)

	require.NoError(t, err)
	require.Zero(t, view.LikedCount)
	require.Zero(t, view.DislikedCount)
	require.Zero(t, view.CommentCount)
}
