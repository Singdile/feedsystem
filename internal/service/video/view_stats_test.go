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
		42: {LikedCount: 9, DislikedCount: 4},
	}}

	builder := NewVideoViewBuilder(signer, tags, stats)
	view, err := builder.BuildOne(t.Context(), viewTestVideo(42))

	require.NoError(t, err)
	require.Equal(t, []uint{42}, stats.ids)
	require.Equal(t, uint(9), view.LikedCount)
	require.Equal(t, uint(4), view.DislikedCount)
}

func TestVideoViewBuilderBuildSomeUsesPartialStats(t *testing.T) {
	signer := &viewTestSigner{}
	tags := &viewTestTags{}
	stats := &viewTestStats{stats: map[uint]videomodel.VideoStats{
		42: {LikedCount: 9, DislikedCount: 4},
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

	require.Equal(t, uint(5), result.Items[1].LikedCount, "未命中 stats 时保留实体计数")
	require.Equal(t, uint(2), result.Items[1].DislikedCount)
}

func TestVideoViewBuilderStatsErrorKeepsEntityCounts(t *testing.T) {
	signer := &viewTestSigner{}
	tags := &viewTestTags{}
	stats := &viewTestStats{err: errors.New("stats unavailable")}

	builder := NewVideoViewBuilder(signer, tags, stats)
	result := builder.BuildSome(t.Context(), []videomodel.Video{viewTestVideo(42)})

	require.Empty(t, result.Failures)
	require.Len(t, result.Items, 1)
	require.Equal(t, uint(5), result.Items[0].LikedCount)
	require.Equal(t, uint(2), result.Items[0].DislikedCount)
}

func TestVideoViewBuilderNilStatsKeepsEntityCounts(t *testing.T) {
	signer := &viewTestSigner{}
	tags := &viewTestTags{}

	builder := NewVideoViewBuilder(signer, tags, nil)
	view, err := builder.BuildOne(t.Context(), viewTestVideo(42))

	require.NoError(t, err)
	require.Equal(t, uint(5), view.LikedCount)
	require.Equal(t, uint(2), view.DislikedCount)
}
