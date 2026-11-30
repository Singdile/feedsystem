package video

import (
	"context"
	"testing"

	videomodel "feedsystem/internal/model/video"
	apperrors "feedsystem/internal/pkg/errors"
	"net/http"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// ratingTestRepo 只替换 DB 依赖，读写路径的其他依赖由 fake RatingStore 提供。
type ratingTestRepo struct{ mock.Mock }

func (r *ratingTestRepo) GetRating(ctx context.Context, videoID, accountID uint) (int8, error) {
	args := r.Called(ctx, videoID, accountID)
	return args.Get(0).(int8), args.Error(1)
}

func (r *ratingTestRepo) GetRatings(ctx context.Context, videoIDs []uint, accountID uint) (map[uint]int8, error) {
	args := r.Called(ctx, videoIDs, accountID)
	statuses, _ := args.Get(0).(map[uint]int8)
	return statuses, args.Error(1)
}

func (r *ratingTestRepo) ListLikedVideos(ctx context.Context, accountID uint, cursor *videomodel.Cursor, limit int) ([]videomodel.Video, error) {
	args := r.Called(ctx, accountID, cursor, limit)
	videos, _ := args.Get(0).([]videomodel.Video)
	return videos, args.Error(1)
}

var _ RateRepo = (*ratingTestRepo)(nil)

func TestRatingServiceQueryInvalidParameters(t *testing.T) {
	for _, tc := range []struct {
		name      string
		batch     bool
		accountID uint
		videoID   uint
		videoIDs  []uint
	}{
		{name: "single_missing_account", videoID: 30},
		{name: "single_missing_video", accountID: 7},
		{name: "batch_missing_account", batch: true, videoIDs: []uint{30}},
		{name: "batch_nil_ids", batch: true, accountID: 7},
		{name: "batch_empty_ids", batch: true, accountID: 7, videoIDs: []uint{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo := &ratingTestRepo{}
			repo.Test(t)
			t.Cleanup(func() { repo.AssertExpectations(t) })

			svc := NewRatingService(repo, nil, nil)

			var err error
			if tc.batch {
				var statuses map[uint]int8
				statuses, err = svc.GetUserRatings(t.Context(), tc.accountID, tc.videoIDs)
				require.Nil(t, statuses)
			} else {
				var status int8
				status, err = svc.GetUserRating(t.Context(), tc.accountID, tc.videoID)
				require.Zero(t, status)
			}

			require.Error(t, err)
			var appErr *apperrors.AppError
			require.ErrorAs(t, err, &appErr)
			require.Equal(t, http.StatusBadRequest, appErr.Status)
			require.Empty(t, repo.Calls, "非法输入不应访问数据库")
		})
	}
}
