package video

import (
	"context"
	"errors"
	"feedsystem/internal/model/video"
	apperrors "feedsystem/internal/pkg/errors"
	"log"
	"net/http"
)

// RateRepo 负责video_ratings的操作(DB)
type RateRepo interface {
	GetRating(ctx context.Context, videoID, accountID uint) (int8, error)
	GetRatings(ctx context.Context, videoID []uint, accountID uint) (map[uint]int8, error)
	ListLikedVideos(ctx context.Context, accountID uint, cursorStr *video.Cursor, limit int) ([]video.Video, error)
}

type PopularityMQ interface {
	UpdatePopularity(ctx context.Context, videoID uint, change float64) error
}

// 读写用户对于视频的评价(redis)
type RatingStore interface {
	Apply(ctx context.Context, accountID, videoID uint, status int8, seed *video.RatingSeed) (video.RatingAccepted, error)
	GetState(ctx context.Context, accountID, videoID uint) (video.RatingState, error)
	GetStates(ctx context.Context, accountID uint, videoIDs []uint) (map[uint]int8, error)
	SeedStateIfAbsent(ctx context.Context, accountID, videoID uint, seed video.RatingSeed) (video.RatingState, error)
}

// 读用户对视频的评价(DB)
type RatingSeedLoader interface {
	GetRatingSeed(ctx context.Context, accountID, videoID uint) (video.RatingSeed, error)
	GetRatingSeeds(ctx context.Context, accountID uint, videoIDs []uint) (map[uint]video.RatingSeed, error)
}

type RatingService struct {
	RateRepo RateRepo
	Store    RatingStore
	Seeds    RatingSeedLoader
}

// NewRatingService 构造评价服务
func NewRatingService(
	repo RateRepo,
	store RatingStore,
	seeds RatingSeedLoader,
) *RatingService {
	return &RatingService{
		RateRepo: repo,
		Store:    store,
		Seeds:    seeds,
	}
}

// SetUserRating 接收用户id，视频id，rating status，对视频进行rating操作
func (s *RatingService) SetUserRating(ctx context.Context, accountID, videoID uint, status int8) (int8, error) {
	// 参数校验
	if accountID == 0 || videoID == 0 {
		return 0, apperrors.NewAppError(http.StatusBadRequest, "参数错误")
	}

	if status != -1 && status != 0 && status != 1 {
		return 0, apperrors.NewAppError(http.StatusBadRequest, "参数错误")
	}

	if s.Store == nil {
		return 0, errors.New("rating store unavailable")
	}

	// 先不带 seed 尝试，state 缺失时再从 MySQL 取 seed 重试
	accepted, err := s.Store.Apply(ctx, accountID, videoID, status, nil)
	if errors.Is(err, video.ErrRatingStateMissing) {
		if s.Seeds == nil {
			return 0, errors.New("rating seed loader unavailable")
		}

		seed, seedErr := s.Seeds.GetRatingSeed(ctx, accountID, videoID)
		if seedErr != nil {
			return 0, seedErr
		}

		accepted, err = s.Store.Apply(ctx, accountID, videoID, status, &seed)
	}
	if err != nil {
		return 0, err
	}

	return accepted.Status, nil
}

// GetUserRating 接收用户id，视频id，查询用户对视频的rating
func (s *RatingService) GetUserRating(ctx context.Context, accountID uint, videoID uint) (int8, error) {
	if accountID == 0 || videoID == 0 {
		return 0, apperrors.NewAppError(http.StatusBadRequest, "参数错误")
	}

	if s.Store == nil {
		return s.RateRepo.GetRating(ctx, videoID, accountID)
	}

	// 从cache中获取state
	state, err := s.Store.GetState(ctx, accountID, videoID)
	if err == nil {
		return state.Status, nil
	}

	if !errors.Is(err, video.ErrRatingStateMissing) {
		log.Printf("read state failed, fallback to DB: %v", err)
		return s.RateRepo.GetRating(ctx, videoID, accountID)
	}

	if s.Seeds == nil {
		return s.RateRepo.GetRating(ctx, videoID, accountID)
	}

	// 尝试回填state
	seed, err := s.Seeds.GetRatingSeed(ctx, accountID, videoID)
	if err != nil {
		return 0, err
	}

	seeded, err := s.Store.SeedStateIfAbsent(ctx, accountID, videoID, seed)
	if err != nil {
		log.Printf("seed rating state failed account=%d videoID=%d: %v", accountID, videoID, err)
		return seed.Status, nil
	}

	return seeded.Status, nil
}

// GetUserRatings 接收用户id，视频ids，查询用户对一批视频的评价
func (s *RatingService) GetUserRatings(ctx context.Context, accountID uint, videoIDs []uint) (map[uint]int8, error) {
	if accountID == 0 || len(videoIDs) == 0 {
		return nil, apperrors.NewAppError(http.StatusBadRequest, "参数错误")
	}

	if s.Store == nil {
		return s.RateRepo.GetRatings(ctx, videoIDs, accountID)
	}

	statuses, err := s.Store.GetStates(ctx, accountID, videoIDs)
	if err != nil {
		log.Printf("read rating states failed, fallback to DB: %v", err)
		return s.RateRepo.GetRatings(ctx, videoIDs, accountID)
	}

	result := make(map[uint]int8, len(videoIDs))
	missing := make([]uint, 0, len(videoIDs))

	for _, id := range videoIDs {
		if status, ok := statuses[id]; ok {
			result[id] = status
			continue
		}
		missing = append(missing, id)
	}

	if len(missing) > 0 && s.Seeds == nil {
		dbStatuses, dbErr := s.RateRepo.GetRatings(ctx, missing, accountID)
		if dbErr != nil {
			return nil, dbErr
		}

		for _, id := range missing {
			result[id] = dbStatuses[id]
		}
	} else if len(missing) > 0 && s.Seeds != nil {
		mapSeeds, err := s.Seeds.GetRatingSeeds(ctx, accountID, missing)
		if err != nil {
			return nil, err
		}

		for _, id := range missing {
			seed, ok := mapSeeds[id]
			if !ok {
				seed = video.RatingSeed{Status: video.StatusNone}
			}

			state, err := s.Store.SeedStateIfAbsent(ctx, accountID, id, seed)
			if err != nil {
				log.Printf("seed rating state failed account=%d video=%d: %v", accountID, id, err)
				result[id] = seed.Status
				continue
			}

			result[id] = state.Status
		}
	}

	return result, nil
}

// ListLikedVideos 查询用户liked 的视频
func (s *RatingService) ListLikedVideos(ctx context.Context, accountID uint, cursorStr string, limit int) (videos []video.Video, nextCursor string, err error) {
	if accountID == 0 {
		return nil, "", apperrors.NewAppError(http.StatusBadRequest, "参数错误")
	}

	// 解析游标
	var cursor *video.Cursor
	if cursorStr == "" {
		cursor = nil
	} else {
		cur, _ := video.DecodeCursor(cursorStr)
		cursor = &cur
	}

	// 查询
	videos, err = s.RateRepo.ListLikedVideos(ctx, accountID, cursor, limit+1)
	if err != nil {
		return nil, "", err
	}

	hasmore := len(videos) > limit
	if hasmore {
		videos = videos[:limit]
	}

	// 更新游标
	next := ""
	if hasmore && len(videos) > 0 { // 有下一页游标更新，否则返回""
		last := videos[len(videos)-1]
		next = video.EncodeCursor(video.Cursor{
			CreatedAt: last.CreatedAt,
			ID:        last.ID,
		})
	}

	// 返回数据以及游标; 游标为"" 表示没有下一页了
	return videos, next, nil
}
