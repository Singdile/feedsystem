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
	SetRating(ctx context.Context, videoID, accountID uint, stauts int8, version int64) error
	GetRating(ctx context.Context, videoID, accountID uint) (int8, error)
	GetRatings(ctx context.Context, videoID []uint, accountID uint) (map[uint]int8, error)
	ListLikedVideos(ctx context.Context, accountID uint, cursorStr *video.Cursor, limit int) ([]video.Video, error)
}

// RatingCache 用户评价缓存(redis set)
type RatingCache interface {
	UpdateRatingCache(ctx context.Context, accountID, videID uint, status int8) error
	GetRatingCache(ctx context.Context, accountID uint, videoIDs ...uint) ([]int8, error)
	NextRatingVersion(ctx context.Context, videoID, accoutID uint) (int64, error)
}

// RatingMQ 发送 Rating 事件到MQ
type RatingMQ interface {
	PublishRating(ctx context.Context, action string, accountID, videoID uint, version int64) error
}

type PopularityMQ interface {
	UpdatePopularity(ctx context.Context, videoID uint, change float64) error
}

// 读写用户对于视频的评价(redis)
type RatingStore interface {
	Apply(ctx context.Context, accountID, videoID uint, status int8, seed *video.RatingSeed) (video.RatingAccepted, error)
	GetState(ctx context.Context, accountID, videoID uint) (video.RatingState, error)
	GetStates(ctx context.Context, accountID uint, videoIDs []uint) (map[uint]int8, error)
}

// 读用户对视频的评价(DB)
type RatingSeedLoader interface {
	GetRatingSeed(ctx context.Context, accountID, videoID uint) (video.RatingSeed, error)
}

type RatingService struct {
	RateRepo     RateRepo
	MQ           RatingMQ
	PopularityMQ PopularityMQ
	RatingCache  RatingCache

	Store RatingStore
	Seeds RatingSeedLoader
}

// NewRatingService 构造评价服务
func NewRatingService(repo RateRepo, dbRepo VideoDB, mq RatingMQ, popul PopularityMQ, ratingcache RatingCache) *RatingService {
	return &RatingService{
		RateRepo:     repo,
		MQ:           mq,
		PopularityMQ: popul,
		RatingCache:  ratingcache,
	}
}

func (s *RatingService) WithRatingStore(
	store RatingStore,
	seeds RatingSeedLoader,
) *RatingService {
	s.Store = store
	s.Seeds = seeds
	return s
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

	// legacy 模式：没有注入 Rating Store
	if s.Store == nil {
		return s.setUserRatingLegacy(ctx, accountID, videoID, status)
	}

	// stream 模式：先不带 seed 尝试，state 缺失时再从 MySQL 取 seed 重试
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

// setUserRatingLegacy 是 write_mode=legacy 时的写入路径。
// 保留它是为了支持配置回滚；stream 链路稳定后可以整体删除。
func (s *RatingService) setUserRatingLegacy(ctx context.Context, accountID, videoID uint, status int8) (int8, error) {
	// rating 取号
	if s.RatingCache == nil {
		return 0, errors.New("rating: version generator unavailable")
	}
	version, err := s.RatingCache.NextRatingVersion(ctx, videoID, accountID)
	if err != nil {
		return 0, err
	}

	// 更新cache缓存中的用户评价
	if err := s.RatingCache.UpdateRatingCache(ctx, accountID, videoID, status); err != nil {
		log.Printf("update rating cache failed: %v \n", err)
	}

	// 正常路径：发送信息到mq
	if s.MQ != nil {
		if err := s.MQ.PublishRating(ctx, video.StatusToString(status), accountID, videoID, version); err == nil {
			if status == video.StatusLike && s.PopularityMQ != nil {
				s.PopularityMQ.UpdatePopularity(ctx, videoID, 1)
			}
			return status, nil // 信息发送成功
		}
	}

	// 降级路径：直接DB写操作
	if err := s.RateRepo.SetRating(ctx, videoID, accountID, status, version); err != nil {
		return 0, err
	}

	// 如果rating 是 like，则增加热度
	if status == video.StatusLike && s.PopularityMQ != nil {
		s.PopularityMQ.UpdatePopularity(ctx, videoID, 1)
	}

	return status, nil
}

// GetUserRating 接收用户id，视频id，查询用户对视频的rating
func (s *RatingService) GetUserRating(ctx context.Context, accountID uint, videoID uint) (stat int8, err error) {
	if accountID == 0 || videoID == 0 {
		return 0, apperrors.NewAppError(http.StatusBadRequest, "参数错误")
	}

	// stream mode
	if s.Store != nil {
		state, err := s.Store.GetState(ctx, accountID, videoID)
		if err == nil {
			return state.Status, nil
		}

		if !errors.Is(err, video.ErrRatingStateMissing) {
			log.Printf("read state failed, fallback to DB: %v", err)
		}

		return s.RateRepo.GetRating(ctx, videoID, accountID)
	}

	// legacy:
	if s.RatingCache != nil {
		stats, err := s.RatingCache.GetRatingCache(ctx, accountID, videoID)
		if err == nil {
			return stats[0], nil
		}

		return s.RateRepo.GetRating(ctx, videoID, accountID)
	}

	return s.RateRepo.GetRating(ctx, videoID, accountID)
}

// GetUserRatings 接收用户id，视频ids，查询用户对一批视频的评价
func (s *RatingService) GetUserRatings(ctx context.Context, accountID uint, videoIDs []uint) (stat map[uint]int8, err error) {
	if accountID == 0 || len(videoIDs) == 0 {
		return nil, apperrors.NewAppError(http.StatusBadRequest, "参数错误")
	}

	// stream mode
	if s.Store != nil {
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

		if len(missing) > 0 {
			dbStatuses, dbErr := s.RateRepo.GetRatings(ctx, missing, accountID)
			if dbErr != nil {
				return nil, dbErr
			}

			for _, id := range missing {
				result[id] = dbStatuses[id]
			}
		}

		return result, nil
	}
	// legacy 模式：Set → DB
	if s.RatingCache != nil {
		stats, err := s.RatingCache.GetRatingCache(ctx, accountID, videoIDs...)
		if err == nil {
			statMap := make(map[uint]int8, len(videoIDs))
			for i, v := range videoIDs {
				statMap[v] = stats[i]
			}
			return statMap, nil
		}
	}

	return s.RateRepo.GetRatings(ctx, videoIDs, accountID)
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
