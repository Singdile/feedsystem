package video

import (
	"context"
	"errors"
	"feedsystem/internal/model/video"
	"time"

	"gorm.io/gorm"
)

type ratingRepo struct {
	db *gorm.DB
}

func NewRatingRepo(db *gorm.DB) *ratingRepo {
	return &ratingRepo{db: db}
}

// SetRating 设置video_ratings （幂等性设置）,同步更新videos里的计数信息
// 只接受版本更新的操作；取消评价写入 status = 0
func deltaCount(oldstat, newstat int8) (int8, int8) {
	// oldVote
	var likeOldVote int8
	var dislikeOldVote int8

	switch oldstat {
	case 1:
		likeOldVote = 1
		dislikeOldVote = 0

	case 0:
		likeOldVote = 0
		dislikeOldVote = 0

	case -1:
		likeOldVote = 0
		dislikeOldVote = 1
	}

	// newVote
	var likeNewVote int8
	var dislikeNewVote int8
	switch newstat {
	case 1:
		likeNewVote = 1
		dislikeNewVote = 0

	case 0:
		likeNewVote = 0
		dislikeNewVote = 0

	case -1:
		likeNewVote = 0
		dislikeNewVote = 1
	}

	return likeNewVote - likeOldVote, dislikeNewVote - dislikeOldVote
}

func (r *ratingRepo) GetRating(ctx context.Context, videoID, accountID uint) (int8, error) {
	if accountID == 0 || videoID == 0 {
		return 0, errors.New("invalid argument")
	}

	var vRating video.VideoRating
	err := r.db.WithContext(ctx).Where("video_id = ? AND account_id = ?", videoID, accountID).Find(&vRating).Error
	if err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return 0, nil
		}
		return 0, err
	}

	return vRating.Status, nil
}

// GetRatings 获取用户对一批视频的评价
func (r *ratingRepo) GetRatings(ctx context.Context, videoIDs []uint, accountID uint) (map[uint]int8, error) {
	if accountID == 0 || len(videoIDs) == 0 {
		return nil, nil
	}

	ratings := make(map[uint]int8)

	var rows []video.VideoRating

	err := r.db.WithContext(ctx).Where("video_id IN (?) AND account_id = ?", videoIDs, accountID).Find(&rows).Error
	if err != nil {
		return nil, err
	}

	for _, v := range rows {
		ratings[v.VideoID] = v.Status
	}

	return ratings, nil
}

// ListLikedVideos 查询用户点赞过的视频
func (r *ratingRepo) ListLikedVideos(ctx context.Context, accountID uint, cursor *video.Cursor, limit int) ([]video.Video, error) {
	if accountID == 0 {
		return nil, errors.New("invalid argument")
	}

	if limit <= 0 || limit > 100 {
		limit = 20
	}

	q := r.db.WithContext(ctx).Model(&video.Video{}).Joins("JOIN video_ratings vr ON vr.video_id = videos.id").Where("vr.account_id = ? AND vr.status = ?", accountID, 1)

	// 游标：上一页最后一条 (created_at, id)，对齐现有 video.List 的写法
	if cursor != nil {
		q = q.Where("(videos.created_at < ?) OR (videos.created_at = ? AND videos.id < ?)",
			cursor.CreatedAt, cursor.CreatedAt, cursor.ID)
	} else {
		q = q.Where("videos.created_at < ?", time.Now())
	}

	var items []video.Video
	err := q.Order("videos.created_at DESC,videos.id DESC").Limit(limit).Find(&items).Error
	return items, err
}

// 预热：从DB中全量注入到cache中并添加TTL
func (r *ratingRepo) GetRatingSeed(ctx context.Context, accountID, videoID uint) (video.RatingSeed, error) {
	if accountID == 0 || videoID == 0 {
		return video.RatingSeed{}, errors.New("invalid argument")
	}

	var row video.VideoRating
	err := r.db.WithContext(ctx).
		Select("status", "version").
		Where("video_id = ? AND account_id = ?", videoID, accountID).
		First(&row).Error

	if errors.Is(err, gorm.ErrRecordNotFound) {
		return video.RatingSeed{Status: video.StatusNone, Version: 0}, nil
	}
	if err != nil {
		return video.RatingSeed{}, err
	}

	return video.RatingSeed{Status: row.Status, Version: row.Version}, nil
}

func (r *ratingRepo) GetRatingSeeds(ctx context.Context, accountID uint, videoIDs []uint) (map[uint]video.RatingSeed, error) {
	if accountID == 0 || len(videoIDs) == 0 {
		return map[uint]video.RatingSeed{}, nil
	}

	type row struct {
		VideoID uint
		Status  int8
		Version int64
	}

	var rows []row
	err := r.db.WithContext(ctx).Model(&video.VideoRating{}).Select("video_id", "status", "version").Where("account_id = ? AND video_id IN (?)", accountID, videoIDs).Find(&rows).Error
	if err != nil {
		return nil, err
	}

	result := make(map[uint]video.RatingSeed, len(videoIDs))

	for _, id := range videoIDs {
		result[id] = video.RatingSeed{Status: video.StatusNone, Version: 0}
	}

	for _, row := range rows {
		result[row.VideoID] = video.RatingSeed{Status: row.Status, Version: row.Version}
	}
	return result, nil
}
