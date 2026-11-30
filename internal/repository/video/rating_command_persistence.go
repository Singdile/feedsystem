package video

import (
	"context"
	"errors"
	"feedsystem/internal/data"
	"feedsystem/internal/model/outbox"
	"feedsystem/internal/model/video"
	"fmt"
	"log"
	"time"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	ErrRatingVideoNotFound  = errors.New("rating target video not found")
	ErrInvalidRatingCommand = errors.New("invalid rating command")
)

type RatingCommandPersistence interface {
	Persist(ctx context.Context, command video.RatingCommand) (video.RatingPersisted, error)
}

type ratingCommandPersistence struct {
	db    *gorm.DB
	cache *data.RedisClient
}

func NewRatingCommandPersistence(db *gorm.DB, cache *data.RedisClient) (*ratingCommandPersistence, error) {
	if db == nil {
		return nil, errors.New("rating persistence db not ready")
	}

	return &ratingCommandPersistence{db: db, cache: cache}, nil
}

// Persist 负责根据redis command 更改数据库rating数据
func (p *ratingCommandPersistence) Persist(ctx context.Context, command video.RatingCommand) (video.RatingPersisted, error) {
	// 参数校验
	if command.AccountID == 0 {
		return video.RatingPersisted{},
			ErrInvalidRatingCommand
	}

	if command.VideoID == 0 {
		return video.RatingPersisted{},
			ErrInvalidRatingCommand
	}

	if command.Version <= 0 {
		return video.RatingPersisted{},
			ErrInvalidRatingCommand
	}

	switch command.Status {
	case video.StatusNone, video.StatusLike, video.StatusDislike:
	default:
		return video.RatingPersisted{},
			ErrInvalidRatingCommand
	}

	var result video.RatingPersisted

	err := p.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// 检查评价视频是否存在
		var target video.Video
		err := tx.Select("id").Where("id = ?", command.VideoID).First(&target).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return ErrRatingVideoNotFound
		}
		if err != nil {
			return err
		}

		initial := video.VideoRating{
			VideoID:   command.VideoID,
			AccountID: command.AccountID,
			Status:    video.StatusNone,
			Version:   0,
		}

		//INSERT INTO xxx (xxx) VALUES (...) ON DUPLICATE KEY UPDATE id=id;
		// 先执行一次幂等插入，保证下面不会找不到
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&initial).Error; err != nil {
			return err
		}

		var current video.VideoRating

		// 读原本的 rating 状态
		err = tx.
			Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("video_id = ? AND account_id = ?", command.VideoID, command.AccountID).
			First(&current).Error

		if err != nil { //数据库错误
			return err
		}

		if command.Version <= current.Version { //有值但是版本第不用更新
			result = video.RatingPersisted{
				Applied:        false,
				PreviousStatus: current.Status,
				Status:         current.Status,
				Version:        current.Version,
			}
			return nil
		}

		// 计算count 增量
		deltaLike, deltaDislike := deltaCount(current.Status, command.Status)

		if deltaLike != 0 || deltaDislike != 0 {
			update := tx.Model(&video.Video{}).Where("id = ?", command.VideoID).Updates(map[string]any{
				"liked_count":    gorm.Expr("GREATEST(liked_count+?,0)", deltaLike),
				"disliked_count": gorm.Expr("GREATEST(disliked_count + ?,0)", deltaDislike),
			})

			if update.Error != nil {
				return update.Error
			}

			if update.RowsAffected != 1 {
				return fmt.Errorf("%w: %d", ErrRatingVideoNotFound, command.VideoID)
			}
		}

		// 版本更新，才会进入下面的操作
		// 更新 VideoRating
		err = tx.WithContext(ctx).Model(&video.VideoRating{}).Where("video_id = ? AND account_id = ?", command.VideoID, command.AccountID).Updates(map[string]any{
			"status":  command.Status,
			"version": command.Version,
		}).Error
		if err != nil {
			return err
		}

		result = video.RatingPersisted{
			Applied:        true,
			PreviousStatus: current.Status,
			Status:         command.Status,
			Version:        command.Version,
		}

		// 同步写入RatingOutbox
		if result.Applied && result.PreviousStatus != result.Status {
			occurredAt := command.OccurredAt
			if occurredAt.IsZero() {
				occurredAt = time.Now()
			}

			row := outbox.RatingOutbox{
				EventID:    video.RatingChangedEventID(command.AccountID, command.VideoID, command.Version),
				AccountID:  command.AccountID,
				VideoID:    command.VideoID,
				Version:    command.Version,
				OldStatus:  result.PreviousStatus,
				NewStatus:  result.Status,
				Status:     outbox.StatusPending,
				OccurredAt: occurredAt,
			}

			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row).Error; err != nil {
				return err
			}
		}
		return nil
	})

	if err != nil {
		return video.RatingPersisted{}, err
	}

	// 事务提交，删除统计缓存
	if p.cache != nil && result.Applied && result.PreviousStatus != result.Status {
		delCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()

		key := p.cache.Key("video:stats:%d", command.VideoID)
		if err := p.cache.Del(delCtx, key); err != nil {
			log.Printf(
				"invalidate video stats failed video=%d: %v",
				command.VideoID,
				err,
			)
		}
	}
	return result, nil
}
