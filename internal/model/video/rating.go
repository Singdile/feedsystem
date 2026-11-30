package video

import (
	"errors"
	"time"
)

// VideoRating 记录user 与 video 的rating 信息
type VideoRating struct {
	VideoID   uint      `gorm:"primaryKey" json:"video_id"`
	AccountID uint      `gorm:"primaryKey" json:"account_id"`
	Status    int8      `gorm:"default 0" json:"status"`
	Version   int64     `gorm:"not null;default:0" json:"version"`
	CreatedAt time.Time `json:"created_at"`
}

const (
	StatusLike    = int8(1)
	StatusDislike = int8(-1)
	StatusNone    = int8(0)

	StatusLikeStr    = "like"
	StatusDislikeStr = "dislike"
	StatusNoneStr    = "none"
)

// StringToStatus 解析 action 字符串为状态值
func StringToStatus(action string) (int8, error) {
	switch action {
	case StatusLikeStr:
		return StatusLike, nil
	case StatusDislikeStr:
		return StatusDislike, nil
	case StatusNoneStr:
		return StatusNone, nil
	default:
		return 0, errors.New("invalid action")
	}
}
