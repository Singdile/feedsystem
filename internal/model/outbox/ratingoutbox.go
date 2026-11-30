package outbox

import "time"

// RatingOutbox 保存已经提交但尚未传播的 rating.changed 事实。
type RatingOutbox struct {
	ID uint `gorm:"primaryKey;index:idx_rating_outbox_claim,priority:3"`

	EventID   string `gorm:"type:varchar(128);not null;uniqueIndex"`
	AccountID uint   `gorm:"not null;uniqueIndex:uk_rating_outbox_version"`
	VideoID   uint   `gorm:"not null;uniqueIndex:uk_rating_outbox_version;index"`
	Version   int64  `gorm:"not null;uniqueIndex:uk_rating_outbox_version"`

	OldStatus int8 `gorm:"not null"`
	NewStatus int8 `gorm:"not null"`

	Status      string     `gorm:"type:varchar(20);not null;default:pending;index:idx_rating_outbox_claim,priority:1;index:idx_rating_outbox_done,priority:1"`
	Attempts    int        `gorm:"not null;default:0"`
	NextRetryAt *time.Time `gorm:"type:datetime(3);index:idx_rating_outbox_claim,priority:2"`
	ClaimedAt   *time.Time `gorm:"type:datetime(3)"`
	LastError   string     `gorm:"type:varchar(512);not null;default:''"`

	OccurredAt time.Time `gorm:"type:datetime(3);not null"`
	CreatedAt  time.Time `gorm:"type:datetime(3);not null;autoCreateTime;index:idx_rating_outbox_done,priority:2"`
}

func (RatingOutbox) TableName() string { return "rating_outbox" }
