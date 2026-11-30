package video

import (
	"fmt"
	"time"
)

type RatingChangedEvent struct {
	AccountID  uint      `json:"account_id"`
	VideoID    uint      `json:"video_id"`
	OldStatus  int8      `json:"old_status"`
	NewStatus  int8      `json:"new_status"`
	Version    int64     `json:"version"`
	OccurredAt time.Time `json:"occurred_at"`
}

func RatingChangedEventID(accountID, videoID uint, version int64) string {
	return fmt.Sprintf("rating-changed:%d:%d:%d", accountID, videoID, version)
}
