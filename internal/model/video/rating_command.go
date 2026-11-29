package video

import (
	"errors"
	"time"
)

// ErrRatingStateMissing 表示 Redis 中还没有该用户对该视频的 State。
// 调用方应读取 MySQL Seed 后重试写入。
var ErrRatingStateMissing = errors.New("rating state missing")

// RatingState 表示Redis中某个用户对某个视频的最新 Rating
type RatingState struct {
	AccountID        uint
	VideoID          uint
	Status           int8
	Version          int64     // Redis 中的版本
	EnqueuedVersion  int64     // 已经确认生成过 stream 信息的版本
	PersistedVersion int64     // 已经确定 MySQL 到达的版本
	UpdatedAt        time.Time // state 最后变化的时间
	EnqueuedAt       time.Time // 最后一次生成/补发的消息的时间
	LastStreamID     string    // 最近一次XADD的ID
}

// RatingSeed 当state不存在的时候，从mysql中获取初始状态
type RatingSeed struct {
	Status  int8
	Version int64
}

// RatingAccepted 表示API 写入 Redis 成功后的返回结果
type RatingAccepted struct {
	Status  int8
	Version int64
	Changed bool
}

// RatingCommand 表示Redis Steam 中的命令
type RatingCommand struct {
	EventID    string
	AccountID  uint
	VideoID    uint
	Status     int8
	Version    int64
	OccurredAt time.Time
}

// RatingPersisted 表示数据库持久化 Rating 命令
type RatingPersisted struct {
	Applied        bool  //是否推动数据库版本
	PreviousStatus int8  // 更新前的状态
	Status         int8  // 更新之后的实际状态
	Version        int64 // 更新之后的实际版本
}

func (r RatingPersisted) Ischanged() bool {
	return r.Status != r.PreviousStatus
}
