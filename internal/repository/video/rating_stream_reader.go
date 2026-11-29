package video

import (
	"context"
	"feedsystem/internal/model/video"
	"fmt"
	"math"
	"strconv"
	"time"
)

// GetState 读取某个用户对某个视频的 redis 最新评价状态
// state key 不存在时返回 ErrRatingStateMissing
func (s *ratingCommandStore) GetState(ctx context.Context, accountID, videoID uint) (video.RatingState, error) {
	keys, err := s.keySpace.KeysFor(accountID, videoID)
	if err != nil {
		return video.RatingState{}, err
	}

	values, err := s.cache.HGetAll(ctx, keys.State)
	if err != nil {
		return video.RatingState{}, err
	}

	if len(values) == 0 {
		return video.RatingState{}, ErrRatingStateMissing
	}

	return parseRatingState(accountID, videoID, values)
}

// GetStates 批量读取 status，供 feed 列表使用。
// 返回的 map 只包含 state 已存在的视频；未命中的由上层回落 MySQL
func (s *ratingCommandStore) GetStates(ctx context.Context, accountID uint, videoIDs []uint) (map[uint]int8, error) {
	if len(videoIDs) == 0 {
		return map[uint]int8{}, nil
	}

	keys := make([]string, 0, len(videoIDs))
	ids := make([]uint, 0, len(videoIDs))
	seen := make(map[uint]struct{}, len(videoIDs))

	// 获取用户-视频之间的key
	for _, videoID := range videoIDs {
		if _, ok := seen[videoID]; ok {
			continue
		}

		keysFor, err := s.keySpace.KeysFor(accountID, videoID)
		if err != nil {
			return nil, err
		}

		seen[videoID] = struct{}{}
		keys = append(keys, keysFor.State)
		ids = append(ids, videoID)
	}

	rows, err := s.cache.HMGetFields(ctx, keys, "status")
	if err != nil {
		return nil, err
	}

	statuses := make(map[uint]int8, len(ids))
	for i, row := range rows {
		if len(row) == 0 || row[0] == nil {
			continue
		}

		raw, ok := row[0].(string)
		if !ok {
			return nil, fmt.Errorf("invalid rating state type for video %d: %T", ids[i], row[0])
		}

		status, err := strconv.ParseInt(raw, 10, 8)
		if err != nil {
			return nil, fmt.Errorf("invalid rating state status for video %d: %w", ids[i], err)
		}

		if !validRatingStatus(int8(status)) {
			return nil, fmt.Errorf(
				"invalid rating state status for video %d: %d",
				ids[i], status,
			)
		}

		statuses[ids[i]] = int8(status)
	}

	return statuses, nil
}

// RatingState 表示Redis中某个用户对某个视频的最新 Rating
func parseRatingState(accountID, videoID uint, values map[string]string) (video.RatingState, error) {
	status, err := parseStateInt8(values, "status")
	if err != nil {
		return video.RatingState{}, err
	}
	if !validRatingStatus(status) {
		return video.RatingState{}, fmt.Errorf(
			"invalid rating state status: %d", status,
		)
	}
	version, err := parseStateInt64(values, "version")
	if err != nil {
		return video.RatingState{}, err
	}

	state := video.RatingState{
		AccountID: accountID,
		VideoID:   videoID,
		Status:    status,
		Version:   version,
	}

	// 可选字段：老数据或初始化时可能没有，缺失视为 0
	if state.EnqueuedVersion, err = parseStateOptionalInt64(values, "enqueued_version"); err != nil {
		return video.RatingState{}, err
	}
	if state.PersistedVersion, err = parseStateOptionalInt64(values, "persisted_version"); err != nil {
		return video.RatingState{}, err
	}
	if state.UpdatedAt, err = parseStateOptionalMillis(values, "updated_at"); err != nil {
		return video.RatingState{}, err
	}
	if state.EnqueuedAt, err = parseStateOptionalMillis(values, "enqueued_at"); err != nil {
		return video.RatingState{}, err
	}

	state.LastStreamID = values["last_stream_id"]

	return state, nil
}
func parseStateInt64(values map[string]string, key string) (int64, error) {
	raw, ok := values[key]
	if !ok || raw == "" {
		return 0, fmt.Errorf("rating state missing field %q", key)
	}

	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid rating state field %q: %w", key, err)
	}
	return v, nil
}

func parseStateInt8(values map[string]string, key string) (int8, error) {
	v, err := parseStateInt64(values, key)
	if err != nil {
		return 0, err
	}

	if v < math.MinInt8 || v > math.MaxInt8 {
		return 0, fmt.Errorf("rating state field %q out of int8 range: %d", key, v)
	}
	return int8(v), nil
}

func parseStateOptionalInt64(values map[string]string, key string) (int64, error) {
	raw, ok := values[key]
	if !ok || raw == "" {
		return 0, nil
	}

	v, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid rating state field %q: %w", key, err)
	}
	return v, nil
}

func parseStateOptionalMillis(values map[string]string, key string) (time.Time, error) {
	ms, err := parseStateOptionalInt64(values, key)
	if err != nil || ms == 0 {
		return time.Time{}, err
	}
	return time.UnixMilli(ms), nil
}

func validRatingStatus(status int8) bool {
	switch status {
	case video.StatusLike, video.StatusDislike, video.StatusNone:
		return true
	default:
		return false
	}
}
