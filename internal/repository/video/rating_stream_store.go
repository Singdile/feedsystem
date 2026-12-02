package video

import (
	"context"
	"errors"
	"feedsystem/internal/data"
	"feedsystem/internal/model/video"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

var ErrRatingStateMissing = video.ErrRatingStateMissing

var applyRatingScript = redis.NewScript(`
local RESULT_OK = 0
local RESULT_NEED_SEED = 1

-- 请求的状态
local requestedStatus = tonumber(ARGV[1])

-- 携带的数据库状态
local hasSeed = tonumber(ARGV[2])
local seedStatus = tonumber(ARGV[3])
local seedVersion = tonumber(ARGV[4])

local accountID = ARGV[5]
local videoID = ARGV[6]
local nowMillis = ARGV[7]
local pendingMember = ARGV[8]
local stateTTLMillis = tonumber(ARGV[9])

-- State 不存在时，要求调用方提供 MySQL Seed。
if redis.call('EXISTS', KEYS[1]) == 0 then
    if hasSeed == 0 then
        return {RESULT_NEED_SEED, 0, 0, 0}
    end

    redis.call(
        'HSET',
        KEYS[1],
        'status', seedStatus,
        'version', seedVersion,
        'enqueued_version', seedVersion,
        'persisted_version', seedVersion,
        'updated_at', nowMillis
    )
end

local persistedVersion = tonumber(
    redis.call('HGET', KEYS[1], 'persisted_version')
) or 0

local currentStatus = tonumber(
    redis.call('HGET', KEYS[1], 'status')
)

local currentVersion = tonumber(
    redis.call('HGET', KEYS[1], 'version')
)

-- 状态没有变化，不增加版本，也不生成消息。
if currentStatus == requestedStatus then
	local pending = redis.call('ZSCORE',KEYS[3],pendingMember)

	if persistedVersion >=  currentVersion and not pending then
		redis.call('PEXPIRE', KEYS[1], stateTTLMillis )
	else
		redis.call('PERSIST', KEYS[1])
	end

    return {
        RESULT_OK,
        currentStatus,
        currentVersion,
        0
    }
end

redis.call('PERSIST', KEYS[1])

local nextVersion = currentVersion + 1

local eventID =
    'rating:' ..
    accountID .. ':' ..
    videoID .. ':' ..
    nextVersion

-- 先记录尚未完成的 MySQL 持久化责任。
redis.call(
    'ZADD',
    KEYS[3],
    'GT',
    nextVersion,
    pendingMember
)

-- 更新 Redis 最新状态。
redis.call(
    'HSET',
    KEYS[1],
    'status', requestedStatus,
    'version', nextVersion,
    'updated_at', nowMillis
)

-- 生成持久化命令。
local streamID = redis.call(
    'XADD',
    KEYS[2],
    '*',
    'event_id', eventID,
    'account_id', accountID,
    'video_id', videoID,
    'status', requestedStatus,
    'version', nextVersion,
    'occurred_at', nowMillis
)

-- XADD 成功后记录已入队版本。
redis.call(
    'HSET',
    KEYS[1],
    'enqueued_version', nextVersion,
    'enqueued_at', nowMillis,
    'last_stream_id', streamID
)

return {
    RESULT_OK,
    requestedStatus,
    nextVersion,
    1
}
`)

type ratingCommandStore struct {
	cache    *data.RedisClient
	keySpace RatingKeySpace
	stateTTL time.Duration
	now      func() time.Time
}

func NewRatingCommandStore(cache *data.RedisClient, keySpace RatingKeySpace, stateTTL time.Duration) (*ratingCommandStore, error) {
	if cache == nil {
		return nil, errors.New("cache not ready")
	}
	if keySpace.commandShards == 0 {
		return nil, ErrInvalidRatingCommandShards
	}

	if stateTTL <= 0 {
		return nil, errors.New("rating state ttl must be greater than zero")
	}

	return &ratingCommandStore{
		cache:    cache,
		keySpace: keySpace,
		stateTTL: stateTTL,
		now:      time.Now,
	}, nil
}

// Apply 接收一次用户的rating 请求，并将其安全地应用到 Redis State，同时生成对应的 Stream 落库命令
func (s *ratingCommandStore) Apply(ctx context.Context, accountID, videoID uint, status int8, seed *video.RatingSeed) (video.RatingAccepted, error) {
	// 检验参数
	if accountID == 0 {
		return video.RatingAccepted{},
			errors.New("rating account id must be greater than zero")
	}

	if videoID == 0 {
		return video.RatingAccepted{},
			errors.New("rating video id must be greater than zero")
	}

	switch status {
	case video.StatusLike, video.StatusDislike, video.StatusNone:
	default:
		return video.RatingAccepted{}, errors.New("invalid rating status")
	}
	if seed != nil {
		if seed.Version < 0 {
			return video.RatingAccepted{},
				errors.New("invalid rating seed version")
		}

		switch seed.Status {
		case video.StatusLike,
			video.StatusDislike,
			video.StatusNone:
		default:
			return video.RatingAccepted{},
				errors.New("invalid rating seed status")
		}
	}
	// 生成 Key
	keys, err := s.keySpace.KeysFor(accountID, videoID)
	if err != nil {
		return video.RatingAccepted{}, err
	}
	// 准备 seed 和 时间参数
	hasSeed := int64(0)
	seedStatus := int64(0)
	seedVersion := int64(0)

	if seed != nil {
		hasSeed = 1
		seedStatus = int64(seed.Status)
		seedVersion = seed.Version
	}

	now := s.now().UnixMilli()
	scriptKeys := []string{keys.State, keys.CommandStream, keys.PersistPending}

	args := []any{
		int64(status),
		hasSeed,
		seedStatus,
		seedVersion,
		accountID,
		videoID,
		now,
		keys.PendingMember,
		s.stateTTL.Milliseconds(),
	}

	// 执行 lua
	results, err := s.cache.RunScript(ctx, applyRatingScript, scriptKeys, args...)
	if err != nil {
		return video.RatingAccepted{}, err
	}

	// 解析结果
	return parseApplyRatingResult(results)

}

// parseApplyRatingResult 解析redis命令执行结果，返回rating 操作写入 Redis 后的返回结果
func parseApplyRatingResult(result any) (video.RatingAccepted, error) {
	values, ok := result.([]any)
	if !ok || len(values) != 4 {
		return video.RatingAccepted{}, fmt.Errorf("unexpected apply rating result: %v", result)
	}

	code, ok := values[0].(int64)
	if !ok {
		return video.RatingAccepted{}, fmt.Errorf("invalid apply rating result code: %v", values[0])
	}

	if code == 1 {
		return video.RatingAccepted{}, ErrRatingStateMissing
	}

	if code != 0 {
		return video.RatingAccepted{}, fmt.Errorf("unknown apply rating result code: %d", code)
	}

	status, ok := values[1].(int64)
	if !ok {
		return video.RatingAccepted{}, fmt.Errorf("invalid apply rating status")
	}

	version, ok := values[2].(int64)
	if !ok {
		return video.RatingAccepted{}, fmt.Errorf("invalid apply rating version")
	}

	changed, ok := values[3].(int64)
	if !ok {
		return video.RatingAccepted{}, fmt.Errorf("invalid apply rating changed flag")
	}

	return video.RatingAccepted{Status: int8(status), Version: version, Changed: changed == 1}, nil
}

func (s *ratingCommandStore) SeedStateIfAbsent(ctx context.Context, accountID, videoID uint, seed video.RatingSeed) (video.RatingState, error) {
	// 参数检验
	if accountID == 0 || videoID == 0 {
		return video.RatingState{},
			errors.New("rating account/video id must be greater than zero")
	}
	if seed.Version < 0 {
		return video.RatingState{}, errors.New("invalid rating seed version")
	}

	if !validRatingStatus(seed.Status) {
		return video.RatingState{}, errors.New("invalid rating seed status")
	}

	keys, err := s.keySpace.KeysFor(accountID, videoID)
	if err != nil {
		return video.RatingState{}, err
	}

	args := []any{int64(seed.Status), seed.Version, s.now().UnixMilli(), s.stateTTL.Milliseconds()}
	result, err := s.cache.RunScript(ctx, seedRatingStateScript, []string{keys.State}, args...)
	if err != nil {
		return video.RatingState{}, err
	}

	return parseSeedRatingResult(accountID, videoID, result)
}

// state 不存在，新建state
// state 存在，返回state
var seedRatingStateScript = redis.NewScript(`
local status  = tonumber(ARGV[1])
local version = tonumber(ARGV[2])
local now     = tonumber(ARGV[3])
local ttl     = tonumber(ARGV[4])

if redis.call('EXISTS', KEYS[1]) == 0 then
    redis.call(
        'HSET', KEYS[1],
        'status', status,
        'version', version,
        'enqueued_version', version,
        'persisted_version', version,
        'updated_at', now
    )
    redis.call('PEXPIRE', KEYS[1], ttl)
    return {1, status, version}
end

local currentStatus  = tonumber(redis.call('HGET', KEYS[1], 'status'))
local currentVersion = tonumber(redis.call('HGET', KEYS[1], 'version'))

if not currentStatus or not currentVersion then
    return {-1, 0, 0}
end

return {0, currentStatus, currentVersion}
`)

func parseSeedRatingResult(accountID, videoID uint, result any) (video.RatingState, error) {
	values, ok := result.([]any)
	if !ok || len(values) != 3 {
		return video.RatingState{}, fmt.Errorf("unexpected seed rating result: %v", result)
	}

	code, ok := values[0].(int64)
	if !ok {
		return video.RatingState{}, fmt.Errorf("invalid seed rating code: %v", values[0])
	}
	if code < 0 {
		return video.RatingState{}, fmt.Errorf(
			"malformed rating state for %d:%d", accountID, videoID,
		)
	}

	status, ok := values[1].(int64)
	if !ok {
		return video.RatingState{}, fmt.Errorf("invalid seed rating status")
	}
	version, ok := values[2].(int64)
	if !ok {
		return video.RatingState{}, fmt.Errorf("invalid seed rating version")
	}

	return video.RatingState{
		AccountID: accountID,
		VideoID:   videoID,
		Status:    int8(status),
		Version:   version,
	}, nil
}
