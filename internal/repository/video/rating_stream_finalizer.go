package video

import (
	"context"
	"errors"
	"feedsystem/internal/data"
	"fmt"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

var (
	ErrRatingFinalizeStateMissing = errors.New(
		"rating finalize state missing",
	)

	ErrRatingPersistedAhead = errors.New(
		"rating persisted version is ahead of redis state",
	)
)

// ratingCommandFinalizer 对落库执行的redis stream command 进行确认
type ratingCommandFinalizer struct {
	cache         *data.RedisClient
	keySpace      RatingKeySpace // 命令位于的分片
	consumerGroup string         // redis 消费组 XACK <stream-key> <consumer-group> <stream-id>
	stateTTL      time.Duration
}

func NewRatingCommandFinalizer(cache *data.RedisClient, keyspace RatingKeySpace, group string, stateTTL time.Duration) (*ratingCommandFinalizer, error) {
	if cache == nil {
		return nil, errors.New("rating finalizer cache not ready")
	}

	if keyspace.commandShards == 0 {
		return nil, ErrInvalidRatingCommandShards
	}

	group = strings.TrimSpace(group)
	if group == "" {
		return nil, errors.New(
			"rating consumer group cannot be empty",
		)
	}

	if stateTTL <= 0 {
		return nil, errors.New("rating state ttl must be greater than zero")
	}

	return &ratingCommandFinalizer{
		cache:         cache,
		keySpace:      keyspace,
		consumerGroup: group,
		stateTTL:      stateTTL,
	}, nil
}

type RatingFinalizeResult struct {
	PersistedVersion int64 // 数据库实际版本
	PendingRemoved   bool  // 确认的redis 版本
	Acked            bool
}

func (f *ratingCommandFinalizer) Finalize(ctx context.Context, accountID, videoID uint, persistedVersion int64, streamID string) (RatingFinalizeResult, error) {
	if accountID == 0 {
		return RatingFinalizeResult{},
			errors.New("rating account id must be greater than zero")
	}

	if videoID == 0 {
		return RatingFinalizeResult{},
			errors.New("rating video id must be greater than zero")
	}

	if persistedVersion < 0 {
		return RatingFinalizeResult{},
			errors.New("rating persisted version cannot be negative")
	}

	if streamID == "" {
		return RatingFinalizeResult{},
			errors.New("rating stream id cannot be empty")
	}

	keys, err := f.keySpace.KeysFor(accountID, videoID)
	if err != nil {
		return RatingFinalizeResult{}, err
	}

	scriptKeys := []string{keys.State, keys.PersistPending, keys.CommandStream}

	args := []any{
		persistedVersion,
		keys.PendingMember,
		f.consumerGroup,
		streamID,
		f.stateTTL.Milliseconds(),
	}
	results, err := f.cache.RunScript(ctx, finalizeRatingScript, scriptKeys, args...)
	if err != nil {
		return RatingFinalizeResult{}, err
	}

	return parseRatingFinalizeResult(results)
}

// 设置mysql落库的版本，以及确认 stream 信息
var finalizeRatingScript = redis.NewScript(`
local RESULT_OK = 0
local RESULT_STATE_MISSING = 1
local RESULT_PERSISTED_AHEAD = 2

local persistedVersion = tonumber(ARGV[1])
local pendingMember = ARGV[2]
local consumerGroup = ARGV[3]
local streamID = ARGV[4]
local stateTTLMillis = tonumber(ARGV[5])

-- Redis State 是当前事实入口。
-- State 丢失时不能直接 ACK，否则会丢失修复依据。
if redis.call('EXISTS', KEYS[1]) == 0 then
    return {
        RESULT_STATE_MISSING,
        0,
        0,
        0
    }
end

local stateVersion = tonumber(
    redis.call('HGET', KEYS[1], 'version')
)

local currentPersistedVersion = tonumber(
    redis.call(
        'HGET',
        KEYS[1],
        'persisted_version'
    )
) or 0

-- 正常情况下 MySQL 不可能领先于 Redis State。
-- 出现这种情况说明 version 域或数据已经损坏，不能静默 ACK。
if persistedVersion > stateVersion or currentPersistedVersion > stateVersion then
    return {
        RESULT_PERSISTED_AHEAD,
        currentPersistedVersion,
        0,
        0
    }
end

-- persisted_version 只能前进，不能被旧消息降低。
local effectivePersistedVersion =
    currentPersistedVersion

if persistedVersion > currentPersistedVersion then
    effectivePersistedVersion = persistedVersion

    redis.call(
        'HSET',
        KEYS[1],
        'persisted_version',
        effectivePersistedVersion
    )
end

-- persist-pending 的 score 是当前仍需持久化的目标版本。
local pendingVersion = redis.call(
    'ZSCORE',
    KEYS[2],
    pendingMember
)

local pendingRemoved = 0

if pendingVersion and
   tonumber(pendingVersion) <= effectivePersistedVersion then
    pendingRemoved = redis.call(
        'ZREM',
        KEYS[2],
        pendingMember
    )
end

-- 最后确认当前 Stream Entry。
local acked = redis.call(
    'XACK',
    KEYS[3],
    consumerGroup,
    streamID
)

-- 已成功落库，删除 Stream Entry，避免 Stream 无限增长。
-- XDEL 对不存在的 ID 是 no-op，重复 Finalize 安全。
redis.call('XDEL', KEYS[3], streamID)

if effectivePersistedVersion >= stateVersion then
	local remaining = redis.call('ZSCORE', KEYS[2], pendingMember)

	if not remaining then
		redis.call("PEXPIRE", KEYS[1], stateTTLMillis)
	else
		redis.call('PERSIST', KEYS[1])
	end
else
	redis.call('PERSIST', KEYS[1])
end

return {
    RESULT_OK,
    effectivePersistedVersion,
    pendingRemoved,
    acked
}
`)

// 解析结果
func parseRatingFinalizeResult(results any) (RatingFinalizeResult, error) {
	values, ok := results.([]any)
	if !ok || len(values) != 4 {
		return RatingFinalizeResult{},
			fmt.Errorf(
				"unexpected rating finalize result: %#v",
				results,
			)
	}

	code, ok := values[0].(int64)
	if !ok {
		return RatingFinalizeResult{},
			fmt.Errorf(
				"invalid rating finalize result code: %#v",
				values[0],
			)
	}

	switch code {
	case 1:
		return RatingFinalizeResult{},
			ErrRatingFinalizeStateMissing

	case 2:
		return RatingFinalizeResult{},
			ErrRatingPersistedAhead

	case 0:
		// 继续解析

	default:
		return RatingFinalizeResult{},
			fmt.Errorf(
				"unknown rating finalize result code: %d",
				code,
			)
	}

	persistedVersion, ok := values[1].(int64)
	if !ok {
		return RatingFinalizeResult{},
			errors.New(
				"invalid finalized persisted version",
			)
	}

	pendingRemoved, ok := values[2].(int64)
	if !ok {
		return RatingFinalizeResult{},
			errors.New(
				"invalid finalized pending result",
			)
	}

	acked, ok := values[3].(int64)
	if !ok {
		return RatingFinalizeResult{},
			errors.New(
				"invalid finalized ack result",
			)
	}

	return RatingFinalizeResult{
		PersistedVersion: persistedVersion,
		PendingRemoved:   pendingRemoved == 1,
		Acked:            acked == 1,
	}, nil
}
