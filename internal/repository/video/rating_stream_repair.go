package video

import (
	"context"
	"errors"
	"feedsystem/internal/data"
	"fmt"
	"log"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	repairResultOK int64 = iota
	repairResultStateMissing
	repairResultAlreadyEnqueued
	repairResultRepaired
	repairResultInvalidState
)

// state 里面有  version : 已经接收的最新版本
//
//	enqueued_version: state 已经 XADD 的最高版本
//	 persisted_version:  已经 DB 落库的最高版本
//	 pendingScore:  persist-pending ZSET 这个表示期望落库的版本
//
// 正常情况下：
//
//	persisted_version <= enqueued_version <= version
//
// 脚本主要查看是否需要补发命令到 redis stream
// 也就是判断 version > enqueued_version
var repairRatingCommandScript = redis.NewScript(`
local RESULT_OK               = 0
local RESULT_STATE_MISSING    = 1
local RESULT_ALREADY_ENQUEUED = 2
local RESULT_REPAIRED         = 3
local RESULT_INVALID_STATE    = 4

local member    = ARGV[1]
local accountID = ARGV[2]
local videoID   = ARGV[3]
local nowMillis = tonumber(ARGV[4])
local persistSLAMillis = tonumber(ARGV[5])
local stateTTLMillis = tonumber(ARGV[6])

-- 1. 这个 member 还有持久化责任吗？
local pendingScore = redis.call('ZSCORE', KEYS[3], member)
if not pendingScore then
    return {RESULT_OK, 0}
end

-- 2. State 还在吗？
local state = redis.call('HMGET', KEYS[1],
    'status',
    'version',
    'enqueued_version',
    'persisted_version',
    'updated_at',
    'enqueued_at'
)

if not state[1] then
    return {RESULT_STATE_MISSING, tonumber(pendingScore)}
end

local status           = tonumber(state[1])
local version          = tonumber(state[2])
local enqueuedVersion  = tonumber(state[3]) or 0
local persistedVersion = tonumber(state[4]) or 0
local updatedAt        = state[5]
local enqueuedAtRaw    = state[6]

-- 3. State 合法性
if not status or not version or version <= 0 then
    return {RESULT_INVALID_STATE, tonumber(pendingScore)}
end

if status ~= -1 and status ~= 0 and status ~= 1 then
    return {RESULT_INVALID_STATE, tonumber(pendingScore)}
end

-- State 不能比 pending 目标还旧
if version < tonumber(pendingScore) then
    return {RESULT_INVALID_STATE, tonumber(pendingScore)}
end

-- MySQL 不能领先于 State
if persistedVersion > version then
 return {RESULT_INVALID_STATE, tonumber(pendingScore)}
end

-- 已经落库：清理残留 pending
if persistedVersion == version then
    redis.call('ZREM', KEYS[3], member)
	redis.call('PEXPIRE',KEYS[1], stateTTLMillis )
    return {RESULT_OK, persistedVersion}
end

-- 只要还有落库责任，State 不能带 TTL
redis.call('PERSIST', KEYS[1])

-- 4. 核心判断：最新版本已经在 Stream 里了吗？
local needRepair = version > enqueuedVersion

if not needRepair then
   -- 已经入队，但是时间超过 SLA： 消息可能丢失
   local enqueuedAt = tonumber(enqueuedAtRaw) or tonumber(updatedAt) or 0

   if enqueuedAt == 0 or (nowMillis - enqueuedAt) >= persistSLAMillis then
      needRepair = true
   end
end

if not needRepair then
   return {RESULT_ALREADY_ENQUEUED,enqueuedVersion}
end

-- 5. 补发命令
if not updatedAt or updatedAt == '' then
    updatedAt = nowMillis
end

local eventID = 'rating:' .. accountID .. ':' .. videoID .. ':' .. version

local streamID = redis.call('XADD', KEYS[2], '*',
    'event_id', eventID,
    'account_id', accountID,
    'video_id', videoID,
    'status', status,
    'version', version,
    'occurred_at', updatedAt)

-- 还有落库责任，确保没有 TTL
redis.call('PERSIST', KEYS[1])

redis.call('HSET', KEYS[1],
    'enqueued_version', version,
    'enqueued_at', nowMillis,
    'last_stream_id', streamID)

return {RESULT_REPAIRED, version}
`)

type RatingStreamRepair interface {
	RepairBatch(ctx context.Context, limit int64) (int, error)
}

type ratingStreamRepairer struct {
	cache      *data.RedisClient
	keySpace   RatingKeySpace
	now        func() time.Time
	offsets    []int64       // repair 游标，每次查看persist-pending 从什么位置开始
	persistSLA time.Duration // persist 允许的最长时间，超过之后要补发命令
	stateTTL   time.Duration
}

func NewRatingStreamRepairer(cache *data.RedisClient, keySpace RatingKeySpace, persistSLA time.Duration, stateTTL time.Duration) (*ratingStreamRepairer, error) {
	if cache == nil {
		return nil, errors.New("redis not ready")
	}

	if persistSLA <= 0 {
		return nil, errors.New("rating persist sla must be greater than zero")
	}
	if keySpace.commandShards == 0 {
		return nil, ErrInvalidRatingCommandShards
	}

	if stateTTL <= 0 {
		return nil, errors.New("rating state ttl must be greater than zero")
	}
	return &ratingStreamRepairer{cache: cache, keySpace: keySpace, now: time.Now, offsets: make([]int64, keySpace.commandShards), persistSLA: persistSLA, stateTTL: stateTTL}, nil
}

func (r *ratingStreamRepairer) RepairBatch(ctx context.Context, limit int64) (int, error) {
	if limit <= 0 {
		return 0, errors.New("repair limit must be greater than zero")
	}

	repaird := 0
	nowMillis := r.now().UnixMilli()

	// 处理每一个分片的需要repaire的
	for shard := uint32(0); shard < r.keySpace.commandShards; shard++ {
		shardKeys, err := r.keySpace.KeysForShard(shard)
		if err != nil {
			return repaird, err
		}

		offset := r.offsets[shard]

		members, err := r.cache.ZRangeWithScores(ctx, shardKeys.PersistPending, offset, offset+limit-1)
		if err != nil {
			return repaird, err
		}

		// 更新 offset
		if len(members) == 0 {
			r.offsets[shard] = 0
			continue
		}

		if int64(len(members)) < limit {
			r.offsets[shard] = 0
		} else {
			r.offsets[shard] = offset + int64(len(members))
		}

		// 处理persist-pending member
		for _, item := range members {
			// item.Member 是  "accountID:videoID"
			accountID, videoID, err := parsePendingMember(item.Member)
			if err != nil {
				log.Printf("rating repair invalid member %q:%v", item.Member, err)
				continue
			}

			keys, err := r.keySpace.KeysFor(accountID, videoID)
			if err != nil {
				continue
			}

			scriptKeys := []string{keys.State, keys.CommandStream, keys.PersistPending}
			args := []any{item.Member, accountID, videoID, nowMillis, r.persistSLA.Milliseconds(), r.stateTTL.Milliseconds()}
			result, err := r.cache.RunScript(ctx, repairRatingCommandScript, scriptKeys, args...)

			if err != nil {
				log.Printf("rating repair member= %s: %v", item.Member, err)
				continue
			}

			code, _, err := parseRepairResult(result)
			if err != nil {
				log.Printf("rating repair result member= %s : %v", item.Member, err)
				continue
			}

			if code == repairResultRepaired {
				repaird++
			}
		}

	}

	return repaird, nil
}

func parsePendingMember(member string) (accountID uint, videoID uint, err error) {
	arr := strings.Split(member, ":")
	if len(arr) != 2 {
		return 0, 0, errors.New("invalid persist-pending member")
	}

	accountId, err := strconv.ParseUint(string(arr[0]), 10, 64)
	if err != nil {
		return 0, 0, errors.New("invalid persist-pending member" + err.Error())
	}

	videoId, err := strconv.ParseUint(string(arr[1]), 10, 64)
	if err != nil {
		return 0, 0, errors.New("invalid persist-pending member" + err.Error())
	}

	if accountId == 0 || videoId == 0 {
		return 0, 0, errors.New("accountid and video id must be greater than zero")
	}

	accountID = uint(accountId)
	videoID = uint(videoId)

	return accountID, videoID, nil
}

func parseRepairResult(result any) (int64, int64, error) {
	values, ok := result.([]any)
	if !ok || len(values) != 2 {
		return 0, 0, errors.New("invalid repair result")
	}

	code, ok := values[0].(int64)
	if !ok {
		return 0, 0, fmt.Errorf("invalid repair result code: %#v", values[0])
	}

	value, ok := values[1].(int64)
	if !ok {
		return 0, 0, fmt.Errorf("invalid repair result value: %#v", values[1])
	}

	return code, value, nil
}
