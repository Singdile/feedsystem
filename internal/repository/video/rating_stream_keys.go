package video

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

var ErrInvalidRatingCommandShards = errors.New(
	"rating command shards must be greater than zero",
)

type RatingKeySpace struct {
	commandShards uint32
}

// key rating:{shard}:state:7:10 => HASH 保存了 status,version,enqueued_version,persisted_version,updated_at,enqueued_at,last_stream_id
// status: 用户当前的Rating ，version：redis 接受的最新的版本，enqueued_version: 已进入 Stream 的最高版本，persisted_version 确认 MySQL已到达的最高版本
// updated_at: 状态最后更新的时间 enqueued_at：最后进入 stream 的时间，last_stream_id 最近一次XADD返回的stream ID
// key rating:{shard}:commands => stream   待落库命令流
// key rating:{shard}:persist-pending => zset 尚未持久化的目标 42 "7:10"
// key rating:{shard}:commands:failed => stream 保存无法处理的坏信息
type RatingRedisKeys struct {
	State         string
	PendingMember string // 哪个用户对哪个视频的rating 仍然存在MySQL持久化责任，是PersistPending的成员

	RatingShardKeys
}

type RatingShardKeys struct {
	Shard          uint32
	CommandStream  string
	PersistPending string
	FailedStream   string
}

func (k RatingKeySpace) KeysForShard(shard uint32) (RatingShardKeys, error) {
	if shard >= k.commandShards {
		return RatingShardKeys{}, fmt.Errorf("rating shard out of range: %d", shard)
	}
	tag := fmt.Sprintf("r%d", shard)
	return RatingShardKeys{
		Shard:          shard,
		CommandStream:  fmt.Sprintf("rating:{%s}:commands", tag),
		PersistPending: fmt.Sprintf("rating:{%s}:persist-pending", tag),
		FailedStream:   fmt.Sprintf("rating:{%s}:commands:failed", tag),
	}, nil
}

func NewRatingKeySpace(commandShards int) (RatingKeySpace, error) {
	if commandShards <= 0 {
		return RatingKeySpace{}, ErrInvalidRatingCommandShards
	}
	return RatingKeySpace{commandShards: uint32(commandShards)}, nil
}

func (k RatingKeySpace) Shard(accountID, videoID uint) uint32 {
	return ratingHash(accountID, videoID) % k.commandShards
}

func (k RatingKeySpace) KeysFor(accountID, videoID uint) (RatingRedisKeys, error) {
	if accountID == 0 {
		return RatingRedisKeys{}, errors.New("rating account id must be greater than zero")
	}
	if videoID == 0 {
		return RatingRedisKeys{}, errors.New("rating video id must be greater than zero")
	}

	shard := k.Shard(accountID, videoID)
	tag := fmt.Sprintf("r%d", shard)

	ratingShardKeys, err := k.KeysForShard(shard)
	if err != nil {
		return RatingRedisKeys{}, err
	}

	return RatingRedisKeys{
		RatingShardKeys: ratingShardKeys,
		State:           fmt.Sprintf("rating:{%s}:state:%d:%d", tag, accountID, videoID),
		PendingMember:   fmt.Sprintf("%d:%d", accountID, videoID),
	}, nil
}

// ratingHash 计算 accountID,videoID 对应的hash
func ratingHash(accountID, videoID uint) uint32 {
	var buf [16]byte

	// 大端存储，将accountID 和 videoID 拼接在一起
	binary.BigEndian.PutUint64(buf[0:8], uint64(accountID))
	binary.BigEndian.PutUint64(buf[8:16], uint64(videoID))

	return crc32.ChecksumIEEE(buf[:])
}

func RatingCommandEventID(accountID, videoID uint, version int64) string {
	return fmt.Sprintf("rating:%d:%d:%d", accountID, videoID, version)
}
