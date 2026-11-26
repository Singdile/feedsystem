package video

import (
	"context"
	"errors"
	"feedsystem/internal/data"
	"feedsystem/internal/model/video"
	"fmt"
	"maps"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// 把 Redis Stream 的底层操作收敛成 Worker 可用的 5 个动作
type RatingStreamSource interface {
	EnsureGroup(ctx context.Context, shard uint32) error
	Read(ctx context.Context, shard uint32, consumer string, count int64, block time.Duration) ([]RatingStreamMessage, error)
	Claim(ctx context.Context, shard uint32, consumer string, minIdle time.Duration, start string, count int64) ([]RatingStreamMessage, string, error)
	MoveToFailed(ctx context.Context, shard uint32, msg RatingStreamMessage, reason string) error
	DeliveryCount(ctx context.Context, shard uint32, id string) (int64, error)
}

type RatingStreamMessage struct {
	ID       string              // Redis Stream Entry ID，例如 "1795...-0"
	Values   map[string]any      // 原始字段，用于 failed Stream
	Command  video.RatingCommand // 解析成功后的领域对象
	ParseErr error               // 解析失败时保留，供 MoveToFailed 使用
}

type ratingStreamSource struct {
	cache    *data.RedisClient
	keySpace RatingKeySpace
	group    string
}

func NewRatingStreamSource(cache *data.RedisClient, keySpace RatingKeySpace, group string) (*ratingStreamSource, error) {
	if cache == nil {
		return nil, errors.New("redis not ready")
	}
	if keySpace.commandShards == 0 {
		return nil, ErrInvalidRatingCommandShards
	}
	group = strings.TrimSpace(group)
	if group == "" {
		return nil, errors.New("consumer group empty")
	}
	return &ratingStreamSource{cache: cache, keySpace: keySpace, group: group}, nil
}

// 创建 stream 以及 消费组
func (s *ratingStreamSource) EnsureGroup(ctx context.Context, shard uint32) error {
	keys, err := s.keySpace.KeysForShard(shard)
	if err != nil {
		return err
	}

	// 幂等创建 stream 以及对应的 消费组
	err = s.cache.XGroupCreateMkStream(ctx, keys.CommandStream, s.group, "0")
	if err != nil && strings.Contains(err.Error(), "BUSYGROUP") { //已经有了
		return nil
	}

	return err
}

// 读 stream 信息
func (s *ratingStreamSource) Read(ctx context.Context, shard uint32, consumer string, count int64, block time.Duration) ([]RatingStreamMessage, error) {
	keys, err := s.keySpace.KeysForShard(shard)
	if err != nil {
		return nil, err
	}

	streams, err := s.cache.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group:    s.group,
		Streams:  []string{keys.CommandStream, ">"}, //">" 表示只读取新信息
		Consumer: consumer,
		Count:    count,
		Block:    block,
	})

	if errors.Is(err, redis.Nil) { //为空
		return nil, nil
	}

	if err != nil {
		return nil, err
	}

	var out []RatingStreamMessage

	for _, stream := range streams {
		out = append(out, parseRatingStreamMessages(stream.Messages)...)
	}

	return out, nil
}

func parseRatingStreamMessages(msgs []redis.XMessage) []RatingStreamMessage {
	out := make([]RatingStreamMessage, 0, len(msgs))
	for _, msg := range msgs {
		out = append(out, parseRatingStreamMessage(msg))
	}
	return out
}

func parseRatingStreamMessage(msg redis.XMessage) RatingStreamMessage {
	out := RatingStreamMessage{
		ID:     msg.ID,
		Values: msg.Values,
	}
	cmd, err := parseRatingCommand(msg.Values)
	out.Command = cmd
	out.ParseErr = err
	return out
}

func parseRatingCommand(values map[string]any) (video.RatingCommand, error) {
	accountID, err := parseUint(values, "account_id")
	if err != nil || accountID == 0 {
		return video.RatingCommand{}, fmt.Errorf("invalid account_id")
	}

	videoID, err := parseUint(values, "video_id")
	if err != nil || videoID == 0 {
		return video.RatingCommand{}, fmt.Errorf("invalid video_id")
	}

	version, err := parseInt64(values, "version")
	if err != nil || version <= 0 {
		return video.RatingCommand{}, fmt.Errorf("invalid version")
	}

	status, err := parseInt8(values, "status")
	if err != nil {
		return video.RatingCommand{}, fmt.Errorf("invalid status")
	}
	switch status {
	case video.StatusLike, video.StatusDislike, video.StatusNone:
	default:
		return video.RatingCommand{}, fmt.Errorf("invalid status: %d", status)
	}

	occurredAtMillis, err := parseInt64(values, "occurred_at")
	if err != nil || occurredAtMillis <= 0 {
		return video.RatingCommand{}, fmt.Errorf("invalid occurred_at")
	}

	eventID, _ := values["event_id"].(string)
	if eventID == "" {
		return video.RatingCommand{}, fmt.Errorf("empty event_id")
	}
	return video.RatingCommand{
		EventID:    eventID,
		AccountID:  accountID,
		VideoID:    videoID,
		Status:     status,
		Version:    version,
		OccurredAt: time.UnixMilli(occurredAtMillis),
	}, nil
}
func parseUint(values map[string]any, key string) (uint, error) {
	s, ok := values[key].(string)
	if !ok {
		return 0, fmt.Errorf("%s is not a string", key)
	}
	v, err := strconv.ParseUint(s, 10, 64)
	return uint(v), err
}

func parseInt64(values map[string]any, key string) (int64, error) {
	s, ok := values[key].(string)
	if !ok {
		return 0, fmt.Errorf("%s is not a string", key)
	}
	return strconv.ParseInt(s, 10, 64)
}

func parseInt8(values map[string]any, key string) (int8, error) {
	v, err := parseInt64(values, key)
	if err != nil {
		return 0, err
	}

	if v < math.MinInt8 || v > math.MaxInt8 {
		return 0, fmt.Errorf("%s out of int8 range: %d", key, v)
	}
	return int8(v), err
}

// 接管别人没处理完的 pending 消息
// 从消费组的PEL 里面找出空闲时间超过 minIdle 的消息，把所有权交给当前的 consumer，并返回这些消息
func (s *ratingStreamSource) Claim(ctx context.Context, shard uint32, consumer string, minIdle time.Duration, start string, count int64) ([]RatingStreamMessage, string, error) {
	keys, err := s.keySpace.KeysForShard(shard)
	if err != nil {
		return nil, "0-0", err
	}

	msgs, next, err := s.cache.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   keys.CommandStream,
		Group:    s.group,
		Consumer: consumer,
		MinIdle:  minIdle,
		Start:    start,
		Count:    count,
	})

	if err != nil {
		return nil, "0-0", err
	}

	return parseRatingStreamMessages(msgs), next, nil
}

// 把一条永久失败、无法重试成功的消息，从主 stream 移动到 failed stream，然后ACK 主stream中的消息
// 这里非原子操作，所以可能会出现failed stream 添加成功，但是没有堆主stream ACK的，但是没关系，允许failed stream 里面的信息重复
func (s *ratingStreamSource) MoveToFailed(ctx context.Context, shard uint32, msg RatingStreamMessage, reason string) error {
	keys, err := s.keySpace.KeysForShard(shard)
	if err != nil {
		return err
	}

	values := make(map[string]any, len(msg.Values)+3)
	maps.Copy(values, msg.Values)

	values["source_stream_id"] = msg.ID
	values["error"] = reason
	values["failed_at"] = time.Now().UnixMilli()

	if _, err := s.cache.XAdd(ctx, &redis.XAddArgs{
		Stream: keys.FailedStream,
		Values: values,
	}); err != nil {
		return err
	}

	// 先写到 failed 成功之后，再ACK
	_, err = s.cache.XAck(ctx, keys.CommandStream, s.group, msg.ID)
	return err
}

// 查看某一个在pel里面的信息被重复认领了多少次
func (s *ratingStreamSource) DeliveryCount(ctx context.Context, shard uint32, id string) (int64, error) {
	keys, err := s.keySpace.KeysForShard(shard)
	if err != nil {
		return 0, err
	}

	pending, err := s.cache.XPendingExt(ctx, &redis.XPendingExtArgs{Stream: keys.CommandStream, Group: s.group, Start: id, End: id, Count: 1})
	if err != nil {
		return 0, err
	}

	if len(pending) == 0 {
		return 0, nil
	}

	return pending[0].RetryCount, nil
}
