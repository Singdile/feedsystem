package data

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"feedsystem/internal/config"
	"feedsystem/internal/model/feed"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	getAccessByID  = "account:%d"
	getRefreshByID = "account:%d:refresh"
	getIDByRefresh = "refresh:%s"
)

type RedisClient struct {
	rdb *redis.Client
}

func NewRedis(config config.RedisConfig) (*RedisClient, error) {
	rdb := redis.NewClient(&redis.Options{
		Addr:     fmt.Sprintf("%s:%d", config.Host, config.Port),
		Password: config.Password,
		DB:       config.DB,
	})

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		rdb.Close()
		return nil, err
	}

	return &RedisClient{
		rdb: rdb,
	}, nil
}

func (c *RedisClient) Close() error {
	if c == nil || c.rdb == nil {
		return nil
	}

	return c.rdb.Close()
}

func (c *RedisClient) Key(format string, a ...any) string {
	return fmt.Sprintf(format, a...)
}

func (c *RedisClient) GetAccessByID(ctx context.Context, id uint) (string, error) {
	return c.rdb.Get(ctx, fmt.Sprintf(getAccessByID, id)).Result()
}

func (c *RedisClient) GetRefreshByID(ctx context.Context, id uint) (string, error) {
	return c.rdb.Get(ctx, fmt.Sprintf(getRefreshByID, id)).Result()
}

func (c *RedisClient) GetIDByRefresh(ctx context.Context, refreshtoken string) (string, error) {
	return c.rdb.Get(ctx, fmt.Sprintf(getIDByRefresh, refreshtoken)).Result()
}

func (c *RedisClient) Get(ctx context.Context, key string) (string, error) {
	return c.rdb.Get(ctx, key).Result()
}

func (c *RedisClient) Set(ctx context.Context, key string, val any, ttl time.Duration) (string, error) {
	return c.rdb.Set(ctx, key, val, ttl).Result()
}

func (c *RedisClient) Del(ctx context.Context, key string) error {
	_, err := c.rdb.Del(ctx, key).Result()
	return err
}

// ZRevRangeByScore 返回 zset 中 score <= maxScore 的元素，按 score 从大到小排序，返回 limit 个
func (c *RedisClient) ZRevRangeByScore(ctx context.Context, key string, maxScore float64, maxID uint, limit int) ([]feed.ZMember, error) {
	max := "+inf"
	if maxScore > 0 {
		max = strconv.FormatFloat(maxScore, 'f', -1, 64)
	}

	res, err := c.rdb.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{
		Key:     key,
		Start:   max,
		Stop:    "-inf",
		ByScore: true, // 按score排序
		ByLex:   false,
		Rev:     true, //从大到小遍历
		Offset:  0,
		Count:   int64(limit * 2), //冗余拿取
	}).Result()

	if err != nil {
		return nil, err
	}

	// 二次过滤
	out := make([]feed.ZMember, 0, len(res))

	for _, m := range res {
		score := m.Score
		member, ok := m.Member.(string)
		if !ok {
			member = fmt.Sprintf("%v", m.Member)
		}

		// 再次筛选，去除比游标位置更新的(score更大的，videoID更大的)
		id, _ := strconv.ParseUint(member, 10, 64)
		if maxScore > 0 && (score == maxScore || (maxID > 0 && uint(id) >= maxID)) {
			continue
		}
		out = append(out, feed.ZMember{
			Score:  score,
			Member: member,
		})

		if len(out) >= limit {
			break
		}
	}

	return out, nil
}

// ZAdd 向 zset 写入一个 (score, member)
func (c *RedisClient) ZAdd(ctx context.Context, key string, member feed.ZMember) error {
	_, err := c.rdb.ZAdd(ctx, key, redis.Z{
		Score:  member.Score,
		Member: member.Member,
	}).Result()
	return err
}

func (c *RedisClient) ZAddBatch(ctx context.Context, key string, members []feed.ZMember) error {
	if len(members) == 0 {
		return nil
	}

	vals := make([]redis.Z, 0, len(members))

	for _, m := range members {
		vals = append(vals, redis.Z{
			Score:  m.Score,
			Member: m.Member,
		})
	}

	return c.rdb.ZAdd(ctx, key, vals...).Err()
}

// ZRangeWithScores 返回排名区间 [start, stop] 的元素及分数
func (c *RedisClient) ZRangeWithScores(ctx context.Context, key string, start, stop int64) ([]feed.ZMember, error) {
	// 使用 ZRangeArgsWithScores 获取指定范围的元素及分数
	res, err := c.rdb.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{
		Key:     key,
		Start:   strconv.FormatInt(start, 10),
		Stop:    strconv.FormatInt(stop, 10),
		ByScore: false,
		ByLex:   false,
		Rev:     false,
	}).Result()
	if err != nil {
		return nil, err
	}

	// 将结果转换为 []feed.ZMember
	out := make([]feed.ZMember, 0, len(res))
	for _, m := range res {
		score := m.Score
		member, ok := m.Member.(string)
		if !ok {
			member = fmt.Sprintf("%v", m.Member)
		}
		out = append(out, feed.ZMember{
			Score:  score,
			Member: member,
		})
	}

	return out, nil
}

// ZRemRangeByRank 按排名区间删除元素，用于时间线裁剪（保留最近 N 条）
func (c *RedisClient) ZRemRangeByRank(ctx context.Context, key string, start, stop int64) error {
	return c.rdb.ZRemRangeByRank(ctx, key, start, stop).Err()
}

// ZRem 从ZSet中删除指定member
func (c *RedisClient) ZRem(ctx context.Context, key string, member string) error {
	return c.rdb.ZRem(ctx, key, member).Err()
}

func (c *RedisClient) Expire(ctx context.Context, key string, expire time.Duration) error {
	_, err := c.rdb.Expire(ctx, key, expire).Result()
	return err
}

func (c *RedisClient) ZIncrBy(ctx context.Context, key, member string, delta float64) error {
	return c.rdb.ZIncrBy(ctx, key, delta, member).Err()
}

func (c *RedisClient) ZUnionStore(ctx context.Context, dest string, keys []string, aggregate string) error {
	_, err := c.rdb.ZUnionStore(ctx, dest, &redis.ZStore{Keys: keys, Aggregate: aggregate}).Result()
	return err
}

// MGet 批量读取多个key的元素
func (c *RedisClient) MGet(ctx context.Context, keys ...string) ([]any, error) {
	return c.rdb.MGet(ctx, keys...).Result()
}

// GetBytes 读取 key 的字节内容
func (c *RedisClient) GetBytes(ctx context.Context, key string) ([]byte, error) {
	return c.rdb.Get(ctx, key).Bytes()
}

// SetBytes 写入字节内容（带TTL）
func (c *RedisClient) SetBytes(ctx context.Context, key string, bytes []byte, ttl time.Duration) error {
	return c.rdb.Set(ctx, key, bytes, ttl).Err()
}

// Lock 分布式锁： SETNX + token，释放时校验 token 防误删他人锁
// SET key val NX EX 30;  set 操作。 NX 表示仅当key不存在的时候成功。 EX 设置过期时间
func (c *RedisClient) Lock(ctx context.Context, key string, ttl time.Duration) (string, bool, error) {
	token := randHex(16)
	ok, err := c.rdb.SetNX(ctx, key, token, ttl).Result()
	return token, ok, err
}

// 首先Get 获取KEY 对应的 Val
// 判断VAL 和传入的 参数是否一致。如一致，可以删除；不一致，直接返回
var unlockScript = redis.NewScript(
	`
if redis.call("GET",KEYS[1]) == ARGV[1] then
 return redis.call("DEL",KEYS[1])
else
 return 0
end
`)

// Unlock 解开分布式锁，释放属于自己的key
func (c *RedisClient) Unlock(ctx context.Context, key string, token string) error {
	_, err := unlockScript.Run(ctx, c.rdb, []string{key}, token).Result()
	return err
}

// randHex 生成随机的会话号,n表示多少个字节，返回对应的16进制字符串。一个字节可以表达2个16进制数，所以就是返回2*n位16进制数
func randHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}

func IsMiss(err error) bool {
	return errors.Is(err, redis.Nil)
}

// ZRevRange 按排名区间 [start, stop] 返回 member（score 降序）
func (c *RedisClient) ZRevRange(ctx context.Context, key string, start, stop int64) ([]feed.ZMember, error) {
	res, err := c.rdb.ZRangeArgsWithScores(ctx, redis.ZRangeArgs{
		Key: key, Start: strconv.FormatInt(start, 10), Stop: strconv.FormatInt(stop, 10),
		ByScore: false, ByLex: false, Rev: true,
	}).Result()
	if err != nil {
		return nil, err
	}
	// 转 []feed.ZMember（同 ZRangeWithScores 的转换逻辑）
	// 将结果转换为 []feed.ZMember
	out := make([]feed.ZMember, 0, len(res))
	for _, m := range res {
		score := m.Score
		member, ok := m.Member.(string)
		if !ok {
			member = fmt.Sprintf("%v", m.Member)
		}
		out = append(out, feed.ZMember{
			Score:  score,
			Member: member,
		})
	}

	return out, nil
}

func (c *RedisClient) Exists(ctx context.Context, key string) (bool, error) {
	n, err := c.rdb.Exists(ctx, key).Result()
	if err != nil {
		return false, err
	}

	return n > 0, nil
}

// IncrementWithExpire 原子自增 key，首次设置 TTL（限流固定窗口）
func (c *RedisClient) IncrementWithExpire(ctx context.Context, key string, window time.Duration) (int64, error) {
	script := redis.NewScript(`
		local c = redis.call('INCR', KEYS[1])
		if c == 1 then
			redis.call('EXPIRE', KEYS[1], ARGV[1])
		end
		return c`)
	n, err := script.Run(ctx, c.rdb, []string{key}, int64(window.Seconds())).Int64()
	return n, err
}

// SAdd 向集合添加成员
func (c *RedisClient) SAdd(ctx context.Context, key string, members ...any) error {
	return c.rdb.SAdd(ctx, key, members...).Err()
}

// SRem 从集合中移除成员
func (c *RedisClient) SRem(ctx context.Context, key string, members ...any) error {
	return c.rdb.SRem(ctx, key, members...).Err()
}

// SMIsMember 判断成员是否在集合中
func (c *RedisClient) SMIsMember(ctx context.Context, key string, members ...any) ([]bool, error) {
	res, err := c.rdb.SMIsMember(ctx, key, members...).Result()
	return res, err
}

// Incr 计数器加一
func (c *RedisClient) Incr(ctx context.Context, key string) (int64, error) {
	return c.rdb.Incr(ctx, key).Result()
}

// DecrNotNegative 计数器减一，但是不会减到负数
func (c *RedisClient) DecrNotNegative(ctx context.Context, key string) (int64, error) {
	script := redis.NewScript(`
local n = redis.call('DECR',KEYS[1])
if n < 0 then
redis.call('SET',KEYS[1],0)
return 0
end

return n
`)
	return script.Run(ctx, c.rdb, []string{key}).Int64()
}

// ZAddFanout 将同一视频扇出写入多个用户的关注流 ZSET
func (c *RedisClient) ZAddFanout(ctx context.Context, member feed.ZMember, fanIDs []uint) error {
	if len(fanIDs) == 0 {
		return nil
	}

	pipe := c.rdb.Pipeline()

	for _, fid := range fanIDs {
		key := fmt.Sprintf("feed:following:%d", fid)
		pipe.ZAdd(ctx, key, redis.Z{Score: member.Score, Member: member.Member})
	}

	_, err := pipe.Exec(ctx)
	return err
}

// IncrFrom 原子地保证返回值严格递增且不小于 seed
// 当 key 不存在或者当前值小于 seed 时，先把计数器抬到 seed，再 INCR
func (c *RedisClient) IncrFrom(ctx context.Context, key string, seed int64, ttl time.Duration) (int64, error) {
	script := redis.NewScript(`
local cur = redis.call('GET', KEYS[1])
if (not cur) or (tonumber(cur) < tonumber(ARGV[1])) then
redis.call('SET',KEYS[1],ARGV[1])
end
local v = redis.call('INCR',KEYS[1])
redis.call('PEXPIRE',KEYS[1],ARGV[2])
return v
`)

	return script.Run(ctx, c.rdb, []string{key}, seed, ttl.Milliseconds()).Int64()
}

// SetNX set if not exists
func (c *RedisClient) SetNX(ctx context.Context, key string, val any, ttl time.Duration) (bool, error) {
	return c.rdb.SetNX(ctx, key, val, ttl).Result()
}

func (c *RedisClient) RunScript(ctx context.Context, script *redis.Script, keys []string, args ...any) (any, error) {
	return script.Run(ctx, c.rdb, keys, args...).Result()
}

// XGroupCreateMkStream 创建消费组；Stream 不存在时一并创建。
//
// 原始命令：
//
//	XGROUP CREATE <stream> <group> <start> MKSTREAM
//
// start:
//   - "0" : 从 Stream 头部开始消费，会处理历史命令；
//   - "$" : 只消费创建消费组之后的新命令。
//
// 消费组已存在时 Redis 返回 BUSYGROUP 错误，调用方通常应视为幂等成功。
func (c *RedisClient) XGroupCreateMkStream(
	ctx context.Context,
	stream, group, start string,
) error {
	return c.rdb.XGroupCreateMkStream(ctx, stream, group, start).Err()
}

// XReadGroup 从消费组读取“从未投递给任何消费者”的新消息。
//
// 原始命令：
//
//	XREADGROUP GROUP <group> <consumer>
//	  [COUNT <count>]
//	  [BLOCK <milliseconds>]
//	  STREAMS <stream> >
//
// 说明：
//   - ">" 表示只读取新消息；
//   - 已投递但未 ACK 的旧消息不会在这里返回，需要用 XAutoClaim 认领；
//   - Block >= 0 时发送 BLOCK，Block == 0 表示永久阻塞；
//     Block < 0 时不带 BLOCK，立即返回；
//   - 阻塞超时返回 redis.Nil，调用方应视为“本轮没有消息”。
func (c *RedisClient) XReadGroup(
	ctx context.Context,
	args *redis.XReadGroupArgs,
) ([]redis.XStream, error) {
	return c.rdb.XReadGroup(ctx, args).Result()
}

// XAutoClaim 认领空闲超过 minIdle 的 Pending 消息。
//
// 原始命令：
//
//	XAUTOCLAIM <stream> <group> <consumer>
//	  <min-idle-time> <start>
//	  [COUNT <count>]
//
// 返回：
//   - messages: 被认领的消息；
//   - next: 下一次扫描的起始 ID；
//     当 next == "0-0" 时表示本轮扫描结束。
//
// 典型用途：
//   - 消费者崩溃后遗留的 PEL 消息；
//   - 消费者卡住、滚动发布后旧 consumer 未处理完的消息。
func (c *RedisClient) XAutoClaim(
	ctx context.Context,
	args *redis.XAutoClaimArgs,
) ([]redis.XMessage, string, error) {
	return c.rdb.XAutoClaim(ctx, args).Result()
}

// XAck 确认消息，将其从消费组的 Pending Entries List 中移除。
//
// 原始命令：
//
//	XACK <stream> <group> <id> [id ...]
//
// 返回成功确认的条数：
//   - ID 不存在、已被确认或不属于该消费组时，不计入返回值；
//   - 因此返回值可能小于传入的 ID 数量。
//
// 注意：
// 正常落库路径不要单独调用 XAck。
// 应使用 ratingCommandFinalizer.Finalize，
// 它会在同一个 Lua 中完成：
//   - persisted_version 前进；
//   - persist-pending 清理；
//   - XACK。
//
// 否则容易出现“已 ACK 但 persisted_version 未更新”的不一致状态。
func (c *RedisClient) XAck(
	ctx context.Context,
	stream, group string,
	ids ...string,
) (int64, error) {
	return c.rdb.XAck(ctx, stream, group, ids...).Result()
}

// XAdd 向 Stream 追加一条消息。
//
// 原始命令：
//
//	XADD <stream>
//	  [NOMKSTREAM]
//	  [MAXLEN ... | MINID ...]
//	  <* | id>
//	  <field> <value> ...
//
// 说明：
//   - args.ID 为空时，Redis 使用 "*" 自动生成递增 ID；
//   - 返回值是新消息的 Stream ID；
//   - 本封装主要使用 Stream、ID、Values 三个字段，
//     未暴露裁剪、幂等生产等高级参数。
func (c *RedisClient) XAdd(
	ctx context.Context,
	args *redis.XAddArgs,
) (string, error) {
	return c.rdb.XAdd(ctx, args).Result()
}

// XPendingExt 查询消费组 Pending 列表的详细信息。
//
// 原始命令：
//
//	XPENDING <stream> <group>
//	  [IDLE <min-idle-time>]
//	  <start> <end> <count>
//	  [consumer]
//
// 返回的每项包含：
//   - ID
//   - Consumer
//   - Idle
//   - RetryCount（被投递/认领的次数）
//
// 典型用途：
//   - 查某条消息的 DeliveryCount，判断是否超过 poison 阈值；
//   - 监控最老 Pending 的年龄；
//   - 排查消费者卡住或反复失败。
//
// 注意：
//   - Start/End 是包含边界的 ID；
//   - Count 是必填参数；
//   - 查单条消息时使用 Start == End == id，Count = 1。
func (c *RedisClient) XPendingExt(
	ctx context.Context,
	args *redis.XPendingExtArgs,
) ([]redis.XPendingExt, error) {
	return c.rdb.XPendingExt(ctx, args).Result()
}

// HGetAll 读取整个 Hash；key 不存在时返回空 map。
func (c *RedisClient) HGetAll(ctx context.Context, key string) (map[string]string, error) {
	return c.rdb.HGetAll(ctx, key).Result()
}

// HMGetFields 批量读取多个 Hash 的指定字段，一次 pipeline 完成。
// 返回与 keys 等长的二维数组；key 不存在时对应元素为 nil 值 slice。
func (c *RedisClient) HMGetFields(
	ctx context.Context,
	keys []string,
	fields ...string,
) ([][]any, error) {
	if len(keys) == 0 {
		return nil, nil
	}

	pipe := c.rdb.Pipeline()
	cmds := make([]*redis.SliceCmd, len(keys))
	for i, key := range keys {
		cmds[i] = pipe.HMGet(ctx, key, fields...)
	}

	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}

	results := make([][]any, len(keys))
	for i, cmd := range cmds {
		results[i] = cmd.Val()
	}
	return results, nil
}
