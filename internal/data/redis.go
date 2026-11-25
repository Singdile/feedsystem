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
