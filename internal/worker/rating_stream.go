package worker

import (
	"context"
	"errors"
	videomodel "feedsystem/internal/model/video"
	"feedsystem/internal/repository/video"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"
)

type ratingStreamSource interface {
	EnsureGroup(ctx context.Context, shard uint32) error
	Read(ctx context.Context, shard uint32, consumer string, count int64, block time.Duration) ([]video.RatingStreamMessage, error)
	Claim(ctx context.Context, shard uint32, consumer string, minIdle time.Duration, start string, count int64) ([]video.RatingStreamMessage, string, error)
	MoveToFailed(ctx context.Context, shard uint32, msg video.RatingStreamMessage, reason string) error
	DeliveryCount(ctx context.Context, shard uint32, id string) (int64, error)
}

type ratingPersistence interface {
	Persist(ctx context.Context, cmd videomodel.RatingCommand) (videomodel.RatingPersisted, error)
}

type ratingFinalizer interface {
	Finalize(ctx context.Context, accountID, videoID uint, persistedVersion int64, streamID string) (video.RatingFinalizeResult, error)
}

type ratingRepairer interface {
	RepairBatch(ctx context.Context, limit int64) (int, error)
}

type RatingStreamWorkerConfig struct {
	Shards        int    // 所在分片
	ConsumerGroup string // 所在消费组
	ConsumerName  string // 消费者名称

	ReadCount int64         // 每次处理的信息的数量
	Block     time.Duration //如果没有新消息，最多阻塞等待多久

	ClaimIdle     time.Duration // 空闲超过该时间的 pending 消息才允许被认领
	ClaimBatch    int64         // 每次 XAUTOCLAIM 最多认领多少条
	ClaimInterval time.Duration // 一轮 PEL 扫描结束后的等待时间
	MaxDeliveries int64         // 一条消息最多被认领多少次

	PersistTimeout  time.Duration // 单条命令写 DB 的超时时间
	FinalizeTimeout time.Duration // 单条命令写 redis 确认的超时时间

	RepairInterval  time.Duration // 扫描 persist-pending ZSET 的间隔，用于补发 State 更新但是 XADD 失败的命令
	RepairBatchSize int64         // 每次 repair 最多处理多少个 pending member
}

func (c RatingStreamWorkerConfig) Validate() error {
	if c.Shards <= 0 {
		return errors.New("rating worker shards must be greater than zero")
	}
	if strings.TrimSpace(c.ConsumerGroup) == "" {
		return errors.New("rating worker consumer group cannot be empty")
	}
	if strings.TrimSpace(c.ConsumerName) == "" {
		return errors.New("rating worker consumer name cannot be empty")
	}
	if c.ReadCount <= 0 {
		return errors.New("rating worker read count must be greater than zero")
	}
	if c.Block <= 0 {
		return errors.New("rating worker block must be greater than zero")
	}
	if c.ClaimBatch <= 0 {
		return errors.New("rating worker claim batch must be greater than zero")
	}
	if c.ClaimInterval <= 0 {
		return errors.New("rating worker claim interval must be greater than zero")
	}
	if c.MaxDeliveries <= 0 {
		return errors.New("rating worker max deliveries must be greater than zero")
	}
	if c.PersistTimeout <= 0 || c.FinalizeTimeout <= 0 {
		return errors.New("rating worker timeouts must be greater than zero")
	}
	if c.ClaimIdle <= c.PersistTimeout+c.FinalizeTimeout {
		return errors.New("rating worker claim idle must exceed persist+finalize timeout")
	}
	if c.RepairInterval <= 0 {
		return errors.New("rating worker repair interval must be greater than zero")
	}
	if c.RepairBatchSize <= 0 {
		return errors.New("rating worker repair batch size must be greater than zero")
	}
	return nil
}

type ratingStreamWorker struct {
	source      ratingStreamSource
	persistence ratingPersistence
	finalizer   ratingFinalizer
	repairer    ratingRepairer

	cfg RatingStreamWorkerConfig

	wg sync.WaitGroup
}

func NewRatingStreamWorker(
	source ratingStreamSource,
	persistence ratingPersistence,
	finalizer ratingFinalizer,
	repairer ratingRepairer,
	cfg RatingStreamWorkerConfig,
) (*ratingStreamWorker, error) {
	if source == nil || persistence == nil || finalizer == nil {
		return nil, errors.New("rating worker dependencies not ready")
	}
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &ratingStreamWorker{
		source:      source,
		persistence: persistence,
		finalizer:   finalizer,
		repairer:    repairer,
		cfg:         cfg,
	}, nil
}

// 启动所有 shard 的消费循环，并一致运行到进程退出
func (w *ratingStreamWorker) Run(ctx context.Context) error {
	// 1. 先确保所有 shard 的消费组
	for shard := 0; shard < w.cfg.Shards; shard++ {
		if err := w.source.EnsureGroup(ctx, uint32(shard)); err != nil {
			return fmt.Errorf("ensure rating group shard=%d: %w", shard, err)
		}
	}

	// 2. 全部成功后再启动 goroutine
	for shard := 0; shard < w.cfg.Shards; shard++ {
		s := uint32(shard)
		w.wg.Go(func() { w.readLoop(ctx, s) })
		w.wg.Go(func() { w.claimLoop(ctx, s) })
	}

	if w.repairer != nil {
		w.wg.Go(func() { w.repairLoop(ctx) })
	}
	<-ctx.Done()
	w.wg.Wait()
	return nil
}

func (w *ratingStreamWorker) readLoop(ctx context.Context, shard uint32) {
	for ctx.Err() == nil { // ctx 没有被关闭
		// 读取steam
		msgs, err := w.source.Read(ctx, shard, w.cfg.ConsumerName, w.cfg.ReadCount, w.cfg.Block)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("rating stream read shard = %d: %v", shard, err)
			sleepCtx(ctx, time.Second)
			continue
		}
		// 处理命令
		for _, msg := range msgs {
			w.handle(ctx, shard, msg)
		}
	}
}

func (w *ratingStreamWorker) claimLoop(ctx context.Context, shard uint32) {
	start := "0-0"

	for ctx.Err() == nil {
		msgs, next, err := w.source.Claim(ctx, shard, w.cfg.ConsumerName, w.cfg.ClaimIdle, start, w.cfg.ClaimBatch)

		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Printf("rating reclaim shard = %d: %v", shard, err)
			sleepCtx(ctx, time.Second)
			continue
		}

		for _, msg := range msgs {
			// 查看该消息被认领了多少次
			count, err := w.source.DeliveryCount(ctx, shard, msg.ID)

			if err != nil {
				if ctx.Err() != nil {
					return
				}
				log.Printf("rating delivery count shard=%d id=%s: %v", shard, msg.ID, err)
				continue
			}
			if count > w.cfg.MaxDeliveries { // 超过限制
				w.fail(ctx, shard, msg, "delivery limit exceeded")
				continue
			}

			w.handle(ctx, shard, msg)
		}

		if next == "0-0" { //处理完了
			start = "0-0"
			sleepCtx(ctx, w.cfg.ClaimInterval)
			continue
		}

		start = next
	}
}

func (w *ratingStreamWorker) handle(ctx context.Context, shard uint32, msg video.RatingStreamMessage) {
	// 解析失败->永久失败
	if msg.ParseErr != nil {
		w.fail(ctx, shard, msg, msg.ParseErr.Error())
		return
	}
	// 开始DB持久化
	persistCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.PersistTimeout)
	persisted, err := w.persistence.Persist(persistCtx, msg.Command)
	cancel()

	if err != nil {
		// command 不合法，或者视频根本不存在
		if errors.Is(err, video.ErrInvalidRatingCommand) || errors.Is(err, video.ErrRatingVideoNotFound) {
			w.fail(ctx, shard, msg, err.Error())
			return
		}

		log.Printf("rating persist transient error: %v", err)
		return
	}
	// 最后确认redis command
	finalizeCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.FinalizeTimeout)
	result, err := w.finalizer.Finalize(
		finalizeCtx,
		msg.Command.AccountID,
		msg.Command.VideoID,
		persisted.Version,
		msg.ID,
	)
	cancel()

	if err != nil {
		if errors.Is(err, video.ErrRatingFinalizeStateMissing) ||
			errors.Is(err, video.ErrRatingPersistedAhead) {
			log.Printf("rating finalize state anomaly: %v", err)
			return
		}

		log.Printf("rating finalize error: %v", err)
		return
	}

	log.Printf(
		"rating persisted account=%d video=%d version=%d acked=%v pending_removed=%v",
		msg.Command.AccountID,
		msg.Command.VideoID,
		result.PersistedVersion,
		result.Acked,
		result.PendingRemoved,
	)
}

func (w *ratingStreamWorker) fail(ctx context.Context, shard uint32, msg video.RatingStreamMessage, reason string) {
	// 失败，直接从源头移除这个消息
	failctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), w.cfg.FinalizeTimeout)
	defer cancel()

	if err := w.source.MoveToFailed(failctx, shard, msg, reason); err != nil {
		log.Printf("rating move to failed: %v", err)
	}
}

// 负责检查 state 没有发送到redis stream 的命令
func (w *ratingStreamWorker) repairLoop(ctx context.Context) {
	ticker := time.NewTicker(w.cfg.RepairInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			n, err := w.repairer.RepairBatch(ctx, w.cfg.RepairBatchSize)
			if err != nil {
				log.Printf("rating repair batch: %v", err)
				continue
			}

			if n > 0 {
				log.Printf("rating repair enqueued = %d", n)
			}
		}
	}
}
