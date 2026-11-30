package main

import (
	"context"
	"feedsystem/internal/config"
	"feedsystem/internal/data"
	"feedsystem/internal/repository/video"
	"feedsystem/internal/worker"
	"fmt"
	"log"
	"os"
	"sync"
	"time"

	"gorm.io/gorm"
)

const (
	ratingReadCount       int64 = 100
	ratingBlock                 = 2 * time.Second
	ratingClaimBatch      int64 = 100
	ratingClaimInterval         = 5 * time.Second
	ratingMaxDeliveries   int64 = 10
	ratingPersistTimeout        = 5 * time.Second
	ratingFinalizeTimeout       = 3 * time.Second
)

func ratingConsumerName() (string, error) {
	host, err := os.Hostname()
	if err != nil {
		return "", err
	}

	return fmt.Sprintf("%s-%d", host, os.Getpid()), nil
}

func initRatingStreamWorker(
	ctx context.Context,
	wg *sync.WaitGroup,
	db *gorm.DB,
	rdb *data.RedisClient,
) error {
	ratingCfg := config.Conf.RatingConfig

	keySpace, err := video.NewRatingKeySpace(ratingCfg.CommandShards)
	if err != nil {
		return fmt.Errorf("init rating keyspace: %w", err)
	}

	persistence, err := video.NewRatingCommandPersistence(db, rdb)
	if err != nil {
		return fmt.Errorf("init rating persistence: %w", err)
	}

	finalizer, err := video.NewRatingCommandFinalizer(
		rdb,
		keySpace,
		ratingCfg.ConsumerGroup,
		config.Conf.RatingConfig.StateTTL,
	)
	if err != nil {
		return fmt.Errorf("init rating finalizer: %w", err)
	}

	source, err := video.NewRatingStreamSource(
		rdb,
		keySpace,
		ratingCfg.ConsumerGroup,
	)
	if err != nil {
		return fmt.Errorf("init rating stream source: %w", err)
	}

	repairer, err := video.NewRatingStreamRepairer(rdb, keySpace, ratingCfg.PersistSLA, ratingCfg.StateTTL)
	if err != nil {
		return fmt.Errorf("init rating repairer: %w", err)
	}

	consumerName, err := ratingConsumerName()
	if err != nil {
		return fmt.Errorf("init rating consumer name: %w", err)
	}

	ratingWorker, err := worker.NewRatingStreamWorker(
		source,
		persistence,
		finalizer,
		repairer,
		worker.RatingStreamWorkerConfig{
			Shards:        ratingCfg.CommandShards,
			ConsumerGroup: ratingCfg.ConsumerGroup,
			ConsumerName:  consumerName,

			ReadCount: ratingReadCount,
			Block:     ratingBlock,

			ClaimIdle:     ratingCfg.ClaimIdle,
			ClaimBatch:    ratingClaimBatch,
			ClaimInterval: ratingClaimInterval,
			MaxDeliveries: ratingMaxDeliveries,

			PersistTimeout:  ratingPersistTimeout,
			FinalizeTimeout: ratingFinalizeTimeout,

			RepairInterval:  ratingCfg.RepairInterval,
			RepairBatchSize: int64(ratingCfg.RepairBatchSize),
		},
	)
	if err != nil {
		return fmt.Errorf("init rating stream worker: %w", err)
	}

	wg.Go(func() {
		if err := ratingWorker.Run(ctx); err != nil {
			// 跳过 defer 是预期行为：由 systemd 重启整个进程。
			log.Fatalf("rating stream worker stopped: %v", err)
		}
	})

	log.Printf(
		"rating stream worker started: shards=%d group=%s consumer=%s",
		ratingCfg.CommandShards,
		ratingCfg.ConsumerGroup,
		consumerName,
	)

	return nil
}
