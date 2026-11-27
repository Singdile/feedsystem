package worker

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	videomodel "feedsystem/internal/model/video"
	ratingrepo "feedsystem/internal/repository/video"

	"github.com/stretchr/testify/require"
)

// ---------- fakes ----------

type failedRatingMessage struct {
	shard  uint32
	msg    ratingrepo.RatingStreamMessage
	reason string
}

type fakeRatingStreamSource struct {
	mu sync.Mutex

	ensureCalls []uint32
	ensureErr   error

	readMsgs  []ratingrepo.RatingStreamMessage
	readErr   error
	onRead    func()
	readCalls int

	claimMsgs  []ratingrepo.RatingStreamMessage
	claimNext  string
	claimErr   error
	onClaim    func()
	claimCalls int

	deliveryCounts map[string]int64
	deliveryErr    error
	deliveryCalls  int

	failed    []failedRatingMessage
	failedErr error
}

func (s *fakeRatingStreamSource) EnsureGroup(_ context.Context, shard uint32) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.ensureCalls = append(s.ensureCalls, shard)
	return s.ensureErr
}

func (s *fakeRatingStreamSource) Read(
	_ context.Context,
	_ uint32,
	_ string,
	_ int64,
	_ time.Duration,
) ([]ratingrepo.RatingStreamMessage, error) {
	s.mu.Lock()
	s.readCalls++
	msgs := append([]ratingrepo.RatingStreamMessage(nil), s.readMsgs...)
	err := s.readErr
	hook := s.onRead
	s.mu.Unlock()

	if hook != nil {
		hook()
	}
	return msgs, err
}

func (s *fakeRatingStreamSource) Claim(
	_ context.Context,
	_ uint32,
	_ string,
	_ time.Duration,
	_ string,
	_ int64,
) ([]ratingrepo.RatingStreamMessage, string, error) {
	s.mu.Lock()
	s.claimCalls++
	msgs := append([]ratingrepo.RatingStreamMessage(nil), s.claimMsgs...)
	next := s.claimNext
	if next == "" {
		next = "0-0"
	}
	err := s.claimErr
	hook := s.onClaim
	s.mu.Unlock()

	if hook != nil {
		hook()
	}
	return msgs, next, err
}

func (s *fakeRatingStreamSource) MoveToFailed(
	_ context.Context,
	shard uint32,
	msg ratingrepo.RatingStreamMessage,
	reason string,
) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.failed = append(s.failed, failedRatingMessage{shard: shard, msg: msg, reason: reason})
	return s.failedErr
}

func (s *fakeRatingStreamSource) DeliveryCount(_ context.Context, _ uint32, id string) (int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deliveryCalls++
	if s.deliveryErr != nil {
		return 0, s.deliveryErr
	}
	if s.deliveryCounts == nil {
		return 1, nil
	}
	return s.deliveryCounts[id], nil
}

func (s *fakeRatingStreamSource) failedMessages() []failedRatingMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]failedRatingMessage(nil), s.failed...)
}

type fakeRatingPersistence struct {
	mu sync.Mutex

	calls  int
	cmd    videomodel.RatingCommand
	result videomodel.RatingPersisted
	err    error
}

func (p *fakeRatingPersistence) Persist(
	_ context.Context,
	cmd videomodel.RatingCommand,
) (videomodel.RatingPersisted, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls++
	p.cmd = cmd
	return p.result, p.err
}

func (p *fakeRatingPersistence) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

type fakeRatingFinalizer struct {
	mu sync.Mutex

	calls            int
	accountID        uint
	videoID          uint
	persistedVersion int64
	streamID         string
	result           ratingrepo.RatingFinalizeResult
	err              error
}

func (f *fakeRatingFinalizer) Finalize(
	_ context.Context,
	accountID, videoID uint,
	persistedVersion int64,
	streamID string,
) (ratingrepo.RatingFinalizeResult, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	f.accountID = accountID
	f.videoID = videoID
	f.persistedVersion = persistedVersion
	f.streamID = streamID
	return f.result, f.err
}

func (f *fakeRatingFinalizer) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

type fakeRatingRepairer struct {
	mu    sync.Mutex
	calls int
	on    func()
}

func (f *fakeRatingRepairer) RepairBatch(_ context.Context, _ int64) (int, error) {
	f.mu.Lock()
	f.calls++
	hook := f.on
	f.mu.Unlock()

	if hook != nil {
		hook()
	}
	return 1, nil
}

func (f *fakeRatingRepairer) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

// ---------- helpers ----------

func validRatingWorkerConfig() RatingStreamWorkerConfig {
	return RatingStreamWorkerConfig{
		Shards:          1,
		ConsumerGroup:   "rating-db-workers",
		ConsumerName:    "worker-test",
		ReadCount:       10,
		Block:           time.Millisecond,
		ClaimIdle:       60 * time.Second,
		ClaimBatch:      10,
		ClaimInterval:   time.Millisecond,
		MaxDeliveries:   10,
		PersistTimeout:  time.Second,
		FinalizeTimeout: time.Second,
		RepairInterval:  time.Second,
		RepairBatchSize: 10,
	}
}

func newTestRatingWorker(
	t *testing.T,
	source ratingStreamSource,
	persistence ratingPersistence,
	finalizer ratingFinalizer,
) *ratingStreamWorker {
	t.Helper()

	worker, err := NewRatingStreamWorker(
		source,
		persistence,
		finalizer,
		nil,
		validRatingWorkerConfig(),
	)
	require.NoError(t, err)
	return worker
}

func validRatingMessage() ratingrepo.RatingStreamMessage {
	return ratingrepo.RatingStreamMessage{
		ID: "1795-0",
		Command: videomodel.RatingCommand{
			EventID:   "rating:7:10:42",
			AccountID: 7,
			VideoID:   10,
			Status:    videomodel.StatusLike,
			Version:   42,
		},
	}
}

// ---------- constructor / config ----------

func TestRatingStreamWorkerConfigValidate(t *testing.T) {
	require.NoError(t, validRatingWorkerConfig().Validate())

	tests := []struct {
		name   string
		mutate func(*RatingStreamWorkerConfig)
	}{
		{name: "zero shards", mutate: func(c *RatingStreamWorkerConfig) { c.Shards = 0 }},
		{name: "empty consumer group", mutate: func(c *RatingStreamWorkerConfig) { c.ConsumerGroup = "  " }},
		{name: "empty consumer name", mutate: func(c *RatingStreamWorkerConfig) { c.ConsumerName = "  " }},
		{name: "zero read count", mutate: func(c *RatingStreamWorkerConfig) { c.ReadCount = 0 }},
		{name: "zero block", mutate: func(c *RatingStreamWorkerConfig) { c.Block = 0 }},
		{name: "zero claim batch", mutate: func(c *RatingStreamWorkerConfig) { c.ClaimBatch = 0 }},
		{name: "zero claim interval", mutate: func(c *RatingStreamWorkerConfig) { c.ClaimInterval = 0 }},
		{name: "zero max deliveries", mutate: func(c *RatingStreamWorkerConfig) { c.MaxDeliveries = 0 }},
		{name: "zero persist timeout", mutate: func(c *RatingStreamWorkerConfig) { c.PersistTimeout = 0 }},
		{name: "zero finalize timeout", mutate: func(c *RatingStreamWorkerConfig) { c.FinalizeTimeout = 0 }},
		{
			name: "claim idle too small",
			mutate: func(c *RatingStreamWorkerConfig) {
				c.ClaimIdle = c.PersistTimeout + c.FinalizeTimeout
			},
		},
		{name: "zero repair interval", mutate: func(c *RatingStreamWorkerConfig) { c.RepairInterval = 0 }},
		{name: "zero repair batch", mutate: func(c *RatingStreamWorkerConfig) { c.RepairBatchSize = 0 }},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validRatingWorkerConfig()
			tt.mutate(&cfg)
			require.Error(t, cfg.Validate())
		})
	}
}

func TestNewRatingStreamWorker(t *testing.T) {
	source := &fakeRatingStreamSource{}
	persistence := &fakeRatingPersistence{}
	finalizer := &fakeRatingFinalizer{}

	t.Run("rejects nil dependencies", func(t *testing.T) {
		_, err := NewRatingStreamWorker(nil, persistence, finalizer, nil, validRatingWorkerConfig())
		require.Error(t, err)

		_, err = NewRatingStreamWorker(source, nil, finalizer, nil, validRatingWorkerConfig())
		require.Error(t, err)

		_, err = NewRatingStreamWorker(source, persistence, nil, nil, validRatingWorkerConfig())
		require.Error(t, err)
	})

	t.Run("rejects invalid config", func(t *testing.T) {
		cfg := validRatingWorkerConfig()
		cfg.Shards = 0

		_, err := NewRatingStreamWorker(source, persistence, finalizer, nil, cfg)
		require.Error(t, err)
	})

	t.Run("accepts valid dependencies", func(t *testing.T) {
		worker, err := NewRatingStreamWorker(source, persistence, finalizer, nil, validRatingWorkerConfig())
		require.NoError(t, err)
		require.NotNil(t, worker)
	})
}

// ---------- handle ----------

func TestRatingStreamWorkerHandleParseError(t *testing.T) {
	source := &fakeRatingStreamSource{}
	persistence := &fakeRatingPersistence{}
	finalizer := &fakeRatingFinalizer{}
	worker := newTestRatingWorker(t, source, persistence, finalizer)

	msg := validRatingMessage()
	msg.ParseErr = errors.New("bad payload")

	worker.handle(t.Context(), 0, msg)

	failed := source.failedMessages()
	require.Len(t, failed, 1)
	require.Equal(t, "bad payload", failed[0].reason)
	require.Zero(t, persistence.callCount(), "解析失败后不能继续 Persist")
	require.Zero(t, finalizer.callCount())
}

func TestRatingStreamWorkerHandlePermanentErrors(t *testing.T) {
	tests := []struct {
		name string
		err  error
	}{
		{name: "invalid command", err: ratingrepo.ErrInvalidRatingCommand},
		{name: "video not found", err: ratingrepo.ErrRatingVideoNotFound},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			source := &fakeRatingStreamSource{}
			persistence := &fakeRatingPersistence{err: tt.err}
			finalizer := &fakeRatingFinalizer{}
			worker := newTestRatingWorker(t, source, persistence, finalizer)

			worker.handle(t.Context(), 0, validRatingMessage())

			failed := source.failedMessages()
			require.Len(t, failed, 1)
			require.Contains(t, failed[0].reason, tt.err.Error())
			require.Zero(t, finalizer.callCount())
		})
	}
}

func TestRatingStreamWorkerHandleTransientPersistError(t *testing.T) {
	source := &fakeRatingStreamSource{}
	persistence := &fakeRatingPersistence{err: errors.New("db unavailable")}
	finalizer := &fakeRatingFinalizer{}
	worker := newTestRatingWorker(t, source, persistence, finalizer)

	worker.handle(t.Context(), 0, validRatingMessage())

	require.Empty(t, source.failedMessages(), "临时错误不能进 failed")
	require.Zero(t, finalizer.callCount(), "临时错误不能 ACK")
}

func TestRatingStreamWorkerHandleSuccess(t *testing.T) {
	source := &fakeRatingStreamSource{}
	persistence := &fakeRatingPersistence{
		result: videomodel.RatingPersisted{Applied: true, Version: 42},
	}
	finalizer := &fakeRatingFinalizer{
		result: ratingrepo.RatingFinalizeResult{
			PersistedVersion: 42,
			Acked:            true,
			PendingRemoved:   true,
		},
	}
	worker := newTestRatingWorker(t, source, persistence, finalizer)

	msg := validRatingMessage()
	worker.handle(t.Context(), 0, msg)

	require.Empty(t, source.failedMessages())
	require.Equal(t, 1, persistence.callCount())
	require.Equal(t, msg.Command, persistence.cmd)
	require.Equal(t, 1, finalizer.callCount())
	require.Equal(t, msg.Command.AccountID, finalizer.accountID)
	require.Equal(t, msg.Command.VideoID, finalizer.videoID)
	require.Equal(t, int64(42), finalizer.persistedVersion)
	require.Equal(t, msg.ID, finalizer.streamID)
}

func TestRatingStreamWorkerHandleStaleCommandUsesDBVersion(t *testing.T) {
	source := &fakeRatingStreamSource{}
	persistence := &fakeRatingPersistence{
		result: videomodel.RatingPersisted{
			Applied: false,
			Version: 43,
		},
	}
	finalizer := &fakeRatingFinalizer{
		result: ratingrepo.RatingFinalizeResult{PersistedVersion: 43, Acked: true},
	}
	worker := newTestRatingWorker(t, source, persistence, finalizer)

	worker.handle(t.Context(), 0, validRatingMessage())

	require.Empty(t, source.failedMessages())
	require.Equal(t, int64(43), finalizer.persistedVersion, "旧命令应使用 DB 当前版本 finalize")
}

func TestRatingStreamWorkerHandleFinalizeErrorDoesNotFailMessage(t *testing.T) {
	source := &fakeRatingStreamSource{}
	persistence := &fakeRatingPersistence{
		result: videomodel.RatingPersisted{Applied: true, Version: 42},
	}
	finalizer := &fakeRatingFinalizer{err: ratingrepo.ErrRatingFinalizeStateMissing}
	worker := newTestRatingWorker(t, source, persistence, finalizer)

	worker.handle(t.Context(), 0, validRatingMessage())

	require.Empty(t, source.failedMessages(), "finalize 异常不能直接进 failed")
	require.Equal(t, 1, finalizer.callCount())
}

// ---------- loops ----------

func TestRatingStreamWorkerReadLoopProcessesMessage(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	source := &fakeRatingStreamSource{
		readMsgs: []ratingrepo.RatingStreamMessage{validRatingMessage()},
		onRead:   cancel,
	}
	persistence := &fakeRatingPersistence{
		result: videomodel.RatingPersisted{Applied: true, Version: 42},
	}
	finalizer := &fakeRatingFinalizer{
		result: ratingrepo.RatingFinalizeResult{PersistedVersion: 42, Acked: true},
	}
	worker := newTestRatingWorker(t, source, persistence, finalizer)

	worker.readLoop(ctx, 0)

	require.Equal(t, 1, persistence.callCount())
	require.Equal(t, 1, finalizer.callCount())
	require.Empty(t, source.failedMessages())
}

func TestRatingStreamWorkerClaimLoopDeliveryLimit(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	msg := validRatingMessage()
	source := &fakeRatingStreamSource{
		claimMsgs:      []ratingrepo.RatingStreamMessage{msg},
		claimNext:      "0-0",
		onClaim:        cancel,
		deliveryCounts: map[string]int64{msg.ID: 11},
	}
	persistence := &fakeRatingPersistence{}
	finalizer := &fakeRatingFinalizer{}
	worker := newTestRatingWorker(t, source, persistence, finalizer)

	worker.claimLoop(ctx, 0)

	failed := source.failedMessages()
	require.Len(t, failed, 1)
	require.Equal(t, "delivery limit exceeded", failed[0].reason)
	require.Zero(t, persistence.callCount(), "超限消息不能继续处理")
}

func TestRatingStreamWorkerClaimLoopDeliveryCountError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	source := &fakeRatingStreamSource{
		claimMsgs:   []ratingrepo.RatingStreamMessage{validRatingMessage()},
		claimNext:   "0-0",
		onClaim:     cancel,
		deliveryErr: errors.New("xpending failed"),
	}
	persistence := &fakeRatingPersistence{}
	finalizer := &fakeRatingFinalizer{}
	worker := newTestRatingWorker(t, source, persistence, finalizer)

	worker.claimLoop(ctx, 0)

	require.Empty(t, source.failedMessages())
	require.Zero(t, persistence.callCount(), "查不到投递次数时不应处理")
}

func TestRatingStreamWorkerClaimLoopProcessesMessage(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	msg := validRatingMessage()
	source := &fakeRatingStreamSource{
		claimMsgs:      []ratingrepo.RatingStreamMessage{msg},
		claimNext:      "0-0",
		onClaim:        cancel,
		deliveryCounts: map[string]int64{msg.ID: 1},
	}
	persistence := &fakeRatingPersistence{
		result: videomodel.RatingPersisted{Applied: true, Version: 42},
	}
	finalizer := &fakeRatingFinalizer{
		result: ratingrepo.RatingFinalizeResult{PersistedVersion: 42, Acked: true},
	}
	worker := newTestRatingWorker(t, source, persistence, finalizer)

	worker.claimLoop(ctx, 0)

	require.Empty(t, source.failedMessages())
	require.Equal(t, 1, persistence.callCount())
	require.Equal(t, 1, finalizer.callCount())
}

// ---------- Run ----------

func TestRatingStreamWorkerRunEnsuresAllGroups(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	source := &fakeRatingStreamSource{}
	persistence := &fakeRatingPersistence{}
	finalizer := &fakeRatingFinalizer{}
	worker := newTestRatingWorker(t, source, persistence, finalizer)
	worker.cfg.Shards = 2

	require.NoError(t, worker.Run(ctx))

	source.mu.Lock()
	ensureCalls := append([]uint32(nil), source.ensureCalls...)
	source.mu.Unlock()

	require.Equal(t, []uint32{0, 1}, ensureCalls)
}

func TestRatingStreamWorkerRunEnsureGroupError(t *testing.T) {
	source := &fakeRatingStreamSource{ensureErr: errors.New("redis unavailable")}
	persistence := &fakeRatingPersistence{}
	finalizer := &fakeRatingFinalizer{}
	worker := newTestRatingWorker(t, source, persistence, finalizer)

	err := worker.Run(t.Context())
	require.Error(t, err)
	require.Contains(t, err.Error(), "redis unavailable")
}

// ---------- Repair ----------

func newTestRatingWorkerWithRepairer(
	t *testing.T,
	repairer ratingRepairer,
	cfg RatingStreamWorkerConfig,
) *ratingStreamWorker {
	t.Helper()

	worker, err := NewRatingStreamWorker(
		&fakeRatingStreamSource{},
		&fakeRatingPersistence{},
		&fakeRatingFinalizer{},
		repairer,
		cfg,
	)
	require.NoError(t, err)
	return worker
}

func TestRatingStreamWorkerRepairLoop(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	repairer := &fakeRatingRepairer{on: cancel}

	cfg := validRatingWorkerConfig()
	cfg.RepairInterval = time.Millisecond

	worker := newTestRatingWorkerWithRepairer(t, repairer, cfg)
	worker.repairLoop(ctx)

	require.GreaterOrEqual(t, repairer.callCount(), 1)
}

func TestRatingStreamWorkerRunStartsRepair(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	repairer := &fakeRatingRepairer{on: cancel}

	cfg := validRatingWorkerConfig()
	cfg.RepairInterval = time.Millisecond

	worker := newTestRatingWorkerWithRepairer(t, repairer, cfg)

	require.NoError(t, worker.Run(ctx))
	require.GreaterOrEqual(t, repairer.callCount(), 1)
}

func TestRatingStreamWorkerRepairLoopStopsOnCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	repairer := &fakeRatingRepairer{}

	cfg := validRatingWorkerConfig()
	cfg.RepairInterval = time.Millisecond

	worker := newTestRatingWorkerWithRepairer(t, repairer, cfg)
	worker.repairLoop(ctx)

	require.Zero(t, repairer.callCount())
}
