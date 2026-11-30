package worker

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"feedsystem/internal/messaging"
	outboxmodel "feedsystem/internal/model/outbox"
	"feedsystem/internal/model/video"

	"github.com/stretchr/testify/require"
)

type ratingOutboxFailedCall struct {
	id         uint
	retryAfter time.Duration
}

type fakeRatingOutboxStore struct {
	mu       sync.Mutex
	rows     []outboxmodel.RatingOutbox
	done     []uint
	failed   []ratingOutboxFailedCall
	claims   int
	reclaims int
	purges   int
	doneCh   chan uint
}

func (f *fakeRatingOutboxStore) Claim(
	ctx context.Context,
	limit, maxAttempts int,
) ([]outboxmodel.RatingOutbox, error) {
	f.mu.Lock()
	defer f.mu.Unlock()

	f.claims++
	rows := f.rows
	f.rows = nil
	return rows, nil
}

func (f *fakeRatingOutboxStore) MarkDone(ctx context.Context, id uint) error {
	f.mu.Lock()
	f.done = append(f.done, id)
	f.mu.Unlock()

	if f.doneCh != nil {
		f.doneCh <- id
	}
	return nil
}

func (f *fakeRatingOutboxStore) MarkFailed(
	ctx context.Context,
	id uint,
	retryAfter time.Duration,
	cause error,
) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.failed = append(f.failed, ratingOutboxFailedCall{id: id, retryAfter: retryAfter})
	return nil
}

func (f *fakeRatingOutboxStore) Reclaim(
	ctx context.Context,
	olderThan time.Duration,
	maxAttempts int,
) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reclaims++
	return 0, nil
}

func (f *fakeRatingOutboxStore) DeleteDoneBefore(ctx context.Context, before time.Time) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.purges++
	return 0, nil
}

func (f *fakeRatingOutboxStore) claimCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.claims
}

func (f *fakeRatingOutboxStore) reclaimCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.reclaims
}

func (f *fakeRatingOutboxStore) purgeCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.purges
}

func (f *fakeRatingOutboxStore) doneIDs() []uint {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]uint(nil), f.done...)
}

func (f *fakeRatingOutboxStore) failedCalls() []ratingOutboxFailedCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]ratingOutboxFailedCall(nil), f.failed...)
}

func ratingOutboxTestConfig() RatingOutboxConfig {
	return RatingOutboxConfig{
		BatchSize:      10,
		PublishTimeout: time.Second,
		PollInterval:   time.Millisecond,
		ReclaimAfter:   time.Minute,
		MaxAttempts:    3,
	}
}

func startRatingOutboxPoller(
	t *testing.T,
	store RatingOutboxStore,
	pub messaging.Publisher,
	cfg RatingOutboxConfig,
) (context.CancelFunc, <-chan struct{}) {
	t.Helper()

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	poller := NewRatingOutboxPoller(store, pub, cfg)
	go func() {
		defer close(done)
		poller.Run(ctx)
	}()

	return cancel, done
}

func stopRatingOutboxPoller(t *testing.T, cancel context.CancelFunc, done <-chan struct{}) {
	t.Helper()

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("rating outbox poller did not stop")
	}
}

func TestRatingOutboxPollerPublishesAndMarksDone(t *testing.T) {
	occurredAt := time.UnixMilli(1_795_400_000_123)
	store := &fakeRatingOutboxStore{
		rows: []outboxmodel.RatingOutbox{
			{
				ID:         1,
				EventID:    "rating-changed:7:10:16",
				AccountID:  7,
				VideoID:    10,
				Version:    16,
				OldStatus:  video.StatusDislike,
				NewStatus:  video.StatusLike,
				Status:     outboxmodel.StatusPublishing,
				OccurredAt: occurredAt,
			},
		},
		doneCh: make(chan uint, 1),
	}
	pub := &fakePublisher{}

	cancel, done := startRatingOutboxPoller(t, store, pub, ratingOutboxTestConfig())

	select {
	case <-store.doneCh:
	case <-time.After(2 * time.Second):
		t.Fatal("rating event not marked done in time")
	}
	stopRatingOutboxPoller(t, cancel, done)

	require.Equal(t, []uint{1}, store.doneIDs())
	require.Empty(t, store.failedCalls())
	require.Equal(t, 1, pub.callCount())

	envs := pub.envelopes()
	require.Len(t, envs, 1)
	require.Equal(t, "rating-changed:7:10:16", envs[0].ID)
	require.Equal(t, messaging.EventTypeRatingChanged, envs[0].Type)
	require.Equal(t, messaging.CurrentEventVersion, envs[0].Version)
	require.Equal(t, occurredAt.UnixMilli(), envs[0].OccurredAt.UnixMilli())

	var payload video.RatingChangedEvent
	require.NoError(t, json.Unmarshal(envs[0].Payload, &payload))
	require.Equal(t, uint(7), payload.AccountID)
	require.Equal(t, uint(10), payload.VideoID)
	require.Equal(t, video.StatusDislike, payload.OldStatus)
	require.Equal(t, video.StatusLike, payload.NewStatus)
	require.Equal(t, int64(16), payload.Version)
	require.Equal(t, occurredAt.UnixMilli(), payload.OccurredAt.UnixMilli())
}

func TestRatingOutboxPollerRetriesOnFailure(t *testing.T) {
	store := &fakeRatingOutboxStore{
		rows: []outboxmodel.RatingOutbox{
			{ID: 1, EventID: "rating-changed:7:10:1", Version: 1, Attempts: 1, OccurredAt: time.Now()},
		},
	}
	pub := &fakePublisher{errs: []error{errors.New("mq down")}}

	cancel, done := startRatingOutboxPoller(t, store, pub, ratingOutboxTestConfig())

	require.Eventually(t, func() bool {
		return len(store.failedCalls()) == 1
	}, 2*time.Second, 5*time.Millisecond)

	stopRatingOutboxPoller(t, cancel, done)

	require.Empty(t, store.doneIDs())
	require.Greater(t, store.failedCalls()[0].retryAfter, time.Duration(0))
}

func TestRatingOutboxPollerExhausted(t *testing.T) {
	store := &fakeRatingOutboxStore{
		rows: []outboxmodel.RatingOutbox{
			{ID: 1, EventID: "rating-changed:7:10:1", Version: 1, Attempts: 3, OccurredAt: time.Now()},
		},
	}
	pub := &fakePublisher{errs: []error{errors.New("mq down")}}

	cfg := ratingOutboxTestConfig()
	cfg.MaxAttempts = 3
	cancel, done := startRatingOutboxPoller(t, store, pub, cfg)

	require.Eventually(t, func() bool {
		return len(store.failedCalls()) == 1
	}, 2*time.Second, 5*time.Millisecond)

	stopRatingOutboxPoller(t, cancel, done)

	require.Zero(t, store.failedCalls()[0].retryAfter, "耗尽时应标记 failed")
}

func TestRatingOutboxPollerNilPublisherSkipsClaim(t *testing.T) {
	store := &fakeRatingOutboxStore{}

	cancel, done := startRatingOutboxPoller(t, store, nil, ratingOutboxTestConfig())

	time.Sleep(20 * time.Millisecond)
	stopRatingOutboxPoller(t, cancel, done)

	require.Zero(t, store.claimCount(), "publisher 为 nil 时不应认领")
}

func TestRatingOutboxPollerReclaims(t *testing.T) {
	store := &fakeRatingOutboxStore{}

	cancel, done := startRatingOutboxPoller(t, store, &fakePublisher{}, ratingOutboxTestConfig())

	require.Eventually(t, func() bool {
		return store.reclaimCount() > 0
	}, time.Second, 5*time.Millisecond)

	stopRatingOutboxPoller(t, cancel, done)
}

func TestRatingOutboxPollerPurgesDone(t *testing.T) {
	store := &fakeRatingOutboxStore{}

	cfg := ratingOutboxTestConfig()
	cfg.Retention = time.Hour
	cfg.PurgeInterval = time.Millisecond

	cancel, done := startRatingOutboxPoller(t, store, &fakePublisher{}, cfg)

	require.Eventually(t, func() bool {
		return store.purgeCount() > 0
	}, time.Second, 5*time.Millisecond)

	stopRatingOutboxPoller(t, cancel, done)
}

func TestRatingOutboxPollerStopsOnCancel(t *testing.T) {
	store := &fakeRatingOutboxStore{}

	cancel, done := startRatingOutboxPoller(t, store, &fakePublisher{}, ratingOutboxTestConfig())

	cancel()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("poller did not stop after context cancel")
	}
}
