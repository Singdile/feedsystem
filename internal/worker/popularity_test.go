package worker

import (
	"context"
	"errors"
	"testing"
	"time"

	"feedsystem/internal/messaging"
	"feedsystem/internal/model/video"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

type MockCacheSetter struct {
	mock.Mock
}

func (m *MockCacheSetter) UpdatePopularity(ctx context.Context, videoID uint, change float64, occurredAt time.Time) error {
	args := m.Called(ctx, videoID, change, occurredAt)
	return args.Error(0)
}

func (m *MockCacheSetter) SetNX(ctx context.Context, key string, val any, ttl time.Duration) (bool, error) {
	args := m.Called(ctx, key, val, ttl)
	return args.Bool(0), args.Error(1)
}

func (m *MockCacheSetter) Del(ctx context.Context, key string) error {
	args := m.Called(ctx, key)
	return args.Error(0)
}

var _ cacheSetter = (*MockCacheSetter)(nil)

const testPopularityKey = "idem:popularity:evt-test"

func testPopularityEvent() video.PopularityEvent {
	return video.PopularityEvent{
		EventID: "evt-popularity",
		VideoID: 7,
		Change:  3,
	}
}

func expectSetNX(cache *MockCacheSetter, ok bool, err error) *mock.Call {
	return cache.
		On("SetNX", mock.Anything, testPopularityKey, "1", 24*time.Hour).
		Return(ok, err)
}

// TestPopularityHandler 测试热度事件能被正确解码并写入缓存
func TestPopularityHandler(t *testing.T) {
	event := testPopularityEvent()

	t.Run("合法事件", func(t *testing.T) {
		cache := new(MockCacheSetter)
		expectSetNX(cache, true, nil).Once()
		cache.On("UpdatePopularity", mock.Anything, uint(7), float64(3), mock.Anything).Return(nil).Once()

		msg := envelopeMessage(t, messaging.EventTypePopularity, event)
		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))

		require.True(t, msg.accepted)
		require.False(t, msg.requeued)
		cache.AssertExpectations(t)
	})

	t.Run("非法 JSON", func(t *testing.T) {
		cache := new(MockCacheSetter)

		msg := rawMessage([]byte("not-json"))
		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))

		require.True(t, msg.accepted)
		require.False(t, msg.requeued)
		cache.AssertNotCalled(t, "SetNX")
		cache.AssertNotCalled(t, "UpdatePopularity")
	})

	t.Run("未知事件类型直接确认", func(t *testing.T) {
		cache := new(MockCacheSetter)

		msg := envelopeMessage(t, messaging.EventTypeTimeline, event)
		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))

		require.True(t, msg.accepted)
		require.False(t, msg.requeued)
		cache.AssertNotCalled(t, "SetNX")
		cache.AssertNotCalled(t, "UpdatePopularity")
	})

	t.Run("重复事件直接确认", func(t *testing.T) {
		cache := new(MockCacheSetter)
		expectSetNX(cache, false, nil).Once()

		msg := envelopeMessage(t, messaging.EventTypePopularity, event)
		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))

		require.True(t, msg.accepted)
		require.False(t, msg.requeued)
		cache.AssertNotCalled(t, "UpdatePopularity")
		cache.AssertNotCalled(t, "Del")
	})

	t.Run("抢占标记失败则重投", func(t *testing.T) {
		cache := new(MockCacheSetter)
		redisErr := errors.New("redis unavailable")
		expectSetNX(cache, false, redisErr).Once()

		msg := envelopeMessage(t, messaging.EventTypePopularity, event)
		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))

		require.True(t, msg.requeued)
		require.False(t, msg.accepted)
		cache.AssertNotCalled(t, "UpdatePopularity")
	})

	t.Run("抢占标记失败时ctx已取消仍然重投", func(t *testing.T) {
		cache := new(MockCacheSetter)
		expectSetNX(cache, false, context.DeadlineExceeded).Once()

		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		msg := envelopeMessage(t, messaging.EventTypePopularity, event)
		require.NoError(t, PopularityHandler(cache)(ctx, msg))

		require.True(t, msg.requeued)
		require.False(t, msg.accepted)
	})

	t.Run("首次失败后重试成功", func(t *testing.T) {
		cache := new(MockCacheSetter)
		expectSetNX(cache, true, nil).Once()
		cache.On("UpdatePopularity", mock.Anything, uint(7), float64(3), mock.Anything).
			Return(errors.New("boom")).Once()
		cache.On("UpdatePopularity", mock.Anything, uint(7), float64(3), mock.Anything).
			Return(nil).Once()

		msg := envelopeMessage(t, messaging.EventTypePopularity, event)
		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))

		require.True(t, msg.accepted)
		require.False(t, msg.requeued)
		cache.AssertNumberOfCalls(t, "UpdatePopularity", 2)
		cache.AssertNotCalled(t, "Del")
		cache.AssertExpectations(t)
	})

	t.Run("重试耗尽后丢弃并释放标记", func(t *testing.T) {
		cache := new(MockCacheSetter)
		expectSetNX(cache, true, nil).Once()
		cache.On("UpdatePopularity", mock.Anything, uint(7), float64(3), mock.Anything).
			Return(errors.New("boom")).Times(4) // 首次 + 3 次重试
		cache.On("Del", mock.Anything, testPopularityKey).Return(nil).Once()

		msg := envelopeMessage(t, messaging.EventTypePopularity, event)
		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))

		require.True(t, msg.accepted)
		require.False(t, msg.requeued)
		cache.AssertNumberOfCalls(t, "UpdatePopularity", 4)
		cache.AssertExpectations(t)
	})

	t.Run("重试耗尽且释放标记失败仍然确认", func(t *testing.T) {
		cache := new(MockCacheSetter)
		expectSetNX(cache, true, nil).Once()
		cache.On("UpdatePopularity", mock.Anything, uint(7), float64(3), mock.Anything).
			Return(errors.New("boom")).Times(4)
		cache.On("Del", mock.Anything, testPopularityKey).
			Return(errors.New("redis down")).Once()

		msg := envelopeMessage(t, messaging.EventTypePopularity, event)
		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))

		require.True(t, msg.accepted)
		require.False(t, msg.requeued)
		cache.AssertExpectations(t)
	})
}

// TestPopularityHandlerRatingChanged 验证 rating.changed 事件按点赞变化量更新热度。
func TestPopularityHandlerRatingChanged(t *testing.T) {
	const videoID = uint(7)

	tests := []struct {
		name      string
		oldStatus int8
		newStatus int8
		wantDelta float64
	}{
		{name: "none to like", oldStatus: video.StatusNone, newStatus: video.StatusLike, wantDelta: 1},
		{name: "like to none", oldStatus: video.StatusLike, newStatus: video.StatusNone, wantDelta: -1},
		{name: "like to dislike", oldStatus: video.StatusLike, newStatus: video.StatusDislike, wantDelta: -1},
		{name: "dislike to like", oldStatus: video.StatusDislike, newStatus: video.StatusLike, wantDelta: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache := new(MockCacheSetter)
			expectSetNX(cache, true, nil).Once()
			cache.On("UpdatePopularity", mock.Anything, videoID, tt.wantDelta, mock.Anything).Return(nil).Once()

			event := video.RatingChangedEvent{
				AccountID: 9,
				VideoID:   videoID,
				OldStatus: tt.oldStatus,
				NewStatus: tt.newStatus,
				Version:   3,
			}
			msg := envelopeMessage(t, messaging.EventTypeRatingChanged, event)

			require.NoError(t, PopularityHandler(cache)(context.Background(), msg))

			require.True(t, msg.accepted)
			require.False(t, msg.requeued)
			cache.AssertExpectations(t)
		})
	}

	t.Run("delta 为零时只确认", func(t *testing.T) {
		cache := new(MockCacheSetter)

		event := video.RatingChangedEvent{
			VideoID:   videoID,
			OldStatus: video.StatusNone,
			NewStatus: video.StatusDislike,
			Version:   3,
		}
		msg := envelopeMessage(t, messaging.EventTypeRatingChanged, event)

		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))

		require.True(t, msg.accepted)
		require.False(t, msg.requeued)
		cache.AssertNotCalled(t, "SetNX")
		cache.AssertNotCalled(t, "UpdatePopularity")
	})

	t.Run("重复事件直接确认", func(t *testing.T) {
		cache := new(MockCacheSetter)
		expectSetNX(cache, false, nil).Once()

		event := video.RatingChangedEvent{
			VideoID:   videoID,
			OldStatus: video.StatusNone,
			NewStatus: video.StatusLike,
			Version:   3,
		}
		msg := envelopeMessage(t, messaging.EventTypeRatingChanged, event)

		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))

		require.True(t, msg.accepted)
		cache.AssertNotCalled(t, "UpdatePopularity")
	})
}

// TestRequeuePopularityCanceledContextSkipsBackoff 验证 ctx 已取消时不再等待退避。
func TestRequeuePopularityCanceledContextSkipsBackoff(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	msg := &fakeMessage{}
	start := time.Now()
	requeuePopularity(ctx, msg)

	require.True(t, msg.requeued)
	require.Less(t, time.Since(start), 300*time.Millisecond, "ctx 已取消时不应再等待退避")
}

func matchTime(want time.Time) any {
	return mock.MatchedBy(func(got time.Time) bool {
		return got.Equal(want)
	})
}

func TestPopularityHandlerOccurredAt(t *testing.T) {
	payloadAt := time.Date(2026, 11, 30, 12, 3, 0, 0, time.UTC)
	envelopeAt := time.Date(2026, 11, 30, 12, 4, 0, 0, time.UTC)

	t.Run("rating.changed 使用 payload 时间", func(t *testing.T) {
		cache := new(MockCacheSetter)
		expectSetNX(cache, true, nil).Once()
		cache.On("UpdatePopularity", mock.Anything, uint(7), float64(1), matchTime(payloadAt)).
			Return(nil).Once()

		event := video.RatingChangedEvent{
			AccountID:  9,
			VideoID:    7,
			OldStatus:  video.StatusNone,
			NewStatus:  video.StatusLike,
			Version:    3,
			OccurredAt: payloadAt,
		}
		msg := envelopeMessageAt(t, messaging.EventTypeRatingChanged, event, envelopeAt)

		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))
		require.True(t, msg.accepted)
		cache.AssertExpectations(t)
	})

	t.Run("rating.changed payload 缺失时使用 envelope 时间", func(t *testing.T) {
		cache := new(MockCacheSetter)
		expectSetNX(cache, true, nil).Once()
		cache.On("UpdatePopularity", mock.Anything, uint(7), float64(1), matchTime(envelopeAt)).
			Return(nil).Once()

		event := video.RatingChangedEvent{
			AccountID: 9,
			VideoID:   7,
			OldStatus: video.StatusNone,
			NewStatus: video.StatusLike,
			Version:   3,
		}
		msg := envelopeMessageAt(t, messaging.EventTypeRatingChanged, event, envelopeAt)

		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))
		require.True(t, msg.accepted)
		cache.AssertExpectations(t)
	})

	t.Run("popularity 使用 envelope 时间", func(t *testing.T) {
		cache := new(MockCacheSetter)
		expectSetNX(cache, true, nil).Once()
		cache.On("UpdatePopularity", mock.Anything, uint(7), float64(1), matchTime(envelopeAt)).
			Return(nil).Once()

		event := video.PopularityEvent{
			EventID: "evt-popularity",
			VideoID: 7,
			Change:  1,
		}
		msg := envelopeMessageAt(t, messaging.EventTypePopularity, event, envelopeAt)

		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))
		require.True(t, msg.accepted)
		cache.AssertExpectations(t)
	})

	t.Run("两者都缺失时传递零值", func(t *testing.T) {
		cache := new(MockCacheSetter)
		expectSetNX(cache, true, nil).Once()
		cache.On("UpdatePopularity", mock.Anything, uint(7), float64(1),
			mock.MatchedBy(func(got time.Time) bool { return got.IsZero() }),
		).Return(nil).Once()

		event := video.RatingChangedEvent{
			AccountID: 9,
			VideoID:   7,
			OldStatus: video.StatusNone,
			NewStatus: video.StatusLike,
			Version:   3,
		}
		msg := envelopeMessageAt(t, messaging.EventTypeRatingChanged, event, time.Time{})

		require.NoError(t, PopularityHandler(cache)(context.Background(), msg))
		require.True(t, msg.accepted)
		cache.AssertExpectations(t)
	})
}
