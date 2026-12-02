package video

import (
	"context"
	"errors"
	"testing"

	videomodel "feedsystem/internal/model/video"

	"github.com/stretchr/testify/mock"
	"github.com/stretchr/testify/require"
)

// fakeRatingStore 替换 Redis State + Stream，读写路径都只依赖接口。
type fakeRatingStore struct{ mock.Mock }

func (s *fakeRatingStore) Apply(
	ctx context.Context,
	accountID, videoID uint,
	status int8,
	seed *videomodel.RatingSeed,
) (videomodel.RatingAccepted, error) {
	args := s.Called(ctx, accountID, videoID, status, seed)
	accepted, _ := args.Get(0).(videomodel.RatingAccepted)
	return accepted, args.Error(1)
}

func (s *fakeRatingStore) GetState(
	ctx context.Context,
	accountID, videoID uint,
) (videomodel.RatingState, error) {
	args := s.Called(ctx, accountID, videoID)
	state, _ := args.Get(0).(videomodel.RatingState)
	return state, args.Error(1)
}

func (s *fakeRatingStore) GetStates(
	ctx context.Context,
	accountID uint,
	videoIDs []uint,
) (map[uint]int8, error) {
	args := s.Called(ctx, accountID, videoIDs)
	statuses, _ := args.Get(0).(map[uint]int8)
	return statuses, args.Error(1)
}

func (s *fakeRatingStore) SeedStateIfAbsent(
	ctx context.Context,
	accountID, videoID uint,
	seed videomodel.RatingSeed,
) (videomodel.RatingState, error) {
	args := s.Called(ctx, accountID, videoID, seed)
	state, _ := args.Get(0).(videomodel.RatingState)
	return state, args.Error(1)
}

// fakeRatingSeedLoader 替换 MySQL Seed 查询。
type fakeRatingSeedLoader struct{ mock.Mock }

func (l *fakeRatingSeedLoader) GetRatingSeed(
	ctx context.Context,
	accountID, videoID uint,
) (videomodel.RatingSeed, error) {
	args := l.Called(ctx, accountID, videoID)
	seed, _ := args.Get(0).(videomodel.RatingSeed)
	return seed, args.Error(1)
}

func (l *fakeRatingSeedLoader) GetRatingSeeds(
	ctx context.Context,
	accountID uint,
	videoIDs []uint,
) (map[uint]videomodel.RatingSeed, error) {
	args := l.Called(ctx, accountID, videoIDs)
	seeds, _ := args.Get(0).(map[uint]videomodel.RatingSeed)
	return seeds, args.Error(1)
}

var (
	_ RatingStore      = (*fakeRatingStore)(nil)
	_ RatingSeedLoader = (*fakeRatingSeedLoader)(nil)
)

func newFakeRatingStoreMocks(t *testing.T) (*fakeRatingStore, *fakeRatingSeedLoader) {
	t.Helper()

	store := &fakeRatingStore{}
	store.Test(t)
	t.Cleanup(func() { store.AssertExpectations(t) })

	seeds := &fakeRatingSeedLoader{}
	seeds.Test(t)
	t.Cleanup(func() { seeds.AssertExpectations(t) })

	return store, seeds
}

func newRatingStreamWriteTest(t *testing.T) (
	*RatingService,
	*ratingTestRepo,
	*fakeRatingStore,
	*fakeRatingSeedLoader,
) {
	t.Helper()

	repo := &ratingTestRepo{}
	repo.Test(t)
	t.Cleanup(func() { repo.AssertExpectations(t) })

	store, seeds := newFakeRatingStoreMocks(t)
	svc := NewRatingService(repo, store, seeds)

	return svc, repo, store, seeds
}

func newRatingStreamReadTest(t *testing.T) (
	*RatingService,
	*ratingTestRepo,
	*fakeRatingStore,
	*fakeRatingSeedLoader,
) {
	t.Helper()

	repo := &ratingTestRepo{}
	repo.Test(t)
	t.Cleanup(func() { repo.AssertExpectations(t) })

	store, seeds := newFakeRatingStoreMocks(t)
	svc := NewRatingService(repo, store, seeds)

	return svc, repo, store, seeds
}

func matchNilSeed() any {
	return mock.MatchedBy(func(seed *videomodel.RatingSeed) bool {
		return seed == nil
	})
}

func matchSeed(want videomodel.RatingSeed) any {
	return mock.MatchedBy(func(seed *videomodel.RatingSeed) bool {
		return seed != nil && *seed == want
	})
}

// ---------- 写路径 ----------

func TestRatingServiceSetUserRatingStream(t *testing.T) {
	const (
		accountID = uint(7)
		videoID   = uint(10)
	)

	redisErr := errors.New("redis unavailable")
	seedErr := errors.New("seed unavailable")

	t.Run("Apply 成功时返回 accepted 状态且不调用 legacy 依赖", func(t *testing.T) {
		svc, repo, store, _ := newRatingStreamWriteTest(t)
		store.On(
			"Apply", t.Context(), accountID, videoID, videomodel.StatusLike, matchNilSeed(),
		).Return(videomodel.RatingAccepted{
			Status:  videomodel.StatusLike,
			Version: 6,
			Changed: true,
		}, nil).Once()

		stat, err := svc.SetUserRating(t.Context(), accountID, videoID, videomodel.StatusLike)

		require.NoError(t, err)
		require.Equal(t, videomodel.StatusLike, stat)
		require.Empty(t, repo.Calls, "写路径不应访问 DB")
	})

	t.Run("State 缺失时读取 DB seed 后重试", func(t *testing.T) {
		svc, _, store, seeds := newRatingStreamWriteTest(t)
		seed := videomodel.RatingSeed{Status: videomodel.StatusNone, Version: 5}

		store.On(
			"Apply", t.Context(), accountID, videoID, videomodel.StatusLike, matchNilSeed(),
		).Return(videomodel.RatingAccepted{}, videomodel.ErrRatingStateMissing).Once()
		seeds.On("GetRatingSeed", t.Context(), accountID, videoID).Return(seed, nil).Once()
		store.On(
			"Apply", t.Context(), accountID, videoID, videomodel.StatusLike, matchSeed(seed),
		).Return(videomodel.RatingAccepted{
			Status:  videomodel.StatusLike,
			Version: 6,
			Changed: true,
		}, nil).Once()

		stat, err := svc.SetUserRating(t.Context(), accountID, videoID, videomodel.StatusLike)

		require.NoError(t, err)
		require.Equal(t, videomodel.StatusLike, stat)
		store.AssertNumberOfCalls(t, "Apply", 2)
	})

	t.Run("seed 读取失败时返回错误且不重试", func(t *testing.T) {
		svc, _, store, seeds := newRatingStreamWriteTest(t)
		store.On(
			"Apply", t.Context(), accountID, videoID, videomodel.StatusLike, matchNilSeed(),
		).Return(videomodel.RatingAccepted{}, videomodel.ErrRatingStateMissing).Once()
		seeds.On("GetRatingSeed", t.Context(), accountID, videoID).Return(videomodel.RatingSeed{}, seedErr).Once()

		stat, err := svc.SetUserRating(t.Context(), accountID, videoID, videomodel.StatusLike)

		require.ErrorIs(t, err, seedErr)
		require.Zero(t, stat)
		store.AssertNumberOfCalls(t, "Apply", 1)
	})

	t.Run("第二次 Apply 失败时返回错误", func(t *testing.T) {
		svc, _, store, seeds := newRatingStreamWriteTest(t)
		seed := videomodel.RatingSeed{Status: videomodel.StatusNone, Version: 5}

		store.On(
			"Apply", t.Context(), accountID, videoID, videomodel.StatusLike, matchNilSeed(),
		).Return(videomodel.RatingAccepted{}, videomodel.ErrRatingStateMissing).Once()
		seeds.On("GetRatingSeed", t.Context(), accountID, videoID).Return(seed, nil).Once()
		store.On(
			"Apply", t.Context(), accountID, videoID, videomodel.StatusLike, matchSeed(seed),
		).Return(videomodel.RatingAccepted{}, redisErr).Once()

		stat, err := svc.SetUserRating(t.Context(), accountID, videoID, videomodel.StatusLike)

		require.ErrorIs(t, err, redisErr)
		require.Zero(t, stat)
	})

	t.Run("Apply 返回 Redis 错误时不直写 DB", func(t *testing.T) {
		svc, repo, store, _ := newRatingStreamWriteTest(t)
		store.On(
			"Apply", t.Context(), accountID, videoID, videomodel.StatusLike, matchNilSeed(),
		).Return(videomodel.RatingAccepted{}, redisErr).Once()

		stat, err := svc.SetUserRating(t.Context(), accountID, videoID, videomodel.StatusLike)

		require.ErrorIs(t, err, redisErr)
		require.Zero(t, stat)
		require.Empty(t, repo.Calls, "Redis 失败时不应直写 DB")
	})
}

// ---------- 读路径 ----------

// newRatingStreamReadTestWithoutSeeds 构造未装配 seed loader 的读路径服务。
func newRatingStreamReadTestWithoutSeeds(t *testing.T) (*RatingService, *ratingTestRepo, *fakeRatingStore) {
	t.Helper()

	repo := &ratingTestRepo{}
	repo.Test(t)
	t.Cleanup(func() { repo.AssertExpectations(t) })

	store := &fakeRatingStore{}
	store.Test(t)
	t.Cleanup(func() { store.AssertExpectations(t) })

	return NewRatingService(repo, store, nil), repo, store
}

func TestRatingServiceGetUserRatingStream(t *testing.T) {
	const (
		accountID = uint(7)
		videoID   = uint(30)
	)

	redisErr := errors.New("redis unavailable")
	seedErr := errors.New("seed unavailable")
	dbErr := errors.New("database unavailable")

	t.Run("State 命中时直接返回", func(t *testing.T) {
		svc, repo, store, _ := newRatingStreamReadTest(t)
		store.On("GetState", t.Context(), accountID, videoID).Return(videomodel.RatingState{
			Status:  videomodel.StatusLike,
			Version: 6,
		}, nil).Once()

		stat, err := svc.GetUserRating(t.Context(), accountID, videoID)

		require.NoError(t, err)
		require.Equal(t, videomodel.StatusLike, stat)
		repo.AssertNotCalled(t, "GetRating", mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("State 缺失时用 DB seed 回填并返回", func(t *testing.T) {
		svc, repo, store, seeds := newRatingStreamReadTest(t)
		seed := videomodel.RatingSeed{Status: videomodel.StatusDislike, Version: 5}

		store.On("GetState", t.Context(), accountID, videoID).
			Return(videomodel.RatingState{}, videomodel.ErrRatingStateMissing).Once()
		seeds.On("GetRatingSeed", t.Context(), accountID, videoID).Return(seed, nil).Once()
		store.On("SeedStateIfAbsent", t.Context(), accountID, videoID, seed).
			Return(videomodel.RatingState{
				Status:  videomodel.StatusDislike,
				Version: 5,
			}, nil).Once()

		stat, err := svc.GetUserRating(t.Context(), accountID, videoID)

		require.NoError(t, err)
		require.Equal(t, videomodel.StatusDislike, stat)
		repo.AssertNotCalled(t, "GetRating", mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("回填时返回 Redis 中的最新状态", func(t *testing.T) {
		svc, _, store, seeds := newRatingStreamReadTest(t)
		seed := videomodel.RatingSeed{Status: videomodel.StatusNone, Version: 0}

		store.On("GetState", t.Context(), accountID, videoID).
			Return(videomodel.RatingState{}, videomodel.ErrRatingStateMissing).Once()
		seeds.On("GetRatingSeed", t.Context(), accountID, videoID).Return(seed, nil).Once()
		store.On("SeedStateIfAbsent", t.Context(), accountID, videoID, seed).
			Return(videomodel.RatingState{
				Status:  videomodel.StatusLike,
				Version: 1,
			}, nil).Once()

		stat, err := svc.GetUserRating(t.Context(), accountID, videoID)

		require.NoError(t, err)
		require.Equal(t, videomodel.StatusLike, stat, "并发写入后应返回 Redis 的当前值")
	})

	t.Run("回填失败时返回 DB 状态", func(t *testing.T) {
		svc, _, store, seeds := newRatingStreamReadTest(t)
		seed := videomodel.RatingSeed{Status: videomodel.StatusLike, Version: 5}

		store.On("GetState", t.Context(), accountID, videoID).
			Return(videomodel.RatingState{}, videomodel.ErrRatingStateMissing).Once()
		seeds.On("GetRatingSeed", t.Context(), accountID, videoID).Return(seed, nil).Once()
		store.On("SeedStateIfAbsent", t.Context(), accountID, videoID, seed).
			Return(videomodel.RatingState{}, redisErr).Once()

		stat, err := svc.GetUserRating(t.Context(), accountID, videoID)

		require.NoError(t, err, "回填失败不应让读请求失败")
		require.Equal(t, videomodel.StatusLike, stat)
	})

	t.Run("seed 查询失败时返回错误", func(t *testing.T) {
		svc, _, store, seeds := newRatingStreamReadTest(t)

		store.On("GetState", t.Context(), accountID, videoID).
			Return(videomodel.RatingState{}, videomodel.ErrRatingStateMissing).Once()
		seeds.On("GetRatingSeed", t.Context(), accountID, videoID).
			Return(videomodel.RatingSeed{}, seedErr).Once()

		stat, err := svc.GetUserRating(t.Context(), accountID, videoID)

		require.ErrorIs(t, err, seedErr)
		require.Zero(t, stat)
	})

	t.Run("State 读取失败时回落 DB", func(t *testing.T) {
		svc, repo, store, _ := newRatingStreamReadTest(t)
		store.On("GetState", t.Context(), accountID, videoID).
			Return(videomodel.RatingState{}, redisErr).Once()
		repo.On("GetRating", t.Context(), videoID, accountID).
			Return(videomodel.StatusLike, nil).Once()

		stat, err := svc.GetUserRating(t.Context(), accountID, videoID)

		require.NoError(t, err)
		require.Equal(t, videomodel.StatusLike, stat)
		store.AssertNotCalled(t, "SeedStateIfAbsent", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("Seeds 未装配时回落 DB", func(t *testing.T) {
		svc, repo, store := newRatingStreamReadTestWithoutSeeds(t)
		store.On("GetState", t.Context(), accountID, videoID).
			Return(videomodel.RatingState{}, videomodel.ErrRatingStateMissing).Once()
		repo.On("GetRating", t.Context(), videoID, accountID).
			Return(videomodel.StatusDislike, nil).Once()

		stat, err := svc.GetUserRating(t.Context(), accountID, videoID)

		require.NoError(t, err)
		require.Equal(t, videomodel.StatusDislike, stat)
	})

	t.Run("Seeds 未装配且 DB 失败时返回错误", func(t *testing.T) {
		svc, repo, store := newRatingStreamReadTestWithoutSeeds(t)
		store.On("GetState", t.Context(), accountID, videoID).
			Return(videomodel.RatingState{}, videomodel.ErrRatingStateMissing).Once()
		repo.On("GetRating", t.Context(), videoID, accountID).
			Return(int8(0), dbErr).Once()

		stat, err := svc.GetUserRating(t.Context(), accountID, videoID)

		require.ErrorIs(t, err, dbErr)
		require.Zero(t, stat)
	})
}

func TestRatingServiceGetUserRatingsStream(t *testing.T) {
	const accountID = uint(7)

	ids := []uint{30, 10, 20}
	redisErr := errors.New("redis unavailable")
	seedErr := errors.New("seed unavailable")
	dbErr := errors.New("database unavailable")

	t.Run("全部命中时不查询 DB", func(t *testing.T) {
		svc, repo, store, _ := newRatingStreamReadTest(t)
		store.On("GetStates", t.Context(), accountID, ids).Return(map[uint]int8{
			30: videomodel.StatusLike,
			10: videomodel.StatusDislike,
			20: videomodel.StatusNone,
		}, nil).Once()

		result, err := svc.GetUserRatings(t.Context(), accountID, ids)

		require.NoError(t, err)
		require.Equal(t, map[uint]int8{
			30: videomodel.StatusLike,
			10: videomodel.StatusDislike,
			20: videomodel.StatusNone,
		}, result)
		repo.AssertNotCalled(t, "GetRatings", mock.Anything, mock.Anything, mock.Anything)
		store.AssertNotCalled(t, "SeedStateIfAbsent", mock.Anything, mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("缺失的 ID 回填后返回", func(t *testing.T) {
		svc, repo, store, seeds := newRatingStreamReadTest(t)
		seeds10 := videomodel.RatingSeed{Status: videomodel.StatusDislike, Version: 3}
		seeds20 := videomodel.RatingSeed{Status: videomodel.StatusNone, Version: 0}

		store.On("GetStates", t.Context(), accountID, ids).Return(map[uint]int8{
			30: videomodel.StatusLike,
		}, nil).Once()
		seeds.On("GetRatingSeeds", t.Context(), accountID, []uint{10, 20}).
			Return(map[uint]videomodel.RatingSeed{
				10: seeds10,
				20: seeds20,
			}, nil).Once()
		store.On("SeedStateIfAbsent", t.Context(), accountID, uint(10), seeds10).
			Return(videomodel.RatingState{Status: videomodel.StatusDislike, Version: 3}, nil).Once()
		store.On("SeedStateIfAbsent", t.Context(), accountID, uint(20), seeds20).
			Return(videomodel.RatingState{Status: videomodel.StatusNone, Version: 0}, nil).Once()

		result, err := svc.GetUserRatings(t.Context(), accountID, ids)

		require.NoError(t, err)
		require.Equal(t, map[uint]int8{
			30: videomodel.StatusLike,
			10: videomodel.StatusDislike,
			20: videomodel.StatusNone,
		}, result)
		repo.AssertNotCalled(t, "GetRatings", mock.Anything, mock.Anything, mock.Anything)
	})

	t.Run("回填返回并发写入后的状态", func(t *testing.T) {
		svc, _, store, seeds := newRatingStreamReadTest(t)
		missed := []uint{10, 20}

		store.On("GetStates", t.Context(), accountID, missed).Return(map[uint]int8{}, nil).Once()
		seeds.On("GetRatingSeeds", t.Context(), accountID, missed).
			Return(map[uint]videomodel.RatingSeed{
				10: {Status: videomodel.StatusNone, Version: 0},
				20: {Status: videomodel.StatusLike, Version: 1},
			}, nil).Once()
		store.On("SeedStateIfAbsent", t.Context(), accountID, uint(10), videomodel.RatingSeed{}).
			Return(videomodel.RatingState{Status: videomodel.StatusNone, Version: 0}, nil).Once()
		store.On("SeedStateIfAbsent", t.Context(), accountID, uint(20), videomodel.RatingSeed{
			Status: videomodel.StatusLike, Version: 1,
		}).Return(videomodel.RatingState{
			Status: videomodel.StatusDislike, Version: 2,
		}, nil).Once()

		result, err := svc.GetUserRatings(t.Context(), accountID, missed)

		require.NoError(t, err)
		require.Equal(t, videomodel.StatusDislike, result[20], "应使用 Redis 回填后的当前状态")
	})

	t.Run("单个回填失败时用 DB 状态兜底", func(t *testing.T) {
		svc, _, store, seeds := newRatingStreamReadTest(t)
		missed := []uint{10, 20}
		seeds10 := videomodel.RatingSeed{Status: videomodel.StatusDislike, Version: 3}
		seeds20 := videomodel.RatingSeed{Status: videomodel.StatusLike, Version: 4}

		store.On("GetStates", t.Context(), accountID, missed).Return(map[uint]int8{}, nil).Once()
		seeds.On("GetRatingSeeds", t.Context(), accountID, missed).
			Return(map[uint]videomodel.RatingSeed{10: seeds10, 20: seeds20}, nil).Once()
		store.On("SeedStateIfAbsent", t.Context(), accountID, uint(10), seeds10).
			Return(videomodel.RatingState{}, redisErr).Once()
		store.On("SeedStateIfAbsent", t.Context(), accountID, uint(20), seeds20).
			Return(videomodel.RatingState{Status: videomodel.StatusLike, Version: 4}, nil).Once()

		result, err := svc.GetUserRatings(t.Context(), accountID, missed)

		require.NoError(t, err, "单个回填失败不应让整个请求失败")
		require.Equal(t, map[uint]int8{
			10: videomodel.StatusDislike,
			20: videomodel.StatusLike,
		}, result)
	})

	t.Run("seed 结果缺少 ID 时按 none 回填", func(t *testing.T) {
		svc, _, store, seeds := newRatingStreamReadTest(t)
		missed := []uint{10}

		store.On("GetStates", t.Context(), accountID, missed).Return(map[uint]int8{}, nil).Once()
		seeds.On("GetRatingSeeds", t.Context(), accountID, missed).
			Return(map[uint]videomodel.RatingSeed{}, nil).Once()
		store.On("SeedStateIfAbsent", t.Context(), accountID, uint(10), videomodel.RatingSeed{
			Status: videomodel.StatusNone,
		}).Return(videomodel.RatingState{Status: videomodel.StatusNone}, nil).Once()

		result, err := svc.GetUserRatings(t.Context(), accountID, missed)

		require.NoError(t, err)
		require.Equal(t, map[uint]int8{10: videomodel.StatusNone}, result)
	})

	t.Run("批量 seed 查询失败时返回错误", func(t *testing.T) {
		svc, _, store, seeds := newRatingStreamReadTest(t)

		store.On("GetStates", t.Context(), accountID, ids).Return(map[uint]int8{}, nil).Once()
		seeds.On("GetRatingSeeds", t.Context(), accountID, ids).
			Return(nil, seedErr).Once()

		result, err := svc.GetUserRatings(t.Context(), accountID, ids)

		require.ErrorIs(t, err, seedErr)
		require.Nil(t, result)
	})

	t.Run("State 读取失败时全量回落 DB", func(t *testing.T) {
		svc, repo, store, _ := newRatingStreamReadTest(t)
		store.On("GetStates", t.Context(), accountID, ids).
			Return(nil, redisErr).Once()
		repo.On("GetRatings", t.Context(), ids, accountID).Return(map[uint]int8{
			10: videomodel.StatusLike,
		}, nil).Once()

		result, err := svc.GetUserRatings(t.Context(), accountID, ids)

		require.NoError(t, err)
		require.Equal(t, map[uint]int8{10: videomodel.StatusLike}, result)
	})

	t.Run("Seeds 未装配时回落 DB", func(t *testing.T) {
		svc, repo, store := newRatingStreamReadTestWithoutSeeds(t)
		store.On("GetStates", t.Context(), accountID, ids).
			Return(map[uint]int8{30: videomodel.StatusLike}, nil).Once()
		repo.On("GetRatings", t.Context(), []uint{10, 20}, accountID).Return(map[uint]int8{
			10: videomodel.StatusDislike,
		}, nil).Once()

		result, err := svc.GetUserRatings(t.Context(), accountID, ids)

		require.NoError(t, err)
		require.Equal(t, map[uint]int8{
			30: videomodel.StatusLike,
			10: videomodel.StatusDislike,
			20: videomodel.StatusNone,
		}, result)
	})

	t.Run("Seeds 未装配且 DB 失败时返回错误", func(t *testing.T) {
		svc, repo, store := newRatingStreamReadTestWithoutSeeds(t)
		store.On("GetStates", t.Context(), accountID, ids).
			Return(map[uint]int8{}, nil).Once()
		repo.On("GetRatings", t.Context(), ids, accountID).
			Return(nil, dbErr).Once()

		result, err := svc.GetUserRatings(t.Context(), accountID, ids)

		require.ErrorIs(t, err, dbErr)
		require.Nil(t, result)
	})
}
