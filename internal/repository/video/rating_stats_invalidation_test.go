package video

import (
	"testing"

	modelvideo "feedsystem/internal/model/video"

	"github.com/stretchr/testify/require"
)

func TestRatingCommandPersistenceInvalidatesStatsCache(t *testing.T) {
	db := newTestDB(t)
	cache, mr := newTestRedis(t)
	store, err := NewRatingCommandPersistence(db, cache)
	require.NoError(t, err)

	seedVideo(t, db, modelvideo.Video{ID: 501, AuthorID: 1})
	key := cache.Key("video:stats:%d", 501)
	mr.Set(key, `{"liked_count":9,"disliked_count":9}`)

	result, err := store.Persist(t.Context(), modelvideo.RatingCommand{
		AccountID: 601,
		VideoID:   501,
		Status:    modelvideo.StatusLike,
		Version:   1,
	})

	require.NoError(t, err)
	require.True(t, result.Applied)
	require.False(t, mr.Exists(key), "状态变化后应删除 stats 缓存")
}

func TestRatingCommandPersistenceKeepsStatsOnDuplicate(t *testing.T) {
	db := newTestDB(t)
	cache, mr := newTestRedis(t)
	store, err := NewRatingCommandPersistence(db, cache)
	require.NoError(t, err)

	seedVideo(t, db, modelvideo.Video{ID: 502, AuthorID: 1})
	command := modelvideo.RatingCommand{
		AccountID: 602,
		VideoID:   502,
		Status:    modelvideo.StatusLike,
		Version:   1,
	}

	_, err = store.Persist(t.Context(), command)
	require.NoError(t, err)

	key := cache.Key("video:stats:%d", 502)
	mr.Set(key, `{"liked_count":1,"disliked_count":0}`)

	duplicate, err := store.Persist(t.Context(), command)
	require.NoError(t, err)
	require.False(t, duplicate.Applied)
	require.True(t, mr.Exists(key), "重复版本不应删除 stats 缓存")
}

func TestRatingCommandPersistenceKeepsStatsWhenStatusUnchanged(t *testing.T) {
	db := newTestDB(t)
	cache, mr := newTestRedis(t)
	store, err := NewRatingCommandPersistence(db, cache)
	require.NoError(t, err)

	seedVideo(t, db, modelvideo.Video{ID: 503, AuthorID: 1})
	require.NoError(t, db.Create(&modelvideo.VideoRating{
		VideoID:   503,
		AccountID: 603,
		Status:    modelvideo.StatusLike,
		Version:   3,
	}).Error)

	key := cache.Key("video:stats:%d", 503)
	mr.Set(key, `{"liked_count":1,"disliked_count":0}`)

	result, err := store.Persist(t.Context(), modelvideo.RatingCommand{
		AccountID: 603,
		VideoID:   503,
		Status:    modelvideo.StatusLike,
		Version:   8,
	})

	require.NoError(t, err)
	require.True(t, result.Applied)
	require.False(t, result.Ischanged())
	require.True(t, mr.Exists(key), "状态未变化不应删除 stats 缓存")
}

func TestRatingCommandPersistenceSucceedsWhenStatsDeleteFails(t *testing.T) {
	db := newTestDB(t)
	cache, mr := newTestRedis(t)
	store, err := NewRatingCommandPersistence(db, cache)
	require.NoError(t, err)

	seedVideo(t, db, modelvideo.Video{ID: 504, AuthorID: 1})
	mr.Set(cache.Key("video:stats:%d", 504), `{"liked_count":0,"disliked_count":0}`)

	mr.SetError("redis down")

	result, err := store.Persist(t.Context(), modelvideo.RatingCommand{
		AccountID: 604,
		VideoID:   504,
		Status:    modelvideo.StatusLike,
		Version:   1,
	})

	require.NoError(t, err)
	require.True(t, result.Applied)
}

func TestRatingCommandPersistenceWithNilCache(t *testing.T) {
	db := newTestDB(t)
	store, err := NewRatingCommandPersistence(db, nil)
	require.NoError(t, err)

	seedVideo(t, db, modelvideo.Video{ID: 505, AuthorID: 1})

	result, err := store.Persist(t.Context(), modelvideo.RatingCommand{
		AccountID: 605,
		VideoID:   505,
		Status:    modelvideo.StatusLike,
		Version:   1,
	})

	require.NoError(t, err)
	require.True(t, result.Applied)
}
