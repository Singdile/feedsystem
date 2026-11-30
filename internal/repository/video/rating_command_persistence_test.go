package video

import (
	"sync"
	"testing"

	modelvideo "feedsystem/internal/model/video"

	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestNewRatingCommandPersistence(t *testing.T) {
	store, err := NewRatingCommandPersistence(nil, nil)
	require.Error(t, err)
	require.Nil(t, store)

	db := newTestDB(t)
	store, err = NewRatingCommandPersistence(db, nil)
	require.NoError(t, err)
	require.NotNil(t, store)
}

func TestRatingCommandPersistenceStateTransitions(t *testing.T) {
	db, store := newRatingCommandPersistenceTest(t)

	tests := []struct {
		name           string
		videoID        uint
		accountID      uint
		oldStatus      int8
		oldVersion     int64
		newStatus      int8
		newVersion     int64
		initialLike    uint
		initialDislike uint
		wantLike       uint
		wantDislike    uint
		wantChanged    bool
	}{
		{
			name:           "none to like",
			videoID:        101,
			accountID:      201,
			oldStatus:      modelvideo.StatusNone,
			newStatus:      modelvideo.StatusLike,
			newVersion:     1,
			initialLike:    3,
			initialDislike: 4,
			wantLike:       4,
			wantDislike:    4,
			wantChanged:    true,
		},
		{
			name:           "none to dislike",
			videoID:        102,
			accountID:      202,
			oldStatus:      modelvideo.StatusNone,
			newStatus:      modelvideo.StatusDislike,
			newVersion:     1,
			initialLike:    3,
			initialDislike: 4,
			wantLike:       3,
			wantDislike:    5,
			wantChanged:    true,
		},
		{
			name:           "like to none keeps tombstone",
			videoID:        103,
			accountID:      203,
			oldStatus:      modelvideo.StatusLike,
			oldVersion:     1,
			newStatus:      modelvideo.StatusNone,
			newVersion:     2,
			initialLike:    3,
			initialDislike: 4,
			wantLike:       2,
			wantDislike:    4,
			wantChanged:    true,
		},
		{
			name:           "like to dislike",
			videoID:        104,
			accountID:      204,
			oldStatus:      modelvideo.StatusLike,
			oldVersion:     1,
			newStatus:      modelvideo.StatusDislike,
			newVersion:     2,
			initialLike:    3,
			initialDislike: 4,
			wantLike:       2,
			wantDislike:    5,
			wantChanged:    true,
		},
		{
			name:           "dislike to like",
			videoID:        105,
			accountID:      205,
			oldStatus:      modelvideo.StatusDislike,
			oldVersion:     1,
			newStatus:      modelvideo.StatusLike,
			newVersion:     2,
			initialLike:    3,
			initialDislike: 4,
			wantLike:       4,
			wantDislike:    3,
			wantChanged:    true,
		},
		{
			name:           "dislike to none keeps tombstone",
			videoID:        106,
			accountID:      206,
			oldStatus:      modelvideo.StatusDislike,
			oldVersion:     1,
			newStatus:      modelvideo.StatusNone,
			newVersion:     2,
			initialLike:    3,
			initialDislike: 4,
			wantLike:       3,
			wantDislike:    3,
			wantChanged:    true,
		},
		{
			name:           "same status only advances version",
			videoID:        107,
			accountID:      207,
			oldStatus:      modelvideo.StatusLike,
			oldVersion:     3,
			newStatus:      modelvideo.StatusLike,
			newVersion:     8,
			initialLike:    3,
			initialDislike: 4,
			wantLike:       3,
			wantDislike:    4,
			wantChanged:    false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			seedVideo(t, db, modelvideo.Video{
				ID:            tt.videoID,
				AuthorID:      tt.videoID,
				LikedCount:    tt.initialLike,
				DislikedCount: tt.initialDislike,
			})
			if tt.oldVersion > 0 {
				require.NoError(t, db.Create(&modelvideo.VideoRating{
					VideoID:   tt.videoID,
					AccountID: tt.accountID,
					Status:    tt.oldStatus,
					Version:   tt.oldVersion,
				}).Error)
			}

			result, err := store.Persist(t.Context(), modelvideo.RatingCommand{
				EventID:   RatingCommandEventID(tt.accountID, tt.videoID, tt.newVersion),
				AccountID: tt.accountID,
				VideoID:   tt.videoID,
				Status:    tt.newStatus,
				Version:   tt.newVersion,
			})

			require.NoError(t, err)
			require.Equal(t, modelvideo.RatingPersisted{
				Applied:        true,
				PreviousStatus: tt.oldStatus,
				Status:         tt.newStatus,
				Version:        tt.newVersion,
			}, result)
			require.Equal(t, tt.wantChanged, result.Ischanged())
			requirePersistedRating(
				t,
				db,
				tt.videoID,
				tt.accountID,
				tt.newStatus,
				tt.newVersion,
				tt.wantLike,
				tt.wantDislike,
			)
		})
	}
}

func TestRatingCommandPersistenceSkipsDuplicateAndStaleVersions(t *testing.T) {
	db, store := newRatingCommandPersistenceTest(t)
	const videoID = uint(120)
	const accountID = uint(220)
	seedVideo(t, db, modelvideo.Video{
		ID:            videoID,
		AuthorID:      videoID,
		LikedCount:    5,
		DislikedCount: 2,
	})
	require.NoError(t, db.Create(&modelvideo.VideoRating{
		VideoID:   videoID,
		AccountID: accountID,
		Status:    modelvideo.StatusLike,
		Version:   5,
	}).Error)

	tests := []struct {
		name    string
		status  int8
		version int64
	}{
		{name: "duplicate version with different status", status: modelvideo.StatusDislike, version: 5},
		{name: "stale version with different status", status: modelvideo.StatusDislike, version: 4},
		{name: "stale version with same status", status: modelvideo.StatusLike, version: 3},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := store.Persist(t.Context(), modelvideo.RatingCommand{
				EventID:   RatingCommandEventID(accountID, videoID, tt.version),
				AccountID: accountID,
				VideoID:   videoID,
				Status:    tt.status,
				Version:   tt.version,
			})

			require.NoError(t, err)
			require.Equal(t, modelvideo.RatingPersisted{
				Applied:        false,
				PreviousStatus: modelvideo.StatusLike,
				Status:         modelvideo.StatusLike,
				Version:        5,
			}, result)
			require.False(t, result.Ischanged())
			requirePersistedRating(
				t,
				db,
				videoID,
				accountID,
				modelvideo.StatusLike,
				5,
				5,
				2,
			)
		})
	}
}

func TestRatingCommandPersistenceRejectsInvalidInputWithoutWriting(t *testing.T) {
	db, store := newRatingCommandPersistenceTest(t)

	tests := []struct {
		name    string
		command modelvideo.RatingCommand
	}{
		{
			name: "missing account id",
			command: modelvideo.RatingCommand{
				VideoID: 1,
				Status:  modelvideo.StatusLike,
				Version: 1,
			},
		},
		{
			name: "missing video id",
			command: modelvideo.RatingCommand{
				AccountID: 1,
				Status:    modelvideo.StatusLike,
				Version:   1,
			},
		},
		{
			name: "zero version",
			command: modelvideo.RatingCommand{
				AccountID: 1,
				VideoID:   1,
				Status:    modelvideo.StatusLike,
			},
		},
		{
			name: "negative version",
			command: modelvideo.RatingCommand{
				AccountID: 1,
				VideoID:   1,
				Status:    modelvideo.StatusLike,
				Version:   -1,
			},
		},
		{
			name: "invalid status",
			command: modelvideo.RatingCommand{
				AccountID: 1,
				VideoID:   1,
				Status:    2,
				Version:   1,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result, err := store.Persist(t.Context(), tt.command)
			require.Error(t, err)
			require.Equal(t, modelvideo.RatingPersisted{}, result)
		})
	}

	var ratings int64
	require.NoError(t, db.Model(&modelvideo.VideoRating{}).Count(&ratings).Error)
	require.Zero(t, ratings)
}

func TestRatingCommandPersistenceRejectsMissingVideoAndRollsBackTombstone(t *testing.T) {
	db, store := newRatingCommandPersistenceTest(t)

	result, err := store.Persist(t.Context(), modelvideo.RatingCommand{
		EventID:   RatingCommandEventID(1, 999, 1),
		AccountID: 1,
		VideoID:   999,
		Status:    modelvideo.StatusNone,
		Version:   1,
	})

	require.Error(t, err)
	require.Equal(t, modelvideo.RatingPersisted{}, result)
	var ratings int64
	require.NoError(t, db.Model(&modelvideo.VideoRating{}).
		Where("video_id = ? AND account_id = ?", 999, 1).
		Count(&ratings).Error)
	require.Zero(t, ratings)
}

func TestRatingCommandPersistenceRollsBackRatingWhenCountUpdateFails(t *testing.T) {
	db, store := newRatingCommandPersistenceTest(t)
	const videoID = uint(130)
	const accountID = uint(230)
	seedVideo(t, db, modelvideo.Video{
		ID:            videoID,
		AuthorID:      videoID,
		LikedCount:    2,
		DislikedCount: 3,
	})
	require.NoError(t, db.Exec(`
CREATE TRIGGER fail_rating_count_update
BEFORE UPDATE ON videos
FOR EACH ROW
SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'forced count update failure'
`).Error)

	result, err := store.Persist(t.Context(), modelvideo.RatingCommand{
		EventID:   RatingCommandEventID(accountID, videoID, 1),
		AccountID: accountID,
		VideoID:   videoID,
		Status:    modelvideo.StatusLike,
		Version:   1,
	})

	require.Error(t, err)
	require.Equal(t, modelvideo.RatingPersisted{}, result)
	var ratings int64
	require.NoError(t, db.Model(&modelvideo.VideoRating{}).
		Where("video_id = ? AND account_id = ?", videoID, accountID).
		Count(&ratings).Error)
	require.Zero(t, ratings, "tombstone and rating update must roll back with count update")
	var persistedVideo modelvideo.Video
	require.NoError(t, db.First(&persistedVideo, videoID).Error)
	require.Equal(t, uint(2), persistedVideo.LikedCount)
	require.Equal(t, uint(3), persistedVideo.DislikedCount)
}

func TestRatingCommandPersistenceConcurrentFirstWritesConverge(t *testing.T) {
	db, store := newRatingCommandPersistenceTest(t)
	const videoID = uint(140)
	const accountID = uint(240)
	seedVideo(t, db, modelvideo.Video{ID: videoID, AuthorID: videoID})

	commands := []modelvideo.RatingCommand{
		{
			EventID:   RatingCommandEventID(accountID, videoID, 1),
			AccountID: accountID,
			VideoID:   videoID,
			Status:    modelvideo.StatusLike,
			Version:   1,
		},
		{
			EventID:   RatingCommandEventID(accountID, videoID, 2),
			AccountID: accountID,
			VideoID:   videoID,
			Status:    modelvideo.StatusDislike,
			Version:   2,
		},
	}

	start := make(chan struct{})
	results := make([]modelvideo.RatingPersisted, len(commands))
	errs := make([]error, len(commands))
	var wg sync.WaitGroup
	wg.Add(len(commands))
	for i := range commands {
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = store.Persist(t.Context(), commands[i])
		}(i)
	}
	close(start)
	wg.Wait()

	for i := range errs {
		require.NoError(t, errs[i], "command %d result=%+v", i, results[i])
	}
	var ratingRows int64
	require.NoError(t, db.Model(&modelvideo.VideoRating{}).
		Where("video_id = ? AND account_id = ?", videoID, accountID).
		Count(&ratingRows).Error)
	require.Equal(t, int64(1), ratingRows)
	requirePersistedRating(
		t,
		db,
		videoID,
		accountID,
		modelvideo.StatusDislike,
		2,
		0,
		1,
	)
}

func newRatingCommandPersistenceTest(
	t *testing.T,
) (*gorm.DB, *ratingCommandPersistence) {
	t.Helper()
	db := newTestDB(t)
	store, err := NewRatingCommandPersistence(db, nil)
	require.NoError(t, err)
	return db, store
}

func requirePersistedRating(
	t *testing.T,
	db *gorm.DB,
	videoID uint,
	accountID uint,
	wantStatus int8,
	wantVersion int64,
	wantLike uint,
	wantDislike uint,
) {
	t.Helper()

	var rating modelvideo.VideoRating
	require.NoError(t, db.Where(
		"video_id = ? AND account_id = ?",
		videoID,
		accountID,
	).First(&rating).Error)
	require.Equal(t, wantStatus, rating.Status)
	require.Equal(t, wantVersion, rating.Version)

	var persistedVideo modelvideo.Video
	require.NoError(t, db.First(&persistedVideo, videoID).Error)
	require.Equal(t, wantLike, persistedVideo.LikedCount)
	require.Equal(t, wantDislike, persistedVideo.DislikedCount)
}
