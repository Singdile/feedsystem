package video

import (
	"feedsystem/internal/config"
	"feedsystem/internal/data"
	outboxmodel "feedsystem/internal/model/outbox"
	"feedsystem/internal/model/video"
	"fmt"
	"net"
	"strconv"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// 测试ratingRepo 在真实 DB 上 SetRating 的行为是否正确

func newTestRedis(t *testing.T) (*data.RedisClient, *miniredis.Miniredis) {
	t.Helper()

	mr := miniredis.RunT(t)
	host, portStr, _ := net.SplitHostPort(mr.Addr())

	port, _ := strconv.Atoi(portStr)
	cache, err := data.NewRedis(config.RedisConfig{
		Host: host,
		Port: port,
	})
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = cache.Close()
	})

	return cache, mr
}

// newTestDB 建立测试使用的临时数据库
func newTestDB(t *testing.T) *gorm.DB {
	t.Helper()
	base := config.DBConfig{
		User:     "root",
		Password: "123456",
		Host:     "localhost",
		Port:     3306,
		Dbname:   "mysql",
	}

	admin, err := data.NewDB(base) // 连接系统数据库
	if err != nil {
		t.Skipf("mysql 不可达，跳过集成测试:%v", err)
	}

	name := fmt.Sprintf("feedtest_rating_%d", time.Now().UnixNano())
	base.Dbname = name                                            // 临时库
	require.NoError(t, admin.Exec("CREATE DATABASE "+name).Error) //建立测试库
	data.CloseDB(admin)                                           // 关闭系统库的连接

	db, err := data.NewDB(base) // 临时库建立连接
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&video.Video{}, &video.VideoRating{}, &video.Comment{}, &outboxmodel.RatingOutbox{}))

	t.Cleanup(func() {
		data.CloseDB(db)
		if a, e := data.NewDB(base); e == nil {
			a.Exec("DROP DATABASE " + name)
			data.CloseDB(a)
		}
	})

	return db
}

// 插入预设的videos表中的行
func seedVideo(t *testing.T, db *gorm.DB, origin video.Video) {
	t.Helper()
	db.Model(&video.Video{}).Create(&origin)
}

// 插入预设的video_ratings表中的行
func TestGetRatingSeed(t *testing.T) {
	db := newTestDB(t)
	repo := NewRatingRepo(db)

	t.Run("无记录时返回 none/0", func(t *testing.T) {
		seed, err := repo.GetRatingSeed(t.Context(), 7, 10)

		require.NoError(t, err)
		require.Equal(t, video.RatingSeed{
			Status:  video.StatusNone,
			Version: 0,
		}, seed)
	})

	t.Run("返回 DB 中的状态与版本", func(t *testing.T) {
		require.NoError(t, db.Create(&video.VideoRating{
			VideoID:   10,
			AccountID: 7,
			Status:    video.StatusLike,
			Version:   12,
		}).Error)

		seed, err := repo.GetRatingSeed(t.Context(), 7, 10)

		require.NoError(t, err)
		require.Equal(t, video.RatingSeed{
			Status:  video.StatusLike,
			Version: 12,
		}, seed)
	})

	t.Run("参数非法时返回错误", func(t *testing.T) {
		for _, tc := range []struct {
			name      string
			accountID uint
			videoID   uint
		}{
			{name: "zero account", accountID: 0, videoID: 10},
			{name: "zero video", accountID: 7, videoID: 0},
		} {
			t.Run(tc.name, func(t *testing.T) {
				seed, err := repo.GetRatingSeed(t.Context(), tc.accountID, tc.videoID)

				require.Error(t, err)
				require.Equal(t, video.RatingSeed{}, seed)
			})
		}
	})
}
