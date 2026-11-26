package video

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestNewRatingKeySpace(t *testing.T) {
	tests := []struct {
		name          string
		commandShards int
		wantErr       bool
	}{
		{name: "negative shards", commandShards: -1, wantErr: true},
		{name: "zero shards", commandShards: 0, wantErr: true},
		{name: "single shard", commandShards: 1},
		{name: "multiple shards", commandShards: 16},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			keySpace, err := NewRatingKeySpace(tt.commandShards)
			if tt.wantErr {
				require.Error(t, err)
				require.True(t, errors.Is(err, ErrInvalidRatingCommandShards))
				return
			}

			require.NoError(t, err)
			require.Equal(t, uint32(tt.commandShards), keySpace.commandShards)
		})
	}
}

func TestRatingKeySpaceSingleShard(t *testing.T) {
	keySpace, err := NewRatingKeySpace(1)
	require.NoError(t, err)

	tests := []struct {
		accountID uint
		videoID   uint
	}{
		{accountID: 7, videoID: 10},
		{accountID: 8, videoID: 10},
		{accountID: 100, videoID: 20},
	}

	for _, tt := range tests {
		require.Equal(t, uint32(0), keySpace.Shard(tt.accountID, tt.videoID))
	}
}

func TestRatingKeySpaceKeysFor(t *testing.T) {
	keySpace, err := NewRatingKeySpace(1)
	require.NoError(t, err)

	keys, err := keySpace.KeysFor(7, 10)
	require.NoError(t, err)
	require.Equal(t, RatingRedisKeys{
		RatingShardKeys: RatingShardKeys{
			Shard:          0,
			CommandStream:  "rating:{r0}:commands",
			PersistPending: "rating:{r0}:persist-pending",
			FailedStream:   "rating:{r0}:commands:failed",
		},
		State:         "rating:{r0}:state:7:10",
		PendingMember: "7:10",
	}, keys)
}

func TestRatingKeySpaceKeysForRejectsInvalidIDs(t *testing.T) {
	keySpace, err := NewRatingKeySpace(1)
	require.NoError(t, err)

	tests := []struct {
		name      string
		accountID uint
		videoID   uint
	}{
		{name: "missing account id", accountID: 0, videoID: 10},
		{name: "missing video id", accountID: 7, videoID: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := keySpace.KeysFor(tt.accountID, tt.videoID)
			require.Error(t, err)
		})
	}
}

func TestRatingKeySpaceShardIsStableAndInRange(t *testing.T) {
	const shardCount = 16

	keySpace, err := NewRatingKeySpace(shardCount)
	require.NoError(t, err)

	want := keySpace.Shard(7, 10)
	for range 100 {
		require.Equal(t, want, keySpace.Shard(7, 10))
	}

	seen := make(map[uint32]struct{})
	for accountID := uint(1); accountID <= 1000; accountID++ {
		shard := keySpace.Shard(accountID, 10)
		require.Less(t, shard, uint32(shardCount))
		seen[shard] = struct{}{}
	}

	require.Greater(t, len(seen), 1)
}

func TestRatingKeySpaceKeysForShard(t *testing.T) {
	keySpace, err := NewRatingKeySpace(4)
	require.NoError(t, err)

	tests := []struct {
		name  string
		shard uint32
		want  RatingShardKeys
	}{
		{
			name:  "first shard",
			shard: 0,
			want: RatingShardKeys{
				Shard:          0,
				CommandStream:  "rating:{r0}:commands",
				PersistPending: "rating:{r0}:persist-pending",
				FailedStream:   "rating:{r0}:commands:failed",
			},
		},
		{
			name:  "last shard",
			shard: 3,
			want: RatingShardKeys{
				Shard:          3,
				CommandStream:  "rating:{r3}:commands",
				PersistPending: "rating:{r3}:persist-pending",
				FailedStream:   "rating:{r3}:commands:failed",
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			keys, err := keySpace.KeysForShard(tt.shard)
			require.NoError(t, err)
			require.Equal(t, tt.want, keys)
		})
	}
}

func TestRatingKeySpaceKeysForShardRejectsOutOfRange(t *testing.T) {
	keySpace, err := NewRatingKeySpace(4)
	require.NoError(t, err)

	for _, shard := range []uint32{4, 5, 100} {
		_, err := keySpace.KeysForShard(shard)
		require.Error(t, err)
	}
}

func TestRatingKeySpaceKeysForMatchesShardKeys(t *testing.T) {
	keySpace, err := NewRatingKeySpace(16)
	require.NoError(t, err)

	keys, err := keySpace.KeysFor(7, 10)
	require.NoError(t, err)

	shardKeys, err := keySpace.KeysForShard(keys.Shard)
	require.NoError(t, err)

	require.Equal(t, shardKeys, keys.RatingShardKeys)
	require.Equal(t, keys.CommandStream, shardKeys.CommandStream)
	require.Equal(t, keys.PersistPending, shardKeys.PersistPending)
	require.Equal(t, keys.FailedStream, shardKeys.FailedStream)
}

func TestRatingCommandEventID(t *testing.T) {
	const want = "rating:7:10:42"

	require.Equal(t, want, RatingCommandEventID(7, 10, 42))
	require.Equal(t, want, RatingCommandEventID(7, 10, 42))
}
