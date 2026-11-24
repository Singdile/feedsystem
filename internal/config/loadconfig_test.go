package config

import (
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

func validRatingConfig() RatingConfig {
	return RatingConfig{
		WriteMode:       RatingWriteModeLegacy,
		CommandShards:   1,
		ConsumerGroup:   "rating-db-workers",
		ClaimIdle:       60 * time.Second,
		PersistSLA:      30 * time.Second,
		RepairInterval:  5 * time.Second,
		RepairBatchSize: 100,
	}
}

func TestRatingConfigValidate(t *testing.T) {
	tests := []struct {
		name    string
		mutate  func(*RatingConfig)
		wantErr string
	}{
		{
			name: "legacy mode",
		},
		{
			name: "stream mode",
			mutate: func(cfg *RatingConfig) {
				cfg.WriteMode = RatingWriteModeStream
			},
		},
		{
			name: "invalid write mode",
			mutate: func(cfg *RatingConfig) {
				cfg.WriteMode = "dual"
			},
			wantErr: "invalid rating write mode",
		},
		{
			name: "zero command shards",
			mutate: func(cfg *RatingConfig) {
				cfg.CommandShards = 0
			},
			wantErr: "command_shards",
		},
		{
			name: "empty consumer group",
			mutate: func(cfg *RatingConfig) {
				cfg.ConsumerGroup = ""
			},
			wantErr: "consumer_group",
		},
		{
			name: "zero claim idle",
			mutate: func(cfg *RatingConfig) {
				cfg.ClaimIdle = 0
			},
			wantErr: "claim_idle",
		},
		{
			name: "zero persist SLA",
			mutate: func(cfg *RatingConfig) {
				cfg.PersistSLA = 0
			},
			wantErr: "persist_sla",
		},
		{
			name: "zero repair interval",
			mutate: func(cfg *RatingConfig) {
				cfg.RepairInterval = 0
			},
			wantErr: "repair_interval",
		},
		{
			name: "zero repair batch size",
			mutate: func(cfg *RatingConfig) {
				cfg.RepairBatchSize = 0
			},
			wantErr: "repair_batch_size",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := validRatingConfig()
			if tt.mutate != nil {
				tt.mutate(&cfg)
			}

			err := cfg.Validate()
			if tt.wantErr == "" {
				require.NoError(t, err)
				return
			}

			require.Error(t, err)
			require.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestRatingConfigUnmarshal(t *testing.T) {
	const input = `
rating:
  write_mode: legacy
  command_shards: 1
  consumer_group: rating-db-workers
  claim_idle: 60s
  persist_sla: 30s
  repair_interval: 5s
  repair_batch_size: 100
`

	v := viper.New()
	v.SetConfigType("yaml")
	require.NoError(t, v.ReadConfig(strings.NewReader(input)))

	var cfg Config
	require.NoError(t, v.Unmarshal(&cfg))
	require.NoError(t, cfg.RatingConfig.Validate())

	require.Equal(t, RatingWriteModeLegacy, cfg.RatingConfig.WriteMode)
	require.Equal(t, 1, cfg.RatingConfig.CommandShards)
	require.Equal(t, "rating-db-workers", cfg.RatingConfig.ConsumerGroup)
	require.Equal(t, 60*time.Second, cfg.RatingConfig.ClaimIdle)
	require.Equal(t, 30*time.Second, cfg.RatingConfig.PersistSLA)
	require.Equal(t, 5*time.Second, cfg.RatingConfig.RepairInterval)
	require.Equal(t, 100, cfg.RatingConfig.RepairBatchSize)
}
