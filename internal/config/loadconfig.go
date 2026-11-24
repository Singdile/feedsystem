// Package config 用于从配置文件中加载配置
package config

import (
	"errors"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/spf13/viper"
)

const (
	RatingWriteModeLegacy = "legacy"
	RatingWriteModeStream = "stream"
)

// Config 总配置
type Config struct {
	AppConfig      AppConfig      `mapstructure:"app"`
	DBConfig       DBConfig       `mapstructure:"db"`
	RedisConfig    RedisConfig    `mapstructure:"redis"`
	RabbitMQConfig RabbitMQConfig `mapstructure:"rabbitmq"`
	MinIOConfig    MinIOConfig    `mapstructure:"minio"`
	JwtConfig      JwtConfig      `mapstructure:"jwt"`
	RatingConfig   RatingConfig   `mapstructure:"rating"`
}

// AppConfig 应用自身的配置
type AppConfig struct {
	Appname string `mapstructure:"appname"`
	Version string `mapstructure:"version"`
	Port    int    `mapstructure:"port"`
}

// DBConfig 数据库配置
type DBConfig struct {
	User     string `mapstructure:"user"`
	Password string `mapstructure:"password"`
	Host     string `mapstructure:"host"`
	Port     int    `mapstructure:"port"`
	Dbname   string `mapstructure:"dbname"`
	// 连接池
	MaxOpenConns    int           `mapstructure:"max_open_conns"`
	MaxIdleConns    int           `mapstructure:"max_idle_conns"`
	ConnMaxLifetime time.Duration `mapstructure:"conn_max_lifetime"`
	ConnMaxIdleTime time.Duration `mapstructure:"conn_max_idle_time"`
}

// RedisConfig 缓存配置
type RedisConfig struct {
	Host     string `mapstructure:"host"`
	Port     int    `mapstructure:"port"`
	Password string `mapstructure:"password"`
	DB       int    `mapstructure:"db"`
}

// RabbitMQConfig 消息队列配置
type RabbitMQConfig struct {
	Host     string `mapstructure:"host"`
	Port     int    `mapstructure:"port"`
	Username string `mapstructure:"username"`
	Password string `mapstructure:"password"`
}

type MinIOConfig struct {
	Endpoint  string `mapstructure:"endpoint"`
	AccessKey string `mapstructure:"accesskey"`
	SecretKey string `mapstructure:"secretkey"`
	UseSSL    bool   `mapstructure:"usessl"`
	Bucket    string `mapstructure:"bucket"`
}

type RatingConfig struct {
	WriteMode       string        `mapstructure:"write_mode"`
	CommandShards   int           `mapstructure:"command_shards"`
	ConsumerGroup   string        `mapstructure:"consumer_group"`
	ClaimIdle       time.Duration `mapstructure:"claim_idle"`
	PersistSLA      time.Duration `mapstructure:"persist_sla"`
	RepairInterval  time.Duration `mapstructure:"repair_interval"`
	RepairBatchSize int           `mapstructure:"repair_batch_size"`
}

func (c RatingConfig) Validate() error {
	switch c.WriteMode {
	case RatingWriteModeLegacy, RatingWriteModeStream:
	default:
		return fmt.Errorf("invalid rating write mode %q", c.WriteMode)
	}

	if c.CommandShards <= 0 {
		return errors.New("rating command_shards must be greater than zero")
	}
	if c.ConsumerGroup == "" {
		return errors.New("rating consumer_group cannot be empty")
	}
	if c.ClaimIdle <= 0 {
		return errors.New("rating claim_idle must be greater than zero")
	}
	if c.PersistSLA <= 0 {
		return errors.New("rating persist_sla must be greater than zero")
	}
	if c.RepairInterval <= 0 {
		return errors.New("rating repair_interval must be greater than zero")
	}
	if c.RepairBatchSize <= 0 {
		return errors.New("rating repair_batch_size must be greater than zero")
	}

	return nil
}

type JwtConfig struct {
	Secret string `mapstructure:"secret"`
}

// Conf 全局配置变量
var Conf *Config

// Init 默认读取默认配置文件，可以通过启动传递参数指定配置文件
func Init() error {
	env := os.Getenv("FEED_ENV")

	if env == "" {
		env = "dev"
	}

	name := "config"
	if env == "prod" {
		name = "config.prod"
	}

	// viper 基础配置
	viper.SetConfigName(name)        // 配置文件名，不带后缀. 不是模糊查找
	viper.SetConfigType("yaml")      // 文件类型 yaml, 即 config.yaml
	viper.AddConfigPath("./configs") // 查找 configs 文件夹

	// 读取配置文件
	if err := viper.ReadInConfig(); err != nil {
		return fmt.Errorf("load config failed,err:%v", err)
	}

	// 反序列化到Conf
	Conf = new(Config) //必须分配空间，否则是空指针
	if err := viper.Unmarshal(Conf); err != nil {
		return fmt.Errorf("unmarshal config failed,err: %v", err)
	}

	if err := Conf.RatingConfig.Validate(); err != nil {
		return fmt.Errorf("validate rating config: %w", err)
	}

	log.Printf("[config] load successfully,%#v", Conf)
	return nil
}
