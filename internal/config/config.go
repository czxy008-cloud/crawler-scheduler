package config

import (
	"fmt"
	"sync"

	"github.com/spf13/viper"
)

type Config struct {
	Server    ServerConfig    `mapstructure:"server"`
	MySQL     MySQLConfig     `mapstructure:"mysql"`
	Redis     RedisConfig     `mapstructure:"redis"`
	Scheduler SchedulerConfig `mapstructure:"scheduler"`
	Monitor   MonitorConfig   `mapstructure:"monitor"`
}

type ServerConfig struct {
	Host string `mapstructure:"host"`
	Port int    `mapstructure:"port"`
	Mode string `mapstructure:"mode"`
}

type MySQLConfig struct {
	Host            string `mapstructure:"host"`
	Port            int    `mapstructure:"port"`
	Username        string `mapstructure:"username"`
	Password        string `mapstructure:"password"`
	Database        string `mapstructure:"database"`
	Charset         string `mapstructure:"charset"`
	MaxOpenConns    int    `mapstructure:"max_open_conns"`
	MaxIdleConns    int    `mapstructure:"max_idle_conns"`
	ConnMaxLifetime int    `mapstructure:"conn_max_lifetime"`
}

type RedisConfig struct {
	Host            string `mapstructure:"host"`
	Port            int    `mapstructure:"port"`
	Password        string `mapstructure:"password"`
	DB              int    `mapstructure:"db"`
	PoolSize        int    `mapstructure:"pool_size"`
	MinIdleConns    int    `mapstructure:"min_idle_conns"`
	DialTimeout     int    `mapstructure:"dial_timeout"`
	ReadTimeout     int    `mapstructure:"read_timeout"`
	WriteTimeout    int    `mapstructure:"write_timeout"`
}

type SchedulerConfig struct {
	TaskQueueKey      string `mapstructure:"task_queue_key"`
	VisitedSetKey     string `mapstructure:"visited_set_key"`
	ProcessingSetKey  string `mapstructure:"processing_set_key"`
	MetricsKey        string `mapstructure:"metrics_key"`
	ScanIntervalSec   int    `mapstructure:"scan_interval_sec"`
	WorkerPoolSize    int    `mapstructure:"worker_pool_size"`
}

type MonitorConfig struct {
	AlertThresholdFailRate float64 `mapstructure:"alert_threshold_fail_rate"`
	AlertEmail             string  `mapstructure:"alert_email"`
	AutoIsolate            bool    `mapstructure:"auto_isolate"`
	IsolationThreshold     int     `mapstructure:"isolation_threshold"`
}

var (
	globalConfig *Config
	once         sync.Once
)

func Load(path string) (*Config, error) {
	var err error
	once.Do(func() {
		v := viper.New()
		v.SetConfigFile(path)
		v.SetConfigType("yaml")

		v.AutomaticEnv()

		err = v.ReadInConfig()
		if err != nil {
			err = fmt.Errorf("read config file failed: %w", err)
			return
		}

		globalConfig = &Config{}
		err = v.Unmarshal(globalConfig)
		if err != nil {
			err = fmt.Errorf("unmarshal config failed: %w", err)
		}
	})
	return globalConfig, err
}

func Get() *Config {
	return globalConfig
}

func (m MySQLConfig) DSN() string {
	return fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=%s&parseTime=True&loc=Local",
		m.Username, m.Password, m.Host, m.Port, m.Database, m.Charset)
}

func (r RedisConfig) Addr() string {
	return fmt.Sprintf("%s:%d", r.Host, r.Port)
}

func (s ServerConfig) Addr() string {
	return fmt.Sprintf("%s:%d", s.Host, s.Port)
}
