package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"time"

	"crawler-scheduler/internal/config"

	"github.com/go-redis/redis/v8"
)

var (
	redisOnce sync.Once
	redisClient *redis.Client
	ctx = context.Background()
)

type CrawlJob struct {
	TaskID    uint64 `json:"task_id"`
	URL       string `json:"url"`
	URLHash   string `json:"url_hash"`
	Retry     int    `json:"retry"`
	Priority  int    `json:"priority"`
	EnqueueAt int64  `json:"enqueue_at"`
}

type RedisClient struct {
	client     *redis.Client
	cfg        *config.SchedulerConfig
}

func InitRedis(cfg *config.RedisConfig) error {
	var err error
	redisOnce.Do(func() {
		redisClient = redis.NewClient(&redis.Options{
			Addr:         cfg.Addr(),
			Password:     cfg.Password,
			DB:           cfg.DB,
			PoolSize:     cfg.PoolSize,
			MinIdleConns: cfg.MinIdleConns,
			DialTimeout:  time.Duration(cfg.DialTimeout) * time.Millisecond,
			ReadTimeout:  time.Duration(cfg.ReadTimeout) * time.Millisecond,
			WriteTimeout: time.Duration(cfg.WriteTimeout) * time.Millisecond,
		})

		err = redisClient.Ping(ctx).Err()
		if err != nil {
			err = fmt.Errorf("ping redis failed: %w", err)
			return
		}
		fmt.Println("Redis connected successfully")
	})
	return err
}

func NewRedisClient(cfg *config.SchedulerConfig) *RedisClient {
	return &RedisClient{
		client: redisClient,
		cfg:    cfg,
	}
}

func (r *RedisClient) GetRawClient() *redis.Client {
	return redisClient
}

func (r *RedisClient) Close() error {
	if redisClient != nil {
		return redisClient.Close()
	}
	return nil
}

func (r *RedisClient) EnqueueJob(job *CrawlJob) error {
	job.EnqueueAt = time.Now().Unix()
	data, err := json.Marshal(job)
	if err != nil {
		return err
	}

	pipe := r.client.TxPipeline()
	pipe.LPush(ctx, r.taskQueueKey(), data)
	pipe.SAdd(ctx, r.processingKey(), job.URLHash)
	_, err = pipe.Exec(ctx)
	return err
}

func (r *RedisClient) DequeueJob(timeout time.Duration) (*CrawlJob, error) {
	result, err := r.client.BRPop(ctx, timeout, r.taskQueueKey()).Result()
	if err != nil {
		if err == redis.Nil {
			return nil, nil
		}
		return nil, err
	}

	if len(result) < 2 {
		return nil, fmt.Errorf("invalid queue result")
	}

	var job CrawlJob
	err = json.Unmarshal([]byte(result[1]), &job)
	if err != nil {
		return nil, err
	}

	return &job, nil
}

func (r *RedisClient) MarkVisited(urlHash string) error {
	return r.client.SAdd(ctx, r.visitedKey(), urlHash).Err()
}

func (r *RedisClient) IsVisited(urlHash string) (bool, error) {
	exists, err := r.client.SIsMember(ctx, r.visitedKey(), urlHash).Result()
	if err != nil {
		return false, err
	}
	if exists {
		return true, nil
	}
	exists, err = r.client.SIsMember(ctx, r.processingKey(), urlHash).Result()
	return exists, err
}

func (r *RedisClient) RemoveFromProcessing(urlHash string) error {
	return r.client.SRem(ctx, r.processingKey(), urlHash).Err()
}

func (r *RedisClient) IncrementMetric(taskID uint64, field string, value int64) error {
	key := fmt.Sprintf("%s:%d", r.cfg.MetricsKey, taskID)
	return r.client.HIncrBy(ctx, key, field, value).Err()
}

func (r *RedisClient) GetMetric(taskID uint64, field string) (int64, error) {
	key := fmt.Sprintf("%s:%d", r.cfg.MetricsKey, taskID)
	return r.client.HGet(ctx, key, field).Int64()
}

func (r *RedisClient) GetAllMetrics(taskID uint64) (map[string]string, error) {
	key := fmt.Sprintf("%s:%d", r.cfg.MetricsKey, taskID)
	return r.client.HGetAll(ctx, key).Result()
}

func (r *RedisClient) ResetMetrics(taskID uint64) error {
	key := fmt.Sprintf("%s:%d", r.cfg.MetricsKey, taskID)
	return r.client.Del(ctx, key).Err()
}

func (r *RedisClient) GetQueueLength() (int64, error) {
	return r.client.LLen(ctx, r.taskQueueKey()).Result()
}

func (r *RedisClient) GetVisitedCount() (int64, error) {
	return r.client.SCard(ctx, r.visitedKey()).Result()
}

func (r *RedisClient) GetProcessingCount() (int64, error) {
	return r.client.SCard(ctx, r.processingKey()).Result()
}

func (r *RedisClient) ClearTaskData(taskID uint64) error {
	pattern := fmt.Sprintf("%s:%d*", r.cfg.MetricsKey, taskID)
	iter := r.client.Scan(ctx, 0, pattern, 0).Iterator()
	for iter.Next(ctx) {
		err := r.client.Del(ctx, iter.Val()).Err()
		if err != nil {
			return err
		}
	}
	return iter.Err()
}

func (r *RedisClient) SetWithExpire(key string, value interface{}, expiration time.Duration) error {
	return r.client.Set(ctx, key, value, expiration).Err()
}

func (r *RedisClient) Get(key string) (string, error) {
	return r.client.Get(ctx, key).Result()
}

func (r *RedisClient) Delete(key string) error {
	return r.client.Del(ctx, key).Err()
}

func (r *RedisClient) taskQueueKey() string {
	return r.cfg.TaskQueueKey
}

func (r *RedisClient) visitedKey() string {
	return r.cfg.VisitedSetKey
}

func (r *RedisClient) processingKey() string {
	return r.cfg.ProcessingSetKey
}

func (r *RedisClient) Publish(channel string, message interface{}) error {
	data, err := json.Marshal(message)
	if err != nil {
		return err
	}
	return r.client.Publish(ctx, channel, data).Err()
}

func (r *RedisClient) Subscribe(channel string) *redis.PubSub {
	return r.client.Subscribe(ctx, channel)
}
