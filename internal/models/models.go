package models

import (
	"crypto/md5"
	"database/sql/driver"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

type TaskStatus int

const (
	TaskStatusPending  TaskStatus = 0
	TaskStatusRunning  TaskStatus = 1
	TaskStatusPaused   TaskStatus = 2
	TaskStatusFinished TaskStatus = 3
	TaskStatusDeleted  TaskStatus = 4
	TaskStatusIsolated TaskStatus = 5
)

type StringMap map[string]string
type StringSlice []string

func (m StringMap) Value() (driver.Value, error) {
	return json.Marshal(m)
}

func (m *StringMap) Scan(value interface{}) error {
	b, ok := value.([]byte)
	if !ok {
		return errors.New("type assertion to []byte failed")
	}
	return json.Unmarshal(b, m)
}

func (s StringSlice) Value() (driver.Value, error) {
	return json.Marshal(s)
}

func (s *StringSlice) Scan(value interface{}) error {
	b, ok := value.([]byte)
	if !ok {
		return errors.New("type assertion to []byte failed")
	}
	return json.Unmarshal(b, s)
}

type Task struct {
	ID            uint64      `gorm:"primaryKey;autoIncrement" json:"id"`
	Name          string      `gorm:"size:128;not null;uniqueIndex" json:"name"`
	Description   string      `gorm:"size:512" json:"description"`
	EntryURL      string      `gorm:"size:512;not null" json:"entry_url"`
	URLPattern    string      `gorm:"size:512" json:"url_pattern"`
	Status        TaskStatus  `gorm:"not null;default:0;index" json:"status"`
	CronExpr      string      `gorm:"size:64" json:"cron_expr"`
	IntervalSec   int         `gorm:"not null;default:60" json:"interval_sec"`
	MaxRetry      int         `gorm:"not null;default:3" json:"max_retry"`
	TimeoutMs     int         `gorm:"not null;default:10000" json:"timeout_ms"`
	Concurrency   int         `gorm:"not null;default:5" json:"concurrency"`
	Headers       StringMap   `gorm:"type:json" json:"headers"`
	ProxyPool     StringSlice `gorm:"type:json" json:"proxy_pool"`
	ExtractRules  StringMap   `gorm:"type:json" json:"extract_rules"`
	FieldMapping  StringMap   `gorm:"type:json" json:"field_mapping"`
	CreatedAt     time.Time   `gorm:"autoCreateTime" json:"created_at"`
	UpdatedAt     time.Time   `gorm:"autoUpdateTime;index" json:"updated_at"`
	LastRunAt     *time.Time  `json:"last_run_at"`
	NextRunAt     *time.Time  `gorm:"index:idx_status_next_run" json:"next_run_at"`
}

func (Task) TableName() string {
	return "crawl_tasks"
}

type CrawlRecord struct {
	ID              uint64           `gorm:"primaryKey;autoIncrement" json:"id"`
	TaskID          uint64           `gorm:"not null;index:idx_task_crawl_time,priority:1;index:idx_task_status,priority:1;index:idx_task_created,priority:1" json:"task_id"`
	URL             string           `gorm:"size:1024;not null" json:"url"`
	URLHash         string           `gorm:"size:32;not null;uniqueIndex" json:"url_hash"`
	Title           string           `gorm:"size:512" json:"title"`
	Content         string           `gorm:"type:longtext" json:"content"`
	PublishTime     *time.Time       `gorm:"index:idx_publish_time,sort:desc" json:"publish_time"`
	Author          string           `gorm:"size:128" json:"author"`
	Source          string           `gorm:"size:128" json:"source"`
	Tags            string           `gorm:"size:512" json:"tags"`
	StructuredData  StringMap        `gorm:"type:json" json:"structured_data"`
	RawHTML         string           `gorm:"type:mediumtext" json:"-"`
	CrawlTime       time.Time        `gorm:"autoCreateTime;index:idx_task_crawl_time,priority:2,sort:desc" json:"crawl_time"`
	ResponseTimeMs  int              `json:"response_time_ms"`
	StatusCode      int              `gorm:"index:idx_task_status,priority:2" json:"status_code"`
}

func (CrawlRecord) TableName() string {
	return "crawl_records"
}

func HashURL(url string) string {
	h := md5.New()
	h.Write([]byte(url))
	return hex.EncodeToString(h.Sum(nil))
}

func NewCrawlRecord(taskID uint64, url string) *CrawlRecord {
	return &CrawlRecord{
		TaskID:  taskID,
		URL:     url,
		URLHash: HashURL(url),
	}
}

type ErrorLog struct {
	ID           uint64     `gorm:"primaryKey;autoIncrement" json:"id"`
	TaskID       uint64     `gorm:"not null;index:idx_task_error,priority:1;index:idx_task_created,priority:1" json:"task_id"`
	URL          string     `gorm:"size:1024;not null" json:"url"`
	ErrorType    string     `gorm:"size:64;not null;index:idx_task_error,priority:2" json:"error_type"`
	ErrorMessage string     `gorm:"type:text;not null" json:"error_message"`
	StackTrace   string     `gorm:"type:text" json:"stack_trace"`
	RetryCount   int        `gorm:"not null;default:0" json:"retry_count"`
	StatusCode   int        `json:"status_code"`
	IsResolved   int8       `gorm:"not null;default:0;index:idx_unresolved,priority:1" json:"is_resolved"`
	CreatedAt    time.Time  `gorm:"autoCreateTime;index:idx_created_at,sort:desc;index:idx_unresolved,priority:2,sort:desc;index:idx_task_created,priority:2,sort:desc" json:"created_at"`
	ResolvedAt   *time.Time `json:"resolved_at"`
}

func (ErrorLog) TableName() string {
	return "crawl_error_logs"
}

func NewErrorLog(taskID uint64, url, errType, errMsg string, statusCode int) *ErrorLog {
	return &ErrorLog{
		TaskID:       taskID,
		URL:          url,
		ErrorType:    errType,
		ErrorMessage: errMsg,
		StatusCode:   statusCode,
		IsResolved:   0,
	}
}

type Metric struct {
	ID             uint64    `gorm:"primaryKey;autoIncrement" json:"id"`
	TaskID         *uint64   `gorm:"uniqueIndex:uk_task_time,priority:1" json:"task_id"`
	MetricTime     time.Time `gorm:"not null;uniqueIndex:uk_task_time,priority:2;index:idx_metric_time,sort:desc" json:"metric_time"`
	SuccessCount   int       `gorm:"not null;default:0" json:"success_count"`
	FailCount      int       `gorm:"not null;default:0" json:"fail_count"`
	TotalCount     int       `gorm:"not null;default:0" json:"total_count"`
	AvgResponseMs  int       `json:"avg_response_ms"`
	QPS            float64   `gorm:"type:decimal(10,2)" json:"qps"`
}

func (Metric) TableName() string {
	return "crawl_metrics"
}

type TaskCreateRequest struct {
	Name         string      `json:"name" binding:"required,max=128"`
	Description  string      `json:"description" binding:"max=512"`
	EntryURL     string      `json:"entry_url" binding:"required,url,max=512"`
	URLPattern   string      `json:"url_pattern" binding:"max=512"`
	CronExpr     string      `json:"cron_expr" binding:"max=64"`
	IntervalSec  int         `json:"interval_sec" binding:"min=1"`
	MaxRetry     int         `json:"max_retry" binding:"min=0,max=10"`
	TimeoutMs    int         `json:"timeout_ms" binding:"min=1000"`
	Concurrency  int         `json:"concurrency" binding:"min=1,max=100"`
	Headers      StringMap   `json:"headers"`
	ProxyPool    StringSlice `json:"proxy_pool"`
	ExtractRules StringMap   `json:"extract_rules"`
	FieldMapping StringMap   `json:"field_mapping"`
}

type TaskUpdateRequest struct {
	Description  *string     `json:"description" binding:"omitempty,max=512"`
	URLPattern   *string     `json:"url_pattern" binding:"omitempty,max=512"`
	CronExpr     *string     `json:"cron_expr" binding:"omitempty,max=64"`
	IntervalSec  *int        `json:"interval_sec" binding:"omitempty,min=1"`
	MaxRetry     *int        `json:"max_retry" binding:"omitempty,min=0,max=10"`
	TimeoutMs    *int        `json:"timeout_ms" binding:"omitempty,min=1000"`
	Concurrency  *int        `json:"concurrency" binding:"omitempty,min=1,max=100"`
	Headers      StringMap   `json:"headers"`
	ProxyPool    StringSlice `json:"proxy_pool"`
	ExtractRules StringMap   `json:"extract_rules"`
	FieldMapping StringMap   `json:"field_mapping"`
}

type Response struct {
	Code    int         `json:"code"`
	Message string      `json:"message"`
	Data    interface{} `json:"data,omitempty"`
}

type DashboardStats struct {
	ActiveTasks     int     `json:"active_tasks"`
	SuccessCount    int     `json:"success_count"`
	FailCount       int     `json:"fail_count"`
	SuccessRate     float64 `json:"success_rate"`
	CurrentQPS      float64 `json:"current_qps"`
	AvgResponseMs   int     `json:"avg_response_ms"`
	IsolatedTasks   int     `json:"isolated_tasks"`
	UnresolvedErrors int    `json:"unresolved_errors"`
}

type AlertMessage struct {
	Level     string    `json:"level"`
	TaskID    uint64    `json:"task_id"`
	TaskName  string    `json:"task_name"`
	Message   string    `json:"message"`
	Timestamp time.Time `json:"timestamp"`
}

func (s TaskStatus) String() string {
	switch s {
	case TaskStatusPending:
		return "pending"
	case TaskStatusRunning:
		return "running"
	case TaskStatusPaused:
		return "paused"
	case TaskStatusFinished:
		return "finished"
	case TaskStatusDeleted:
		return "deleted"
	case TaskStatusIsolated:
		return "isolated"
	default:
		return fmt.Sprintf("unknown(%d)", s)
	}
}
