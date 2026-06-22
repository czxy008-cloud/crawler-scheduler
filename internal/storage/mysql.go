package storage

import (
	"fmt"
	"log"
	"sync"
	"time"

	"crawler-scheduler/internal/config"
	"crawler-scheduler/internal/models"

	"gorm.io/driver/mysql"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var (
	mysqlOnce sync.Once
	mysqlDB   *gorm.DB
)

func InitMySQL(cfg *config.MySQLConfig) error {
	var err error
	mysqlOnce.Do(func() {
		dsn := cfg.DSN()
		gormLogger := logger.Default.LogMode(logger.Info)

		mysqlDB, err = gorm.Open(mysql.Open(dsn), &gorm.Config{
			Logger: gormLogger,
		})
		if err != nil {
			err = fmt.Errorf("open mysql failed: %w", err)
			return
		}

		sqlDB, err := mysqlDB.DB()
		if err != nil {
			err = fmt.Errorf("get sql DB failed: %w", err)
			return
		}

		sqlDB.SetMaxOpenConns(cfg.MaxOpenConns)
		sqlDB.SetMaxIdleConns(cfg.MaxIdleConns)
		sqlDB.SetConnMaxLifetime(time.Duration(cfg.ConnMaxLifetime) * time.Second)

		if err = sqlDB.Ping(); err != nil {
			err = fmt.Errorf("ping mysql failed: %w", err)
			return
		}

		log.Println("MySQL connected successfully")
	})
	return err
}

func GetDB() *gorm.DB {
	return mysqlDB
}

func CloseMySQL() error {
	if mysqlDB == nil {
		return nil
	}
	sqlDB, err := mysqlDB.DB()
	if err != nil {
		return err
	}
	return sqlDB.Close()
}

type TaskDAO struct {
	db *gorm.DB
}

func NewTaskDAO() *TaskDAO {
	return &TaskDAO{db: mysqlDB}
}

func (d *TaskDAO) Create(task *models.Task) error {
	return d.db.Create(task).Error
}

func (d *TaskDAO) GetByID(id uint64) (*models.Task, error) {
	var task models.Task
	err := d.db.Where("id = ? AND status != ?", id, models.TaskStatusDeleted).First(&task).Error
	if err != nil {
		return nil, err
	}
	return &task, nil
}

func (d *TaskDAO) GetByName(name string) (*models.Task, error) {
	var task models.Task
	err := d.db.Where("name = ? AND status != ?", name, models.TaskStatusDeleted).First(&task).Error
	if err != nil {
		return nil, err
	}
	return &task, nil
}

func (d *TaskDAO) List(page, pageSize int) ([]*models.Task, int64, error) {
	var tasks []*models.Task
	var total int64

	query := d.db.Model(&models.Task{}).Where("status != ?", models.TaskStatusDeleted)

	err := query.Count(&total).Error
	if err != nil {
		return nil, 0, err
	}

	offset := (page - 1) * pageSize
	err = query.Offset(offset).Limit(pageSize).Order("id DESC").Find(&tasks).Error
	if err != nil {
		return nil, 0, err
	}

	return tasks, total, nil
}

func (d *TaskDAO) Update(id uint64, updates map[string]interface{}) error {
	return d.db.Model(&models.Task{}).Where("id = ?", id).Updates(updates).Error
}

func (d *TaskDAO) UpdateStatus(id uint64, status models.TaskStatus) error {
	now := time.Now()
	updates := map[string]interface{}{
		"status":      status,
		"updated_at":  now,
	}
	if status == models.TaskStatusRunning {
		updates["last_run_at"] = now
	}
	return d.db.Model(&models.Task{}).Where("id = ?", id).Updates(updates).Error
}

func (d *TaskDAO) Delete(id uint64) error {
	return d.db.Model(&models.Task{}).Where("id = ?", id).Update("status", models.TaskStatusDeleted).Error
}

func (d *TaskDAO) GetPendingTasks() ([]*models.Task, error) {
	var tasks []*models.Task
	now := time.Now()
	err := d.db.Where("status IN (?) AND (next_run_at IS NULL OR next_run_at <= ?)",
		[]models.TaskStatus{models.TaskStatusPending, models.TaskStatusRunning}, now).
		Order("next_run_at ASC").
		Find(&tasks).Error
	return tasks, err
}

func (d *TaskDAO) GetActiveTaskCount() (int64, error) {
	var count int64
	err := d.db.Model(&models.Task{}).Where("status = ?", models.TaskStatusRunning).Count(&count).Error
	return count, err
}

func (d *TaskDAO) GetIsolatedTaskCount() (int64, error) {
	var count int64
	err := d.db.Model(&models.Task{}).Where("status = ?", models.TaskStatusIsolated).Count(&count).Error
	return count, err
}

type CrawlRecordDAO struct {
	db *gorm.DB
}

func NewCrawlRecordDAO() *CrawlRecordDAO {
	return &CrawlRecordDAO{db: mysqlDB}
}

func (d *CrawlRecordDAO) Create(record *models.CrawlRecord) error {
	return d.db.Create(record).Error
}

func (d *CrawlRecordDAO) GetByURLHash(hash string) (*models.CrawlRecord, error) {
	var record models.CrawlRecord
	err := d.db.Where("url_hash = ?", hash).First(&record).Error
	if err != nil {
		return nil, err
	}
	return &record, nil
}

func (d *CrawlRecordDAO) ListByTaskID(taskID uint64, page, pageSize int) ([]*models.CrawlRecord, int64, error) {
	var records []*models.CrawlRecord
	var total int64

	query := d.db.Model(&models.CrawlRecord{}).Where("task_id = ?", taskID)

	err := query.Count(&total).Error
	if err != nil {
		return nil, 0, err
	}

	offset := (page - 1) * pageSize
	err = query.Offset(offset).Limit(pageSize).Order("crawl_time DESC").Find(&records).Error
	if err != nil {
		return nil, 0, err
	}

	return records, total, nil
}

func (d *CrawlRecordDAO) GetStatsByTaskID(taskID uint64, startTime time.Time) (success, fail int, avgResp int, err error) {
	type result struct {
		StatusCode int
		Count      int
		AvgResp    int
	}
	var results []result

	err = d.db.Model(&models.CrawlRecord{}).
		Select("status_code, COUNT(*) as count, AVG(response_time_ms) as avg_resp").
		Where("task_id = ? AND crawl_time >= ?", taskID, startTime).
		Group("status_code").
		Scan(&results).Error
	if err != nil {
		return
	}

	var totalResp int
	for _, r := range results {
		if r.StatusCode >= 200 && r.StatusCode < 400 {
			success += r.Count
		} else {
			fail += r.Count
		}
		totalResp += r.AvgResp * r.Count
	}

	total := success + fail
	if total > 0 {
		avgResp = totalResp / total
	}

	return
}

type ErrorLogDAO struct {
	db *gorm.DB
}

func NewErrorLogDAO() *ErrorLogDAO {
	return &ErrorLogDAO{db: mysqlDB}
}

func (d *ErrorLogDAO) Create(log *models.ErrorLog) error {
	return d.db.Create(log).Error
}

func (d *ErrorLogDAO) GetUnresolvedCount() (int64, error) {
	var count int64
	err := d.db.Model(&models.ErrorLog{}).Where("is_resolved = 0").Count(&count).Error
	return count, err
}

func (d *ErrorLogDAO) GetRecentErrors(taskID uint64, duration time.Duration) ([]*models.ErrorLog, error) {
	var logs []*models.ErrorLog
	startTime := time.Now().Add(-duration)
	query := d.db.Where("created_at >= ?", startTime)
	if taskID > 0 {
		query = query.Where("task_id = ?", taskID)
	}
	err := query.Order("created_at DESC").Limit(100).Find(&logs).Error
	return logs, err
}

func (d *ErrorLogDAO) MarkResolved(id uint64) error {
	now := time.Now()
	return d.db.Model(&models.ErrorLog{}).Where("id = ?", id).
		Updates(map[string]interface{}{"is_resolved": 1, "resolved_at": now}).Error
}

func (d *ErrorLogDAO) GetErrorCountByTask(taskID uint64, duration time.Duration) (int64, error) {
	var count int64
	startTime := time.Now().Add(-duration)
	err := d.db.Model(&models.ErrorLog{}).
		Where("task_id = ? AND is_resolved = 0 AND created_at >= ?", taskID, startTime).
		Count(&count).Error
	return count, err
}

type MetricDAO struct {
	db *gorm.DB
}

func NewMetricDAO() *MetricDAO {
	return &MetricDAO{db: mysqlDB}
}

func (d *MetricDAO) Create(metric *models.Metric) error {
	return d.db.Create(metric).Error
}

func (d *MetricDAO) Upsert(metric *models.Metric) error {
	return d.db.Save(metric).Error
}

func (d *MetricDAO) GetRecentMetrics(taskID *uint64, limit int) ([]*models.Metric, error) {
	var metrics []*models.Metric
	query := d.db.Model(&models.Metric{})
	if taskID != nil {
		query = query.Where("task_id = ?", *taskID)
	} else {
		query = query.Where("task_id IS NULL")
	}
	err := query.Order("metric_time DESC").Limit(limit).Find(&metrics).Error
	return metrics, err
}
