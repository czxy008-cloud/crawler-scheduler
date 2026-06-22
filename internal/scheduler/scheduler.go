package scheduler

import (
	"log"
	"sync"
	"time"

	"crawler-scheduler/internal/config"
	"crawler-scheduler/internal/models"
	"crawler-scheduler/internal/storage"
)

type Scheduler struct {
	cfg          *config.SchedulerConfig
	redisClient  *storage.RedisClient
	taskDAO      *storage.TaskDAO
	errorDAO     *storage.ErrorLogDAO
	metricDAO    *storage.MetricDAO
	workerPool   *WorkerPool
	stopChan     chan struct{}
	wg           sync.WaitGroup
	runningTasks map[uint64]*models.Task
	mu           sync.RWMutex
	alertChan    chan *models.AlertMessage
}

func NewScheduler(cfg *config.SchedulerConfig, redisClient *storage.RedisClient,
	taskDAO *storage.TaskDAO, errorDAO *storage.ErrorLogDAO, metricDAO *storage.MetricDAO,
	recordDAO *storage.CrawlRecordDAO, alertChan chan *models.AlertMessage) *Scheduler {

	workerPool := NewWorkerPool(cfg.WorkerPoolSize, redisClient, recordDAO, errorDAO, taskDAO, cfg)

	return &Scheduler{
		cfg:          cfg,
		redisClient:  redisClient,
		taskDAO:      taskDAO,
		errorDAO:     errorDAO,
		metricDAO:    metricDAO,
		workerPool:   workerPool,
		stopChan:     make(chan struct{}),
		runningTasks: make(map[uint64]*models.Task),
		alertChan:    alertChan,
	}
}

func (s *Scheduler) Start() {
	log.Println("Starting scheduler...")

	s.workerPool.Start()

	s.wg.Add(2)
	go s.taskScanner()
	go s.metricsAggregator()

	log.Println("Scheduler started successfully")
}

func (s *Scheduler) Stop() {
	log.Println("Stopping scheduler...")
	close(s.stopChan)
	s.workerPool.Stop()
	s.wg.Wait()
	log.Println("Scheduler stopped")
}

func (s *Scheduler) taskScanner() {
	defer s.wg.Done()

	ticker := time.NewTicker(time.Duration(s.cfg.ScanIntervalSec) * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopChan:
			return
		case <-ticker.C:
			s.scanAndDispatch()
		}
	}
}

func (s *Scheduler) scanAndDispatch() {
	tasks, err := s.taskDAO.GetPendingTasks()
	if err != nil {
		log.Printf("Scan pending tasks failed: %v", err)
		return
	}

	for _, task := range tasks {
		if task.Status == models.TaskStatusPending {
			if err := s.StartTask(task.ID); err != nil {
				log.Printf("Start task %d failed: %v", task.ID, err)
			}
		} else if task.Status == models.TaskStatusRunning {
			s.dispatchTask(task)
		}
	}
}

func (s *Scheduler) dispatchTask(task *models.Task) {
	urlHash := models.HashURL(task.EntryURL)

	visited, err := s.redisClient.IsVisited(urlHash)
	if err != nil {
		log.Printf("Check visited failed: %v", err)
		return
	}

	if !visited {
		job := &storage.CrawlJob{
			TaskID:   task.ID,
			URL:      task.EntryURL,
			URLHash:  urlHash,
			Retry:    0,
			Priority: 10,
		}

		if err := s.redisClient.EnqueueJob(job); err != nil {
			log.Printf("Enqueue job failed: %v", err)
			return
		}

		log.Printf("Dispatched entry URL for task %d: %s", task.ID, task.EntryURL)
	}

	nextRun := time.Now().Add(time.Duration(task.IntervalSec) * time.Second)
	s.taskDAO.Update(task.ID, map[string]interface{}{
		"next_run_at": nextRun,
	})
}

func (s *Scheduler) StartTask(taskID uint64) error {
	task, err := s.taskDAO.GetByID(taskID)
	if err != nil {
		return err
	}

	if task.Status == models.TaskStatusRunning {
		return nil
	}

	if err := s.taskDAO.UpdateStatus(taskID, models.TaskStatusRunning); err != nil {
		return err
	}

	s.mu.Lock()
	s.runningTasks[taskID] = task
	s.mu.Unlock()

	s.redisClient.ResetMetrics(taskID)

	nextRun := time.Now()
	s.taskDAO.Update(taskID, map[string]interface{}{
		"next_run_at": nextRun,
	})

	log.Printf("Task %d started", taskID)

	if s.alertChan != nil {
		s.alertChan <- &models.AlertMessage{
			Level:     "info",
			TaskID:    taskID,
			TaskName:  task.Name,
			Message:   "任务已启动",
			Timestamp: time.Now(),
		}
	}

	return nil
}

func (s *Scheduler) PauseTask(taskID uint64) error {
	if err := s.taskDAO.UpdateStatus(taskID, models.TaskStatusPaused); err != nil {
		return err
	}

	s.mu.Lock()
	delete(s.runningTasks, taskID)
	s.mu.Unlock()

	for _, w := range s.workerPool.workers {
		w.ClearTaskCache(taskID)
	}

	log.Printf("Task %d paused", taskID)

	task, _ := s.taskDAO.GetByID(taskID)
	if s.alertChan != nil && task != nil {
		s.alertChan <- &models.AlertMessage{
			Level:     "warn",
			TaskID:    taskID,
			TaskName:  task.Name,
			Message:   "任务已暂停",
			Timestamp: time.Now(),
		}
	}

	return nil
}

func (s *Scheduler) DeleteTask(taskID uint64) error {
	if err := s.taskDAO.Delete(taskID); err != nil {
		return err
	}

	s.mu.Lock()
	delete(s.runningTasks, taskID)
	s.mu.Unlock()

	for _, w := range s.workerPool.workers {
		w.ClearTaskCache(taskID)
	}

	if err := s.redisClient.ClearTaskData(taskID); err != nil {
		log.Printf("Clear task %d redis data failed: %v", taskID, err)
	}

	log.Printf("Task %d deleted", taskID)
	return nil
}

func (s *Scheduler) IsolateTask(taskID uint64, reason string) error {
	if err := s.taskDAO.UpdateStatus(taskID, models.TaskStatusIsolated); err != nil {
		return err
	}

	s.mu.Lock()
	delete(s.runningTasks, taskID)
	s.mu.Unlock()

	for _, w := range s.workerPool.workers {
		w.ClearTaskCache(taskID)
	}

	log.Printf("Task %d isolated, reason: %s", taskID, reason)

	task, _ := s.taskDAO.GetByID(taskID)
	if s.alertChan != nil && task != nil {
		s.alertChan <- &models.AlertMessage{
			Level:     "critical",
			TaskID:    taskID,
			TaskName:  task.Name,
			Message:   "任务已被自动隔离: " + reason,
			Timestamp: time.Now(),
		}
	}

	return nil
}

func (s *Scheduler) GetRunningTaskCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.runningTasks)
}

func (s *Scheduler) GetQueueLength() (int64, error) {
	return s.redisClient.GetQueueLength()
}

func (s *Scheduler) metricsAggregator() {
	defer s.wg.Done()

	ticker := time.NewTicker(60 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-s.stopChan:
			return
		case <-ticker.C:
			s.aggregateMetrics()
		}
	}
}

func (s *Scheduler) aggregateMetrics() {
	now := time.Now().Truncate(time.Minute)

	s.mu.RLock()
	taskIDs := make([]uint64, 0, len(s.runningTasks))
	for id := range s.runningTasks {
		taskIDs = append(taskIDs, id)
	}
	s.mu.RUnlock()

	var globalSuccess, globalFail, globalTotal int
	var globalRespTime int64

	for _, taskID := range taskIDs {
		metrics, err := s.redisClient.GetAllMetrics(taskID)
		if err != nil {
			continue
		}

		success := parseInt(metrics["success"])
		fail := parseInt(metrics["fail"])
		total := parseInt(metrics["total"])
		totalResp := parseInt64(metrics["total_response_time"])

		avgResp := 0
		if success > 0 {
			avgResp = int(totalResp / int64(success))
		}

		qps := 0.0
		if total > 0 {
			qps = float64(total) / 60.0
		}

		metric := &models.Metric{
			TaskID:        &taskID,
			MetricTime:    now,
			SuccessCount:  success,
			FailCount:     fail,
			TotalCount:    total,
			AvgResponseMs: avgResp,
			QPS:           qps,
		}

		if err := s.metricDAO.Upsert(metric); err != nil {
			log.Printf("Save task %d metric failed: %v", taskID, err)
		}

		globalSuccess += success
		globalFail += fail
		globalTotal += total
		globalRespTime += totalResp

		s.redisClient.ResetMetrics(taskID)
	}

	if globalTotal > 0 {
		avgResp := 0
		if globalSuccess > 0 {
			avgResp = int(globalRespTime / int64(globalSuccess))
		}
		qps := float64(globalTotal) / 60.0

		metric := &models.Metric{
			TaskID:        nil,
			MetricTime:    now,
			SuccessCount:  globalSuccess,
			FailCount:     globalFail,
			TotalCount:    globalTotal,
			AvgResponseMs: avgResp,
			QPS:           qps,
		}

		if err := s.metricDAO.Upsert(metric); err != nil {
			log.Printf("Save global metric failed: %v", err)
		}
	}
}

func parseInt(s string) int {
	var v int
	for _, c := range s {
		if c >= '0' && c <= '9' {
			v = v*10 + int(c-'0')
		}
	}
	return v
}

func parseInt64(s string) int64 {
	var v int64
	for _, c := range s {
		if c >= '0' && c <= '9' {
			v = v*10 + int64(c-'0')
		}
	}
	return v
}
