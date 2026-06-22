package scheduler

import (
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"crawler-scheduler/internal/config"
	"crawler-scheduler/internal/models"
	"crawler-scheduler/internal/pipeline"
	"crawler-scheduler/internal/storage"
)

type Worker struct {
	id          int
	redisClient *storage.RedisClient
	recordDAO   *storage.CrawlRecordDAO
	errorDAO    *storage.ErrorLogDAO
	taskDAO     *storage.TaskDAO
	downloaders map[uint64]*Downloader
	pipelines   map[uint64]*pipeline.Pipeline
	mu          sync.RWMutex
	stopChan    chan struct{}
	wg          *sync.WaitGroup
}

type WorkerPool struct {
	workers     []*Worker
	redisClient *storage.RedisClient
	recordDAO   *storage.CrawlRecordDAO
	errorDAO    *storage.ErrorLogDAO
	taskDAO     *storage.TaskDAO
	stopChan    chan struct{}
	wg          sync.WaitGroup
	cfg         *config.SchedulerConfig
}

func NewWorkerPool(size int, redisClient *storage.RedisClient,
	recordDAO *storage.CrawlRecordDAO, errorDAO *storage.ErrorLogDAO,
	taskDAO *storage.TaskDAO, cfg *config.SchedulerConfig) *WorkerPool {

	pool := &WorkerPool{
		workers:     make([]*Worker, size),
		redisClient: redisClient,
		recordDAO:   recordDAO,
		errorDAO:    errorDAO,
		taskDAO:     taskDAO,
		stopChan:    make(chan struct{}),
		cfg:         cfg,
	}

	for i := 0; i < size; i++ {
		pool.workers[i] = &Worker{
			id:          i,
			redisClient: redisClient,
			recordDAO:   recordDAO,
			errorDAO:    errorDAO,
			taskDAO:     taskDAO,
			downloaders: make(map[uint64]*Downloader),
			pipelines:   make(map[uint64]*pipeline.Pipeline),
			stopChan:    pool.stopChan,
			wg:          &pool.wg,
		}
	}

	return pool
}

func (p *WorkerPool) Start() {
	log.Printf("Starting worker pool with %d workers", len(p.workers))
	for _, w := range p.workers {
		p.wg.Add(1)
		go w.run()
	}
}

func (p *WorkerPool) Stop() {
	log.Println("Stopping worker pool...")
	close(p.stopChan)
	p.wg.Wait()
	log.Println("Worker pool stopped")
}

func (w *Worker) run() {
	defer w.wg.Done()
	log.Printf("Worker %d started", w.id)

	for {
		select {
		case <-w.stopChan:
			log.Printf("Worker %d stopped", w.id)
			return
		default:
			job, err := w.redisClient.DequeueJob(2 * time.Second)
			if err != nil {
				log.Printf("Worker %d dequeue error: %v", w.id, err)
				time.Sleep(1 * time.Second)
				continue
			}
			if job == nil {
				continue
			}

			w.processJob(job)
		}
	}
}

func (w *Worker) processJob(job *storage.CrawlJob) {
	defer w.redisClient.RemoveFromProcessing(job.URLHash)

	task, err := w.taskDAO.GetByID(job.TaskID)
	if err != nil {
		log.Printf("Worker %d: task %d not found: %v", w.id, job.TaskID, err)
		return
	}

	if task.Status != models.TaskStatusRunning && task.Status != models.TaskStatusPending {
		log.Printf("Worker %d: task %d is not running (status: %s), skipping", w.id, job.TaskID, task.Status)
		return
	}

	downloader := w.getOrCreateDownloader(task)
	p := w.getOrCreatePipeline(task)

	result := downloader.Get(job.URL, task.Headers)
	respTime := int(result.ResponseTime)

	if result.IsSuccess() {
		w.handleSuccess(job, task, p, result, respTime)
	} else {
		w.handleFailure(job, task, result)
	}
}

func (w *Worker) handleSuccess(job *storage.CrawlJob, task *models.Task,
	p *pipeline.Pipeline, result *DownloadResult, respTime int) {

	extracted, mappedData, err := p.Process(result.Body, task.ExtractRules, task.FieldMapping)
	if err != nil {
		w.recordError(job, task, "parse", fmt.Errorf("parse failed: %w", err), result.StatusCode)
		return
	}

	record := extracted.ToCrawlRecord(task.ID, job.URL)
	record.RawHTML = result.Body
	record.StatusCode = result.StatusCode
	record.ResponseTimeMs = respTime

	if mappedDataJSON, ok := mappedData["data"]; ok {
		if dataMap, ok := mappedDataJSON.(map[string]interface{}); ok {
			jsonData, _ := json.Marshal(dataMap)
			var strMap map[string]string
			json.Unmarshal(jsonData, &strMap)
			record.StructuredData = strMap
		}
	}

	if err := w.recordDAO.Create(record); err != nil {
		log.Printf("Worker %d: save record failed: %v", w.id, err)
	}

	if err := w.redisClient.MarkVisited(job.URLHash); err != nil {
		log.Printf("Worker %d: mark visited failed: %v", w.id, err)
	}

	w.redisClient.IncrementMetric(task.ID, "success", 1)
	w.redisClient.IncrementMetric(task.ID, "total", 1)
	w.redisClient.IncrementMetric(task.ID, "total_response_time", int64(respTime))

	links, err := p.ExtractLinks(result.Body)
	if err != nil {
		log.Printf("Worker %d: extract links failed: %v", w.id, err)
	} else {
		for _, link := range links {
			hash := models.HashURL(link)
			visited, _ := w.redisClient.IsVisited(hash)
			if !visited {
				newJob := &storage.CrawlJob{
					TaskID:   task.ID,
					URL:      link,
					URLHash:  hash,
					Retry:    0,
					Priority: 1,
				}
				w.redisClient.EnqueueJob(newJob)
			}
		}
	}
}

func (w *Worker) handleFailure(job *storage.CrawlJob, task *models.Task, result *DownloadResult) {
	maxRetry := task.MaxRetry
	if maxRetry <= 0 {
		maxRetry = 3
	}

	if result.ShouldRetry(maxRetry, job.Retry) {
		job.Retry++
		log.Printf("Worker %d: retrying %s (attempt %d/%d), reason: %s",
			w.id, job.URL, job.Retry, maxRetry, result.ErrorType)

		backoff := time.Duration(job.Retry*job.Retry) * 500 * time.Millisecond
		time.Sleep(backoff)

		w.redisClient.RemoveFromProcessing(job.URLHash)
		w.redisClient.EnqueueJob(job)
		return
	}

	w.recordError(job, task, result.ErrorType, result.Error, result.StatusCode)

	w.redisClient.IncrementMetric(task.ID, "fail", 1)
	w.redisClient.IncrementMetric(task.ID, "total", 1)
}

func (w *Worker) recordError(job *storage.CrawlJob, task *models.Task,
	errType string, err error, statusCode int) {

	errMsg := ""
	if err != nil {
		errMsg = err.Error()
	}

	errorLog := models.NewErrorLog(task.ID, job.URL, errType, errMsg, statusCode)
	errorLog.RetryCount = job.Retry

	if err := w.errorDAO.Create(errorLog); err != nil {
		log.Printf("Worker %d: save error log failed: %v", w.id, err)
	}

	if err := w.redisClient.MarkVisited(job.URLHash); err != nil {
		log.Printf("Worker %d: mark visited (error) failed: %v", w.id, err)
	}
}

func (w *Worker) getOrCreateDownloader(task *models.Task) *Downloader {
	w.mu.RLock()
	d, exists := w.downloaders[task.ID]
	w.mu.RUnlock()

	if exists {
		return d
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if d, exists = w.downloaders[task.ID]; exists {
		return d
	}

	d = NewDownloader(task.TimeoutMs, task.ProxyPool)
	w.downloaders[task.ID] = d
	return d
}

func (w *Worker) getOrCreatePipeline(task *models.Task) *pipeline.Pipeline {
	w.mu.RLock()
	p, exists := w.pipelines[task.ID]
	w.mu.RUnlock()

	if exists {
		return p
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if p, exists = w.pipelines[task.ID]; exists {
		return p
	}

	p, err := pipeline.NewPipeline(task.URLPattern, task.EntryURL)
	if err != nil {
		log.Printf("Worker %d: create pipeline failed for task %d: %v", w.id, task.ID, err)
		p, _ = pipeline.NewPipeline("", task.EntryURL)
	}
	w.pipelines[task.ID] = p
	return p
}

func (w *Worker) ClearTaskCache(taskID uint64) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.downloaders, taskID)
	delete(w.pipelines, taskID)
}
