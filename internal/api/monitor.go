package api

import (
	"net/http"
	"strconv"
	"time"

	"crawler-scheduler/internal/config"
	"crawler-scheduler/internal/models"
	"crawler-scheduler/internal/scheduler"
	"crawler-scheduler/internal/storage"

	"github.com/gin-gonic/gin"
)

type MonitorHandler struct {
	taskDAO    *storage.TaskDAO
	recordDAO  *storage.CrawlRecordDAO
	errorDAO   *storage.ErrorLogDAO
	metricDAO  *storage.MetricDAO
	redisClient *storage.RedisClient
	scheduler  *scheduler.Scheduler
	cfg        *config.MonitorConfig
	alertChan  chan *models.AlertMessage
}

func NewMonitorHandler(taskDAO *storage.TaskDAO, recordDAO *storage.CrawlRecordDAO,
	errorDAO *storage.ErrorLogDAO, metricDAO *storage.MetricDAO,
	redisClient *storage.RedisClient, s *scheduler.Scheduler,
	cfg *config.MonitorConfig, alertChan chan *models.AlertMessage) *MonitorHandler {
	return &MonitorHandler{
		taskDAO:     taskDAO,
		recordDAO:   recordDAO,
		errorDAO:    errorDAO,
		metricDAO:   metricDAO,
		redisClient: redisClient,
		scheduler:   s,
		cfg:         cfg,
		alertChan:   alertChan,
	}
}

func (h *MonitorHandler) Dashboard(c *gin.Context) {
	activeTasks, _ := h.taskDAO.GetActiveTaskCount()
	isolatedTasks, _ := h.taskDAO.GetIsolatedTaskCount()
	unresolvedErrors, _ := h.errorDAO.GetUnresolvedCount()

	queueLen, _ := h.redisClient.GetQueueLength()
	_ = queueLen

	metrics, _ := h.metricDAO.GetRecentMetrics(nil, 60)

	var successCount, failCount, totalCount int
	var totalRespTime int
	var currentQPS float64

	if len(metrics) > 0 {
		latest := metrics[0]
		successCount = latest.SuccessCount
		failCount = latest.FailCount
		totalCount = latest.TotalCount
		currentQPS = latest.QPS
		totalRespTime = latest.AvgResponseMs * latest.SuccessCount
	}

	for i := 1; i < len(metrics) && i < 10; i++ {
		successCount += metrics[i].SuccessCount
		failCount += metrics[i].FailCount
		totalCount += metrics[i].TotalCount
		totalRespTime += metrics[i].AvgResponseMs * metrics[i].SuccessCount
	}

	successRate := 0.0
	if totalCount > 0 {
		successRate = float64(successCount) / float64(totalCount) * 100
	}

	avgRespMs := 0
	if successCount > 0 {
		avgRespMs = totalRespTime / successCount
	}

	stats := models.DashboardStats{
		ActiveTasks:      int(activeTasks),
		SuccessCount:     successCount,
		FailCount:        failCount,
		SuccessRate:      successRate,
		CurrentQPS:       currentQPS,
		AvgResponseMs:    avgRespMs,
		IsolatedTasks:    int(isolatedTasks),
		UnresolvedErrors: int(unresolvedErrors),
	}

	c.JSON(http.StatusOK, models.Response{
		Code:    200,
		Message: "success",
		Data:    stats,
	})
}

func (h *MonitorHandler) Metrics(c *gin.Context) {
	taskIDStr := c.Query("task_id")
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "60"))

	if limit < 1 || limit > 1440 {
		limit = 60
	}

	var taskID *uint64
	if taskIDStr != "" {
		id, err := strconv.ParseUint(taskIDStr, 10, 64)
		if err == nil {
			taskID = &id
		}
	}

	metrics, err := h.metricDAO.GetRecentMetrics(taskID, limit)
	if err != nil {
		c.JSON(http.StatusInternalServerError, models.Response{
			Code:    500,
			Message: "查询失败: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, models.Response{
		Code:    200,
		Message: "success",
		Data:    metrics,
	})
}

func (h *MonitorHandler) Realtime(c *gin.Context) {
	taskIDStr := c.Query("task_id")

	var taskID uint64
	var err error
	if taskIDStr != "" {
		taskID, err = strconv.ParseUint(taskIDStr, 10, 64)
		if err != nil {
			c.JSON(http.StatusBadRequest, models.Response{
				Code:    400,
				Message: "无效的任务ID",
			})
			return
		}
	}

	metrics := make(map[string]interface{})

	if taskID > 0 {
		taskMetrics, _ := h.redisClient.GetAllMetrics(taskID)
		metrics["task_metrics"] = taskMetrics
	}

	queueLen, _ := h.redisClient.GetQueueLength()
	visitedCount, _ := h.redisClient.GetVisitedCount()
	processingCount, _ := h.redisClient.GetProcessingCount()

	metrics["queue_length"] = queueLen
	metrics["visited_count"] = visitedCount
	metrics["processing_count"] = processingCount
	metrics["running_tasks"] = h.scheduler.GetRunningTaskCount()
	metrics["timestamp"] = time.Now()

	c.JSON(http.StatusOK, models.Response{
		Code:    200,
		Message: "success",
		Data:    metrics,
	})
}

func (h *MonitorHandler) Errors(c *gin.Context) {
	durationStr := c.DefaultQuery("duration", "1h")
	duration, err := time.ParseDuration(durationStr)
	if err != nil {
		duration = time.Hour
	}

	errors, err := h.errorDAO.GetRecentErrors(0, duration)
	if err != nil {
		c.JSON(http.StatusInternalServerError, models.Response{
			Code:    500,
			Message: "查询失败: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, models.Response{
		Code:    200,
		Message: "success",
		Data: gin.H{
			"list":  errors,
			"total": len(errors),
		},
	})
}

func (h *MonitorHandler) ResolveError(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, models.Response{
			Code:    400,
			Message: "无效的错误ID",
		})
		return
	}

	if err := h.errorDAO.MarkResolved(id); err != nil {
		c.JSON(http.StatusInternalServerError, models.Response{
			Code:    500,
			Message: "标记失败: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, models.Response{
		Code:    200,
		Message: "已标记为已解决",
	})
}

func (h *MonitorHandler) CheckAndIsolateTasks() {
	if !h.cfg.AutoIsolate {
		return
	}

	tasks, _, err := h.taskDAO.List(1, 1000)
	if err != nil {
		return
	}

	threshold := int64(h.cfg.IsolationThreshold)
	if threshold <= 0 {
		threshold = 10
	}

	for _, task := range tasks {
		if task.Status != models.TaskStatusRunning {
			continue
		}

		errorCount, err := h.errorDAO.GetErrorCountByTask(task.ID, 5*time.Minute)
		if err != nil {
			continue
		}

		if errorCount >= threshold {
			reason := "5分钟内错误数达到阈值"
			logMsg := "任务 %d (%s) 错误数 %d 超过阈值 %d，自动隔离"
			println(logMsg, task.ID, task.Name, errorCount, threshold)

			if err := h.scheduler.IsolateTask(task.ID, reason); err != nil {
				println("隔离任务失败:", err)
			}
		}

		if h.cfg.AlertThresholdFailRate > 0 {
			success, fail, _, err := h.recordDAO.GetStatsByTaskID(task.ID, time.Now().Add(-5*time.Minute))
			if err == nil {
				total := success + fail
				if total >= 10 {
					failRate := float64(fail) / float64(total)
					if failRate >= h.cfg.AlertThresholdFailRate {
						if h.alertChan != nil {
							h.alertChan <- &models.AlertMessage{
								Level:     "warn",
								TaskID:    task.ID,
								TaskName:  task.Name,
								Message:   "失败率过高: " + floatToString(failRate*100) + "%",
								Timestamp: time.Now(),
							}
						}
					}
				}
			}
		}
	}
}

func (h *MonitorHandler) AlertStream(c *gin.Context) {
	c.Writer.Header().Set("Content-Type", "text/event-stream")
	c.Writer.Header().Set("Cache-Control", "no-cache")
	c.Writer.Header().Set("Connection", "keep-alive")
	c.Writer.Header().Set("Access-Control-Allow-Origin", "*")

	clientGone := c.Request.Context().Done()

	flusher, ok := c.Writer.(http.Flusher)
	if !ok {
		c.JSON(http.StatusInternalServerError, models.Response{
			Code:    500,
			Message: "Streaming not supported",
		})
		return
	}

	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-clientGone:
			return
		case alert := <-h.alertChan:
			c.SSEvent("alert", alert)
			flusher.Flush()
		case <-ticker.C:
			c.SSEvent("ping", time.Now().Unix())
			flusher.Flush()
		}
	}
}

func floatToString(f float64) string {
	return strconv.FormatFloat(f, 'f', 2, 64)
}

func (h *MonitorHandler) StartHealthCheck() {
	ticker := time.NewTicker(30 * time.Second)
	go func() {
		for range ticker.C {
			h.CheckAndIsolateTasks()
		}
	}()
}
