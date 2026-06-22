package api

import (
	"net/http"
	"strconv"
	"time"

	"crawler-scheduler/internal/models"
	"crawler-scheduler/internal/scheduler"
	"crawler-scheduler/internal/storage"

	"github.com/gin-gonic/gin"
)

type TaskHandler struct {
	taskDAO    *storage.TaskDAO
	recordDAO  *storage.CrawlRecordDAO
	errorDAO   *storage.ErrorLogDAO
	scheduler  *scheduler.Scheduler
}

func NewTaskHandler(taskDAO *storage.TaskDAO, recordDAO *storage.CrawlRecordDAO,
	errorDAO *storage.ErrorLogDAO, s *scheduler.Scheduler) *TaskHandler {
	return &TaskHandler{
		taskDAO:   taskDAO,
		recordDAO: recordDAO,
		errorDAO:  errorDAO,
		scheduler: s,
	}
}

func (h *TaskHandler) Create(c *gin.Context) {
	var req models.TaskCreateRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, models.Response{
			Code:    400,
			Message: "参数错误: " + err.Error(),
		})
		return
	}

	existing, _ := h.taskDAO.GetByName(req.Name)
	if existing != nil {
		c.JSON(http.StatusConflict, models.Response{
			Code:    409,
			Message: "任务名称已存在",
		})
		return
	}

	now := time.Now()
	task := &models.Task{
		Name:         req.Name,
		Description:  req.Description,
		EntryURL:     req.EntryURL,
		URLPattern:   req.URLPattern,
		Status:       models.TaskStatusPending,
		CronExpr:     req.CronExpr,
		IntervalSec:  req.IntervalSec,
		MaxRetry:     req.MaxRetry,
		TimeoutMs:    req.TimeoutMs,
		Concurrency:  req.Concurrency,
		Headers:      req.Headers,
		ProxyPool:    req.ProxyPool,
		ExtractRules: req.ExtractRules,
		FieldMapping: req.FieldMapping,
		NextRunAt:    &now,
	}

	if task.IntervalSec == 0 {
		task.IntervalSec = 60
	}
	if task.MaxRetry == 0 {
		task.MaxRetry = 3
	}
	if task.TimeoutMs == 0 {
		task.TimeoutMs = 10000
	}
	if task.Concurrency == 0 {
		task.Concurrency = 5
	}

	if err := h.taskDAO.Create(task); err != nil {
		c.JSON(http.StatusInternalServerError, models.Response{
			Code:    500,
			Message: "创建任务失败: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, models.Response{
		Code:    200,
		Message: "创建成功",
		Data:    task,
	})
}

func (h *TaskHandler) List(c *gin.Context) {
	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	pageSize, _ := strconv.Atoi(c.DefaultQuery("page_size", "20"))

	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 100 {
		pageSize = 20
	}

	tasks, total, err := h.taskDAO.List(page, pageSize)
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
			"list":      tasks,
			"total":     total,
			"page":      page,
			"page_size": pageSize,
		},
	})
}

func (h *TaskHandler) Get(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, models.Response{
			Code:    400,
			Message: "无效的任务ID",
		})
		return
	}

	task, err := h.taskDAO.GetByID(id)
	if err != nil {
		c.JSON(http.StatusNotFound, models.Response{
			Code:    404,
			Message: "任务不存在",
		})
		return
	}

	c.JSON(http.StatusOK, models.Response{
		Code:    200,
		Message: "success",
		Data:    task,
	})
}

func (h *TaskHandler) Update(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, models.Response{
			Code:    400,
			Message: "无效的任务ID",
		})
		return
	}

	_, err = h.taskDAO.GetByID(id)
	if err != nil {
		c.JSON(http.StatusNotFound, models.Response{
			Code:    404,
			Message: "任务不存在",
		})
		return
	}

	var req models.TaskUpdateRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, models.Response{
			Code:    400,
			Message: "参数错误: " + err.Error(),
		})
		return
	}

	updates := make(map[string]interface{})

	if req.Description != nil {
		updates["description"] = *req.Description
	}
	if req.URLPattern != nil {
		updates["url_pattern"] = *req.URLPattern
	}
	if req.CronExpr != nil {
		updates["cron_expr"] = *req.CronExpr
	}
	if req.IntervalSec != nil {
		updates["interval_sec"] = *req.IntervalSec
	}
	if req.MaxRetry != nil {
		updates["max_retry"] = *req.MaxRetry
	}
	if req.TimeoutMs != nil {
		updates["timeout_ms"] = *req.TimeoutMs
	}
	if req.Concurrency != nil {
		updates["concurrency"] = *req.Concurrency
	}
	if req.Headers != nil {
		updates["headers"] = req.Headers
	}
	if req.ProxyPool != nil {
		updates["proxy_pool"] = req.ProxyPool
	}
	if req.ExtractRules != nil {
		updates["extract_rules"] = req.ExtractRules
	}
	if req.FieldMapping != nil {
		updates["field_mapping"] = req.FieldMapping
	}

	if len(updates) == 0 {
		c.JSON(http.StatusBadRequest, models.Response{
			Code:    400,
			Message: "没有需要更新的字段",
		})
		return
	}

	updates["updated_at"] = time.Now()

	if err := h.taskDAO.Update(id, updates); err != nil {
		c.JSON(http.StatusInternalServerError, models.Response{
			Code:    500,
			Message: "更新失败: " + err.Error(),
		})
		return
	}

	task, _ := h.taskDAO.GetByID(id)

	c.JSON(http.StatusOK, models.Response{
		Code:    200,
		Message: "更新成功",
		Data:    task,
	})
}

func (h *TaskHandler) Start(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, models.Response{
			Code:    400,
			Message: "无效的任务ID",
		})
		return
	}

	if err := h.scheduler.StartTask(id); err != nil {
		c.JSON(http.StatusInternalServerError, models.Response{
			Code:    500,
			Message: "启动失败: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, models.Response{
		Code:    200,
		Message: "任务已启动",
	})
}

func (h *TaskHandler) Pause(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, models.Response{
			Code:    400,
			Message: "无效的任务ID",
		})
		return
	}

	if err := h.scheduler.PauseTask(id); err != nil {
		c.JSON(http.StatusInternalServerError, models.Response{
			Code:    500,
			Message: "暂停失败: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, models.Response{
		Code:    200,
		Message: "任务已暂停",
	})
}

func (h *TaskHandler) Delete(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, models.Response{
			Code:    400,
			Message: "无效的任务ID",
		})
		return
	}

	if err := h.scheduler.DeleteTask(id); err != nil {
		c.JSON(http.StatusInternalServerError, models.Response{
			Code:    500,
			Message: "删除失败: " + err.Error(),
		})
		return
	}

	c.JSON(http.StatusOK, models.Response{
		Code:    200,
		Message: "任务已删除",
	})
}

func (h *TaskHandler) ListRecords(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, models.Response{
			Code:    400,
			Message: "无效的任务ID",
		})
		return
	}

	page, _ := strconv.Atoi(c.DefaultQuery("page", "1"))
	pageSize, _ := strconv.Atoi(c.DefaultQuery("page_size", "20"))

	if page < 1 {
		page = 1
	}
	if pageSize < 1 || pageSize > 100 {
		pageSize = 20
	}

	records, total, err := h.recordDAO.ListByTaskID(id, page, pageSize)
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
			"list":      records,
			"total":     total,
			"page":      page,
			"page_size": pageSize,
		},
	})
}

func (h *TaskHandler) ListErrors(c *gin.Context) {
	id, err := strconv.ParseUint(c.Param("id"), 10, 64)
	if err != nil {
		c.JSON(http.StatusBadRequest, models.Response{
			Code:    400,
			Message: "无效的任务ID",
		})
		return
	}

	errors, err := h.errorDAO.GetRecentErrors(id, 24*time.Hour)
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
