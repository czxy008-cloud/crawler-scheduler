package router

import (
	"crawler-scheduler/internal/api"
	"crawler-scheduler/internal/middleware"

	"github.com/gin-gonic/gin"
)

func SetupRouter(taskHandler *api.TaskHandler, monitorHandler *api.MonitorHandler) *gin.Engine {
	r := gin.New()

	r.Use(middleware.CORS())
	r.Use(gin.Logger())
	r.Use(gin.Recovery())

	apiV1 := r.Group("/api/v1")

	tasks := apiV1.Group("/tasks")
	{
		tasks.POST("", taskHandler.Create)
		tasks.GET("", taskHandler.List)
		tasks.GET("/:id", taskHandler.Get)
		tasks.PUT("/:id", taskHandler.Update)
		tasks.POST("/:id/start", taskHandler.Start)
		tasks.POST("/:id/pause", taskHandler.Pause)
		tasks.DELETE("/:id", taskHandler.Delete)
		tasks.GET("/:id/records", taskHandler.ListRecords)
		tasks.GET("/:id/errors", taskHandler.ListErrors)
	}

	monitor := apiV1.Group("/monitor")
	{
		monitor.GET("/dashboard", monitorHandler.Dashboard)
		monitor.GET("/metrics", monitorHandler.Metrics)
		monitor.GET("/realtime", monitorHandler.Realtime)
		monitor.GET("/errors", monitorHandler.Errors)
		monitor.POST("/errors/:id/resolve", monitorHandler.ResolveError)
		monitor.GET("/alerts/stream", monitorHandler.AlertStream)
	}

	r.GET("/health", func(c *gin.Context) {
		c.JSON(200, gin.H{
			"status": "ok",
		})
	})

	return r
}
