package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"

	"crawler-scheduler/internal/api"
	"crawler-scheduler/internal/config"
	"crawler-scheduler/internal/models"
	"crawler-scheduler/internal/router"
	"crawler-scheduler/internal/scheduler"
	"crawler-scheduler/internal/storage"
)

var (
	Version   = "dev"
	BuildTime = "unknown"
	GitCommit = "unknown"
)

func main() {
	log.Printf("Crawler Scheduler starting...")
	log.Printf("Version: %s, BuildTime: %s, Commit: %s", Version, BuildTime, GitCommit)

	cfg, err := config.Load("config.yaml")
	if err != nil {
		log.Fatalf("Load config failed: %v", err)
	}

	if err := storage.InitMySQL(&cfg.MySQL); err != nil {
		log.Fatalf("Init MySQL failed: %v", err)
	}
	defer storage.CloseMySQL()

	if err := storage.InitRedis(&cfg.Redis); err != nil {
		log.Fatalf("Init Redis failed: %v", err)
	}

	redisClient := storage.NewRedisClient(&cfg.Scheduler)
	defer redisClient.Close()

	taskDAO := storage.NewTaskDAO()
	recordDAO := storage.NewCrawlRecordDAO()
	errorDAO := storage.NewErrorLogDAO()
	metricDAO := storage.NewMetricDAO()

	alertChan := make(chan *models.AlertMessage, 100)

	s := scheduler.NewScheduler(&cfg.Scheduler, redisClient, taskDAO, errorDAO, metricDAO, recordDAO, alertChan)

	taskHandler := api.NewTaskHandler(taskDAO, recordDAO, errorDAO, s)
	monitorHandler := api.NewMonitorHandler(taskDAO, recordDAO, errorDAO, metricDAO, redisClient, s, &cfg.Monitor, alertChan)

	r := router.SetupRouter(taskHandler, monitorHandler)

	s.Start()
	defer s.Stop()

	monitorHandler.StartHealthCheck()

	addr := cfg.Server.Addr()
	log.Printf("Server starting on %s", addr)

	go func() {
		if err := r.Run(addr); err != nil {
			log.Printf("Server error: %v", err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)
	<-quit

	log.Println("Shutting down gracefully...")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	_ = ctx

	fmt.Println("Goodbye!")
}
