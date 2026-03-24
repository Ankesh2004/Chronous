package main

import (
	"context"
	"flag"
	"log/slog"
	"os"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
)

var (
	REDIS_URL        string
	TASK_QUEUE       string
	PROCESSING_QUEUE string
)

func init() {
	flag.StringVar(&REDIS_URL, "redis-url", "localhost:6379", "redis url")
	flag.StringVar(&TASK_QUEUE, "task-queue", "task_queue", "queue where tasks are sent")
	flag.StringVar(&PROCESSING_QUEUE, "processing-queue", "processing_queue", "processing queue")
	flag.Parse()
}

func main() {
	ctx := context.Background()
	cleanup, err := initTelemetry(ctx, "chronous-worker")
	if err != nil {
		slog.Error("failed to init telemetry", "error", err)
		os.Exit(1)
	}
	defer cleanup()

	// Create custom metrics
	meter := otel.Meter("chronous-worker")
	jobsProcessed, _ := meter.Int64Counter("worker.jobs.processed")
	jobErrors, _ := meter.Int64Counter("worker.jobs.errors")

	rdb := redis.NewClient(&redis.Options{
		Addr:     REDIS_URL,
		Password: "", // no password set
		DB:       0,  // use default DB

	})

	slog.Info("Starting worker...")
	for {
		data := rdb.LMove(context.TODO(), TASK_QUEUE, PROCESSING_QUEUE, "LEFT", "RIGHT")
		val, err := data.Result()
		if err != nil {
			continue
		}
		go processTask(val, rdb, PROCESSING_QUEUE, jobsProcessed, jobErrors)
	}

}
