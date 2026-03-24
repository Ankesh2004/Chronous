package main

import (
	"context"
	"errors"
	"log/slog"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
)

func sendToRedis(ctx context.Context, rdb *redis.Client, msg, task_queue, processing_queue string) error {
	ctx, span := otel.Tracer("chronous-jqrelay").Start(ctx, "redis-push")
	defer span.End()

	// Deduplication logic
	elementPos := rdb.LPos(ctx, task_queue, msg, redis.LPosArgs{})
	if err := elementPos.Err(); err == nil {
		duplicatesCounter.Add(ctx, 1)
		return errors.New(msg + " already exists in " + task_queue)
	}

	// check if object is in "processing" queue
	elementPos = rdb.LPos(ctx, processing_queue, msg, redis.LPosArgs{})
	if err := elementPos.Err(); err == nil {
		duplicatesCounter.Add(ctx, 1)
		return errors.New(msg + "already exists in " + processing_queue)
	}

	// Push job to redis
	slog.InfoContext(ctx, "Pushing job", "msg", msg, "queue", task_queue)
	cmd := rdb.LPush(ctx, task_queue, msg)
	if err := cmd.Err(); err != nil {
		span.RecordError(err)
		return errors.New("Error occured while sending message to " + task_queue + ": " + err.Error())
	}
	return nil
}
