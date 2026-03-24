package main

import (
	"context"
	"encoding/json"
	"log/slog"

	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

func processTask(val string, rdb *redis.Client, processing_queue string, jobsProcessed metric.Int64Counter, jobErrors metric.Int64Counter) {
	var jobObj Job
	err := json.Unmarshal([]byte(val), &jobObj)

	// Recover trace context if present
	ctx := context.Background()
	if err == nil && jobObj.TraceID != "" && jobObj.SpanID != "" {
		if traceID, err := trace.TraceIDFromHex(jobObj.TraceID); err == nil {
			if spanID, err := trace.SpanIDFromHex(jobObj.SpanID); err == nil {
				sc := trace.NewSpanContext(trace.SpanContextConfig{
					TraceID:    traceID,
					SpanID:     spanID,
					TraceFlags: trace.FlagsSampled,
				})
				ctx = trace.ContextWithRemoteSpanContext(ctx, sc)
			}
		}
	}

	ctx, span := otel.Tracer("chronous-worker").Start(ctx, "process-job")
	defer span.End()

	if err != nil {
		slog.ErrorContext(ctx, "unable to decode job", "error", err)
		span.RecordError(err)
		jobErrors.Add(ctx, 1)
		return
	}

	span.SetAttributes(
		attribute.String("job.id", jobObj.Id),
		attribute.String("job.type", jobObj.Type),
	)

	slog.InfoContext(ctx, "processing job", "job_id", jobObj.Id, "job_type", jobObj.Type)
	jobsProcessed.Add(ctx, 1)
	slog.InfoContext(ctx, "removing job from processing queue")
	rdb.LRem(ctx, processing_queue, 0, val)
}
