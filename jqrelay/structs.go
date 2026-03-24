package main

import (
	"context"
	"log/slog"

	"github.com/IBM/sarama"
	"github.com/dnwe/otelsarama"
	"github.com/redis/go-redis/v9"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
)

type RedisConfig struct {
	Url string `json:"url"`
}

type ConsulConfig struct {
	Url string `json:"url"`
}

type KafkaConfig struct {
	Brokers []string `json:"brokers"`
	Topic   string   `json:"topic"`
}
type Config struct {
	Port   string       `json:"port"`
	Kafka  KafkaConfig  `json:"kafkaConfig"`
	Redis  RedisConfig  `json:"redisConfig"`
	Consul ConsulConfig `json:"consulConfig"`
}

type Job struct {
	Id      string `json:"jobId"`
	Type    string `json:"jobType"`
	Payload string `json:"payload"`
	TraceID string `json:"traceId,omitempty"`
	SpanID  string `json:"spanId,omitempty"`
}

type Consumer struct {
	ready chan bool
}

func (c *Consumer) Setup(session sarama.ConsumerGroupSession) error {
	close(c.ready)
	return nil
}

func (c *Consumer) Cleanup(session sarama.ConsumerGroupSession) error {
	return nil
}

func (c *Consumer) ConsumeClaim(session sarama.ConsumerGroupSession, claim sarama.ConsumerGroupClaim) error {
	rdb := redis.NewClient(&redis.Options{
		Addr:     JqRelayConfig.Redis.Url,
		Password: "", // no password set
		DB:       0,  // use default DB
	})
	for {
		select {
		case msg, ok := <-claim.Messages():
			if !ok {
				slog.Info("Message channel was closed")
				return nil
			}

			// Extract trace context from Kafka headers (linked to kafkagate)
			ctx := otel.GetTextMapPropagator().Extract(
				context.Background(),
				otelsarama.NewConsumerMessageCarrier(msg),
			)
			ctx, span := otel.Tracer("chronous-jqrelay").Start(ctx, "consume-kafka-message")
			span.SetAttributes(
				attribute.String("kafka.topic", msg.Topic),
				attribute.Int("kafka.partition", int(msg.Partition)),
			)

			err := sendToRedis(ctx, rdb, string(msg.Value), TASK_QUEUE, PROCESSING_QUEUE)
			if err != nil {
				slog.ErrorContext(ctx, "Error sending message to redis", "error", err)
				span.RecordError(err)
			} else {
				// Mark the message as processed
				session.MarkMessage(msg, "")
				messagesConsumed.Add(ctx, 1)
			}
			span.End()

		case <-session.Context().Done():
			return nil
		}
	}
}
