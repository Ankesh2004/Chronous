package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"

	"github.com/IBM/sarama"
	consulapi "github.com/hashicorp/consul/api"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/metric"
)

var (
	TOPIC      = ""
	PORT       = ""
	BROKERS    = ""
	REDIS_URL  = ""
	CONSUL_URL = ""

	messagesConsumed  metric.Int64Counter
	duplicatesCounter metric.Int64Counter
)

func init() {
	flag.StringVar(&TOPIC, "topic", "task", "the topic to send messages to")
	flag.StringVar(&PORT, "port", "8000", "the port to start the server on")
	flag.StringVar(&BROKERS, "brokers", "localhost:9092", "comma seperated list of brokers to connect to")
	flag.StringVar(&TASK_QUEUE, "task-queue", "task_queue", "the task queue")
	flag.StringVar(&PROCESSING_QUEUE, "processing-queue", "processing_queue", "the processing queue")
	flag.StringVar(&REDIS_URL, "redis-url", "localhost:6379", "the redis url")
	flag.StringVar(&CONSUL_URL, "consul-url", "localhost:8500", "the consul url")

	flag.Parse()
}

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	cleanup, err := initTelemetry(ctx, "chronous-jqrelay")
	if err != nil {
		slog.Error("failed to init telemetry", "error", err)
		os.Exit(1)
	}
	defer cleanup()

	// Metrics
	meter := otel.Meter("chronous-jqrelay")
	messagesConsumed, _ = meter.Int64Counter("jqrelay.messages.consumed")
	duplicatesCounter, _ = meter.Int64Counter("jqrelay.messages.duplicates")

	keepRunning := true
	JqRelayConfig = Config{Kafka: KafkaConfig{Brokers: strings.Split(BROKERS, ","), Topic: TOPIC}, Redis: RedisConfig{Url: REDIS_URL}, Consul: ConsulConfig{Url: CONSUL_URL}}
	slog.Info("Starting consumer", "topic", JqRelayConfig.Kafka.Topic)

	// init consumer
	consumerConfig := sarama.NewConfig()
	consumer := Consumer{ready: make(chan bool, 1)}
	cg, err := sarama.NewConsumerGroup(JqRelayConfig.Kafka.Brokers, "taskProcessors", consumerConfig)
	if err != nil {
		slog.Error("Error creating consumer group", "error", err)
		os.Exit(1)
	}

	// init consul client
	consulConfig := consulapi.Config{Address: JqRelayConfig.Consul.Url}
	consulClient, err := consulapi.NewClient(&consulConfig)

	wg := sync.WaitGroup{}
	wg.Add(1)

	go func() {
		defer wg.Done()
		// Attempt to acquire consul lock
		slog.Info("Acquiring consul lock...")
		lock, err := consulClient.LockKey(JqRelayConfig.Kafka.Topic)
		if err != nil {
			slog.Error("Unable to creating lock key", "error", err)
			os.Exit(1)
		}
		lockChan, err := lock.Lock(nil)
		if err != nil {
			slog.Error("Unable to creating acquiring lock", "error", err)
			os.Exit(1)
		}
		defer func() {
			slog.Info("Releasing consul lock...")
			if err := lock.Unlock(); err != nil {
				slog.Error("Error occured while releasing lock", "error", err)
				os.Exit(1)
			}
		}()
		// Process messages
		for {
			if err := cg.Consume(ctx, strings.Split(JqRelayConfig.Kafka.Topic, ","), &consumer); err != nil {
				if errors.Is(err, sarama.ErrClosedConsumerGroup) {
					return
				}
				slog.Error("Error from consumer", "error", err)
				os.Exit(1)
			}
			if ctx.Err() != nil {
				return
			}
			consumer.ready = make(chan bool)
			select {
			case <-lockChan:
				slog.Info("Consul lock lost prematurely")
				cancel()
			}
		}
	}()

	<-consumer.ready
	slog.Info("Consumer running...")
	sigterm := make(chan os.Signal, 1)
	signal.Notify(sigterm, syscall.SIGINT, syscall.SIGTERM, syscall.SIGKILL)
	for keepRunning {
		select {
		case <-sigterm:
			slog.Info("Sigterm recieved: exiting...")
			keepRunning = false
		case <-ctx.Done():
			slog.Info("Context cancelled: exiting...")
			keepRunning = false
		}
	}
	cancel()
	wg.Wait()
	if err := cg.Close(); err != nil {
		slog.Error("Error closing consumer", "error", err)
		os.Exit(1)
	}
}
