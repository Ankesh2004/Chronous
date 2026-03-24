package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"net/http"
	"strings"

	"github.com/IBM/sarama"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
)

var (
	VERSION = ""
	TOPIC   = ""
	PORT    = ""
	BROKERS = ""
)

func init() {
	flag.StringVar(&VERSION, "version", "0.11.0.0", "apache kafka version")
	flag.StringVar(&TOPIC, "topic", "task", "the topic to send messages to")
	flag.StringVar(&PORT, "port", "8000", "the port to start the server on")
	flag.StringVar(&BROKERS, "brokers", "localhost:9092", "comma seperated list of brokers to connect to")

	flag.Parse()
}

func main() {
	ctx := context.Background()
	cleanup, err := initTelemetry(ctx, "chronous-kafkagate")
	if err != nil {
		log.Fatalf("failed to init telemetry: %v", err)
	}
	defer cleanup()

	var config Config = Config{Port: PORT, Kafka: KafkaConfig{Brokers: strings.Split(BROKERS, ","), Topic: TOPIC}}

	// Create custom metrics
	meter := otel.Meter("chronous-kafkagate")
	jobsReceived, _ := meter.Int64Counter("kafkagate.jobs.received")
	jobsProduced, _ := meter.Int64Counter("kafkagate.jobs.produced")
	jobsErrors, _ := meter.Int64Counter("kafkagate.jobs.errors")

	// Create kafka producer
	producerConfg := sarama.NewConfig()
	producerConfg.Producer.Return.Successes = true
	producer, err := sarama.NewSyncProducer(config.Kafka.Brokers, producerConfg)
	if err != nil {
		log.Fatalln("Error while creating kafka producer.", err)
	}
	clusterAdmin, err := sarama.NewClusterAdmin(config.Kafka.Brokers, producerConfg)
	if err != nil {
		log.Fatalln("Error while creating kafka cluster admin.", err)
	}
	numBrokers := len(config.Kafka.Brokers)
	err = clusterAdmin.CreateTopic(config.Kafka.Topic, &sarama.TopicDetail{
		ReplicationFactor: int16(numBrokers),
		NumPartitions:     1,
	}, false)
	if err != nil {
		log.Println(err)
	}
	defer func() {
		if err := producer.Close(); err != nil {
			log.Fatalln("Unable to close producer")
		}
		if err := clusterAdmin.Close(); err != nil {
			log.Fatalln("Unable to close cluster admin")
		}
	}()

	handler := otelhttp.NewHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reqCtx := r.Context()
		jobsReceived.Add(reqCtx, 1)
		var message HttpResponse
		var jobObj Job

		w.Header().Set("Content-Type", "application/json")

		// Decode request body
		decoder := json.NewDecoder(r.Body)
		err = decoder.Decode(&jobObj)
		if err != nil {
			jobsErrors.Add(reqCtx, 1)
			slog.ErrorContext(reqCtx, "unable to decode json", "error", err)
			errMessage := fmt.Sprintf("Unable to encode json. %v", err)
			handleErrors(w, errMessage, http.StatusInternalServerError)
			return
		}
		if jobObj.Payload == "" || jobObj.Type == "" {
			jobsErrors.Add(reqCtx, 1)
			errMessage := "Unable to deserialize data, one of jobId, jobType or payload not set"
			handleErrors(w, errMessage, http.StatusBadRequest)
			return
		}

		// Send job to kafka topic
		jobObj.Id = hash(jobObj.Type, jobObj.Payload)
		bytes, err := json.Marshal(jobObj)
		if err != nil {
			jobsErrors.Add(reqCtx, 1)
			slog.ErrorContext(reqCtx, "unable to encode json", "error", err)
			errMessage := fmt.Sprintf("Unable to encode json. %v", err)
			handleErrors(w, errMessage, http.StatusInternalServerError)
			return
		}
		
		// Map OTel trace context into Kafka headers
		producerMessage := sarama.ProducerMessage{Topic: TOPIC, Value: sarama.StringEncoder(string(bytes))}
		
		partition, offset, err := producer.SendMessage(&producerMessage)
		if err != nil {
			jobsErrors.Add(reqCtx, 1)
			slog.ErrorContext(reqCtx, "failed to send job to kafka", "error", err)
			errMessage := fmt.Sprintf("Error sending job to kafka. %v", err)
			handleErrors(w, errMessage, http.StatusInternalServerError)
			return
		}

		message.Message = fmt.Sprintf("Job %s added to kafka, partition: %d, offset: %d", jobObj.Id, partition, offset)
		slog.InfoContext(reqCtx, "job produced", "job_id", jobObj.Id, "partition", partition)
		jobsProduced.Add(reqCtx, 1)
		w.WriteHeader(http.StatusOK)
		json.NewEncoder(w).Encode(message)

	}), "POST /job")

	port := config.Port
	if port == "" {
		port = fmt.Sprintf("%v", config.Port)
	}

	slog.Info("Starting listener", "port", port)

	http.ListenAndServe(fmt.Sprintf(":%s", port), handler)
}
