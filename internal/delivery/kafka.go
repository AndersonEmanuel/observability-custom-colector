package delivery

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sasl/scram"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/kube"
)

const (
	kafkaMaxMessage = 1 << 20
	kafkaAckTimeout = 10 * time.Second
)

// Kafka produces to the cluster's own topic, acknowledged by every in-sync replica.
type Kafka struct {
	client *kgo.Client
	topic  string
}

// NewKafka reads the password and CA files; it does not connect yet.
func NewKafka(cluster string, settings config.Kafka) (*Kafka, error) {
	password, err := config.ReadSecret(settings.PasswordPath)
	if err != nil {
		return nil, fmt.Errorf("COLLECTOR_KAFKA_PASSWORD_FILE: %w", err)
	}
	auth := scram.Auth{User: settings.Username, Pass: password}
	mechanism := auth.AsSha512Mechanism()
	if settings.Mechanism == "SCRAM-SHA-256" {
		mechanism = auth.AsSha256Mechanism()
	}
	options := []kgo.Opt{
		kgo.SeedBrokers(settings.Brokers...),
		kgo.ClientID("log-sentinel-collector"),
		kgo.SASL(mechanism),
		kgo.RequiredAcks(kgo.AllISRAcks()), // the producer is idempotent by default
		kgo.ProducerBatchMaxBytes(kafkaMaxMessage),
		kgo.ProducerBatchCompression(kgo.NoCompression()),
		kgo.ProducerLinger(0),
		kgo.MaxBufferedBytes(4 * kafkaMaxMessage),
		kgo.RecordDeliveryTimeout(kafkaAckTimeout),
		kgo.DisableClientMetrics(), // telemetry about this client stays off
	}
	if !settings.AllowPlaintext {
		// Without a CA file the system trust store is used.
		trust := &tls.Config{MinVersion: tls.VersionTLS12}
		if settings.CAPath != "" {
			if trust.RootCAs, err = kube.LoadCA(settings.CAPath); err != nil {
				return nil, fmt.Errorf("COLLECTOR_KAFKA_CA_FILE: %w", err)
			}
		}
		options = append(options, kgo.DialTLSConfig(trust))
	}
	client, err := kgo.NewClient(options...)
	if err != nil {
		return nil, errors.New("the Kafka settings are not usable")
	}
	return &Kafka{client: client, topic: "telemetry." + cluster}, nil
}

// Send waits at most kafkaAckTimeout for the acknowledgement. A batch that times out may still
// arrive and is sent again later: the central instance recognizes its batch_id.
func (kafka *Kafka) Send(requestContext context.Context, body []byte) (Result, string) {
	done := make(chan error, 1)
	record := &kgo.Record{Topic: kafka.topic, Value: body}
	kafka.client.TryProduce(requestContext, record, func(_ *kgo.Record, err error) { done <- err })
	timer := time.NewTimer(kafkaAckTimeout)
	defer timer.Stop()
	select {
	case err := <-done:
		switch {
		case err == nil:
			return Delivered, ""
		case errors.Is(err, kerr.MessageTooLarge):
			return Rejected, "too_large"
		default:
			return Retry, "kafka_error"
		}
	case <-timer.C:
		return Retry, "kafka_timeout"
	case <-requestContext.Done():
		return Retry, "canceled"
	}
}

// Close drops what is still in flight; undelivered batches are only in memory.
func (kafka *Kafka) Close() { kafka.client.Close() }
