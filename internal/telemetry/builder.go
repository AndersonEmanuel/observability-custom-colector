package telemetry

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"fmt"
)

// MaxBatchBytes keeps every batch below the intake's 1 MiB body cap.
const MaxBatchBytes = 900 * 1024

// Builder turns one cycle's observations into batches numbered by a growing sequence.
type Builder struct {
	cluster  string
	version  string
	maxItems int
	sequence int64
}

// NewBuilder packs at most maxItems samples, pods and events in each batch.
func NewBuilder(cluster, version string, maxItems int) *Builder {
	return &Builder{cluster: cluster, version: version, maxItems: maxItems}
}

type envelope struct {
	Version          int               `json:"version"`
	BatchID          string            `json:"batch_id"`
	Sequence         int64             `json:"sequence"`
	CollectorVersion string            `json:"collector_version"`
	Cluster          string            `json:"cluster"`
	Samples          []json.RawMessage `json:"samples"`
	Pods             []json.RawMessage `json:"pods"`
	Events           []json.RawMessage `json:"events"`
	Resources        []json.RawMessage `json:"resources,omitempty"`
}

// Build encodes the cycle as batches. It returns at least one: an empty batch still tells the
// central instance that the cluster is reporting. The lists share MaxBatchBytes: a third each, or a
// quarter when there are resources.
func (builder *Builder) Build(
	samples []MetricSample, pods []PodStatus, events []Event, resources []ResourceStatus,
) ([][]byte, error) {
	budget := MaxBatchBytes / 3
	if len(resources) > 0 {
		budget = MaxBatchBytes / 4
	}
	sampleParts, err := pack(samples, builder.maxItems, budget)
	if err != nil {
		return nil, err
	}
	podParts, err := pack(pods, builder.maxItems, budget)
	if err != nil {
		return nil, err
	}
	eventParts, err := pack(events, builder.maxItems, budget)
	if err != nil {
		return nil, err
	}
	resourceParts, err := pack(resources, builder.maxItems, budget)
	if err != nil {
		return nil, err
	}
	count := max(len(sampleParts), len(podParts), len(eventParts), len(resourceParts), 1)
	batches := make([][]byte, 0, count)
	for index := range count {
		body, err := encode(envelope{
			Version:          1,
			BatchID:          newUUID(),
			Sequence:         builder.sequence,
			CollectorVersion: builder.version,
			Cluster:          builder.cluster,
			Samples:          at(sampleParts, index),
			Pods:             at(podParts, index),
			Events:           at(eventParts, index),
			Resources:        at(resourceParts, index), // left out of the JSON when empty
		})
		if err != nil {
			return nil, err
		}
		builder.sequence++
		batches = append(batches, body)
	}
	return batches, nil
}

func pack[T any](items []T, maxItems, budget int) ([][]json.RawMessage, error) {
	var parts [][]json.RawMessage
	var current []json.RawMessage
	var buffer bytes.Buffer // reused: a cycle encodes thousands of items
	size := 0
	for _, item := range items {
		buffer.Reset()
		if err := encodeTo(&buffer, item); err != nil {
			return nil, err
		}
		raw := bytes.Clone(buffer.Bytes())
		if len(current) > 0 && (len(current) >= maxItems || size+len(raw)+1 > budget) {
			parts = append(parts, current)
			current, size = nil, 0
		}
		current = append(current, raw)
		size += len(raw) + 1
	}
	if len(current) > 0 {
		parts = append(parts, current)
	}
	return parts, nil
}

// at returns an empty, never nil, list past the end: the schema refuses null.
func at(parts [][]json.RawMessage, index int) []json.RawMessage {
	if index < len(parts) {
		return parts[index]
	}
	return []json.RawMessage{}
}

func encode(value any) ([]byte, error) {
	var buffer bytes.Buffer
	err := encodeTo(&buffer, value)
	return buffer.Bytes(), err
}

// encodeTo writes JSON without escaping <, > and &, which would grow the text past its byte budget.
func encodeTo(buffer *bytes.Buffer, value any) error {
	encoder := json.NewEncoder(buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return fmt.Errorf("encode telemetry: %w", err)
	}
	buffer.Truncate(buffer.Len() - 1) // the newline Encode adds
	return nil
}

// newUUID returns a random (version 4) UUID. crypto/rand.Read never fails: it aborts the process.
func newUUID() string {
	var identifier [16]byte
	_, _ = rand.Read(identifier[:])
	identifier[6] = identifier[6]&0x0f | 0x40
	identifier[8] = identifier[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", identifier[:4], identifier[4:6], identifier[6:8], identifier[8:10], identifier[10:])
}
