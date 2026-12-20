package telemetry

import (
	"bytes"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math"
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

// NewBuilder packs at most maxItems observations in total in each batch.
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
// central instance that the cluster is reporting. All lists share the item and byte limits.
func (builder *Builder) Build(
	samples []MetricSample, pods []PodStatus, events []Event, resources []ResourceStatus,
) ([][]byte, error) {
	packer := batchPacker{builder: builder}
	packer.reset()
	// Reserve the longest sequence, a UUID and the optional resources field.
	packer.current.Sequence = math.MaxInt64
	metadata, err := encode(packer.current)
	if err != nil {
		return nil, err
	}
	packer.budget = MaxBatchBytes - len(metadata) - len(",\"resources\":[]")
	if packer.budget <= 0 {
		return nil, errBatchTooLarge
	}
	if err := pack(&packer, samples, &packer.current.Samples); err != nil {
		return nil, err
	}
	if err := pack(&packer, pods, &packer.current.Pods); err != nil {
		return nil, err
	}
	if err := pack(&packer, events, &packer.current.Events); err != nil {
		return nil, err
	}
	if err := pack(&packer, resources, &packer.current.Resources); err != nil {
		return nil, err
	}
	if err := packer.flush(); err != nil {
		return nil, err
	}
	builder.sequence += int64(len(packer.batches))
	return packer.batches, nil
}

var errBatchTooLarge = errors.New("telemetry batch too large")

type batchPacker struct {
	builder             *Builder
	current             envelope
	batches             [][]byte
	budget, size, count int
}

func (packer *batchPacker) reset() {
	packer.current = envelope{
		Version: 1, BatchID: newUUID(), CollectorVersion: packer.builder.version, Cluster: packer.builder.cluster,
		Samples: []json.RawMessage{}, Pods: []json.RawMessage{}, Events: []json.RawMessage{},
	}
	packer.size, packer.count = 0, 0
}

func (packer *batchPacker) flush() error {
	packer.current.Sequence = packer.builder.sequence + int64(len(packer.batches))
	body, err := encode(packer.current)
	if err != nil {
		return err
	}
	packer.batches = append(packer.batches, body)
	return nil
}

// destination points into packer.current and stays valid when reset replaces its contents.
func pack[T any](packer *batchPacker, items []T, destination *[]json.RawMessage) error {
	var buffer bytes.Buffer
	for _, item := range items {
		buffer.Reset()
		if err := encodeTo(&buffer, item); err != nil {
			return err
		}
		size := buffer.Len() + 1 // include a comma even for the first item
		if size > packer.budget {
			return errBatchTooLarge
		}
		if packer.count > 0 && (packer.count >= packer.builder.maxItems || packer.size+size > packer.budget) {
			if err := packer.flush(); err != nil {
				return err
			}
			packer.reset()
		}
		*destination = append(*destination, bytes.Clone(buffer.Bytes()))
		packer.size += size
		packer.count++
	}
	return nil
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
