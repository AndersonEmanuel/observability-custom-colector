package export

import (
	"math"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/metricpoint"
	"andersonemanuel/log-sentinel-collector/internal/otlp"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const (
	// maxPointLabels bounds the labels of one point; more are not written.
	maxPointLabels = 32
	// maxPointLabelValue bounds one label value, as the image label of the usage metrics.
	maxPointLabelValue = 512
	// maxPointRequestBytes bounds one encoded request of points, below every fragment limit.
	maxPointRequestBytes = 1 << 20
	// pointRequestOverhead is room for the resource and the metric names around the points.
	pointRequestOverhead = 4 << 10
)

// OfferPoints queues the state and usage points of one cycle without waiting for queue space. Each point is a gauge
// or a cumulative monotonic sum after its Kind, with Start as the start time of a counter. Points
// are split into requests that fit every metrics destination; a point that is not a number is not
// written.
func (exporter *Exporter) OfferPoints(value []metricpoint.Point) {
	if len(value) == 0 || len(exporter.destinations[signalMetrics]) == 0 {
		return
	}
	// Encode each point once. Only destinations with different sender counts
	// need separate request assembly.
	type partition struct {
		targets  []*destination
		encoders []*pointEncoder
		limit    int
	}
	now := time.Now()
	var partitions []partition
	for senders, targets := range exporter.metricTargets() {
		limit := maxPointRequestBytes
		for _, target := range targets {
			limit = min(limit, target.fragmentLimit)
		}
		partitions = append(partitions, partition{targets, make([]*pointEncoder, senders), max(limit-pointRequestOverhead, 1)})
	}
	for _, point := range value {
		if math.IsNaN(point.Value) || math.IsInf(point.Value, 0) || point.Name == "" {
			continue
		}
		encoded, series := encodePoint(point, now)
		for _, group := range partitions {
			index := int(series % uint64(len(group.encoders))) // #nosec G115 -- bounded by sender count
			encoder := group.encoders[index]
			if encoder == nil {
				encoder = newPointEncoder()
				group.encoders[index] = encoder
			}
			if encoder.size > 0 && encoder.size+len(encoded) > group.limit {
				exporter.offerMetricBody(group.targets, index, encoder.request(), encoder.count)
				encoder.reset()
			}
			encoder.add(point, encoded)
		}
	}
	for _, group := range partitions {
		for index, encoder := range group.encoders {
			if encoder != nil {
				exporter.offerMetricBody(group.targets, index, encoder.request(), encoder.count)
			}
		}
	}
}

// pointFamily is the encoded points of one name and kind, in the order they came.
type pointFamily struct {
	name    string
	counter bool
	points  []byte
}

// pointEncoder groups the points of one request by family.
type pointEncoder struct {
	families []*pointFamily
	index    map[pointFamilyKey]*pointFamily
	size     int
	count    int
}

type pointFamilyKey struct {
	name    string
	counter bool
}

func newPointEncoder() *pointEncoder {
	return &pointEncoder{index: map[pointFamilyKey]*pointFamily{}}
}

func (encoder *pointEncoder) reset() {
	encoder.families, encoder.size, encoder.count = nil, 0, 0
	clear(encoder.index)
}

// Hash the emitted label pairs independently so order, discarded bytes, timestamps
// and sample values cannot move a series to a different worker.
func encodePoint(point metricpoint.Point, now time.Time) ([]byte, uint64) {
	series := hashOf(point.Name)
	var attributes []byte
	for index, pointLabel := range point.Labels {
		if index >= maxPointLabels || pointLabel.Name == "" {
			break
		}
		pair := label(pointLabel.Name, telemetry.SanitizeLabel(pointLabel.Value, maxPointLabelValue))
		series ^= hashBytes(pair)
		attributes = append(attributes, pair...)
	}
	at := point.Time
	if at.IsZero() {
		at = now
	}
	if point.Kind != metricpoint.Counter {
		return message(1, attributes, nanos(3, at), double(point.Value)), series
	}
	start := point.Start
	if start.IsZero() || start.After(at) {
		start = processStartTime
		if start.After(at) {
			start = at
		}
	}
	return message(1, attributes, nanos(2, start), nanos(3, at), double(point.Value)), series
}

func (encoder *pointEncoder) add(point metricpoint.Point, encoded []byte) {
	key := pointFamilyKey{point.Name, point.Kind == metricpoint.Counter}
	family := encoder.index[key]
	if family == nil {
		family = &pointFamily{name: point.Name, counter: key.counter}
		encoder.index[key] = family
		encoder.families = append(encoder.families, family)
		encoder.size += len(point.Name) + 16
	}
	family.points = append(family.points, encoded...)
	encoder.size += len(encoded)
	encoder.count++
}

// request returns one ExportMetricsServiceRequest with every family, or nil when there is none.
func (encoder *pointEncoder) request() []byte {
	if len(encoder.families) == 0 {
		return nil
	}
	var metrics []byte
	for _, family := range encoder.families {
		data := message(5, family.points)
		if family.counter {
			data = message(7, family.points, varint(2, 2), varint(3, 1)) // cumulative, monotonic sum
		}
		metrics = append(metrics, message(2, stringField(1, family.name), data)...)
	}
	resourceAttributes := otlp.Resource{Attributes: []otlp.Attribute{otlp.String("service.name", "log-sentinel-collector")}}
	return message(1, message(1, resource(resourceAttributes)), message(2, metrics))
}
