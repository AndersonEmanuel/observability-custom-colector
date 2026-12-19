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

// OfferPoints queues the state and usage points of one cycle without blocking. Each point is a gauge
// or a cumulative monotonic sum after its Kind, with Start as the start time of a counter. Points
// are split into requests that fit every metrics destination; a point that is not a number is not
// written.
func (exporter *Exporter) OfferPoints(value []metricpoint.Point) {
	if len(value) == 0 || len(exporter.destinations[signalMetrics]) == 0 {
		return
	}
	limit := maxPointRequestBytes
	for _, target := range exporter.destinations[signalMetrics] {
		limit = min(limit, target.fragmentLimit)
	}
	limit = max(limit-pointRequestOverhead, 1)
	encoder := newPointEncoder(time.Now())
	for _, point := range value {
		if math.IsNaN(point.Value) || math.IsInf(point.Value, 0) || point.Name == "" {
			continue
		}
		encoded := encoder.point(point)
		if encoder.size > 0 && encoder.size+len(encoded) > limit {
			exporter.offerMetricBody(encoder.request(), encoder.count)
			encoder.reset()
		}
		encoder.add(point, encoded)
	}
	exporter.offerMetricBody(encoder.request(), encoder.count)
}

// pointFamily is the encoded points of one name and kind, in the order they came.
type pointFamily struct {
	name    string
	counter bool
	points  []byte
}

// pointEncoder groups the points of one request by family.
type pointEncoder struct {
	now      time.Time
	families []*pointFamily
	index    map[pointFamilyKey]*pointFamily
	size     int
	count    int
}

type pointFamilyKey struct {
	name    string
	counter bool
}

func newPointEncoder(now time.Time) *pointEncoder {
	return &pointEncoder{now: now, index: map[pointFamilyKey]*pointFamily{}}
}

func (encoder *pointEncoder) reset() {
	encoder.families, encoder.size, encoder.count = nil, 0, 0
	clear(encoder.index)
}

// point returns the NumberDataPoint message of one point.
func (encoder *pointEncoder) point(point metricpoint.Point) []byte {
	var attributes []byte
	for index, pointLabel := range point.Labels {
		if index >= maxPointLabels || pointLabel.Name == "" {
			break
		}
		attributes = append(attributes, label(pointLabel.Name, telemetry.SanitizeLabel(pointLabel.Value, maxPointLabelValue))...)
	}
	at := point.Time
	if at.IsZero() {
		at = encoder.now
	}
	if point.Kind != metricpoint.Counter {
		return message(1, attributes, nanos(3, at), double(point.Value))
	}
	start := point.Start
	if start.IsZero() || start.After(at) {
		start = processStartTime
		if start.After(at) {
			start = at
		}
	}
	return message(1, attributes, nanos(2, start), nanos(3, at), double(point.Value))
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
