package export

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

// A fragment is one admitted piece of a request: whole ResourceLogs or ResourceSpans messages
// (or Loki stream objects) of one shard. Fragments of the same shard can be concatenated into one
// request, which is how a worker builds batches up to the batch size, as loki.write does.
type fragment struct {
	body     []byte // uncompressed payload; nil while it waits on disk
	size     int    // bytes of the payload
	physical int    // bytes charged to the queue: the payload in memory, the whole file on disk
	count    int    // records or spans
	streams  int    // resources or Loki streams
	admitted time.Time
	sequence uint64 // the disk record; 0 in memory
}

// planned is a fragment and the shard that owns it.
type planned struct {
	shard    int
	fragment *fragment
}

// lokiIndexLabels are the resource attributes that Loki's OTLP ingestion turns into stream labels
// by default. They also choose the shard of a stream, so that one stream stays in order.
var lokiIndexLabels = []string{"cloud.availability_zone", "cloud.region", "container.name", "deployment.environment",
	"k8s.cluster.name", "k8s.container.name", "k8s.cronjob.name", "k8s.daemonset.name", "k8s.deployment.name",
	"k8s.job.name", "k8s.namespace.name", "k8s.pod.name", "k8s.replicaset.name", "k8s.statefulset.name",
	"service.instance.id", "service.name", "service.namespace"}

const (
	maxExternalLabels      = 32
	maxExternalLabelsBytes = 4 << 10
	maxLabelValueBytes     = 1024
	chunkFraming           = 24                    // the most bytes that the message headers of one chunk add
	lokiEnvelopeSize       = len(`{"streams":[]}`) // what a Loki push request adds to its streams
)

// externalLabel is one validated name=value line of an EXTERNAL_LABELS_FILE.
type externalLabel struct{ name, value string }

func readExternalLabels(path string, signal, index int) ([]externalLabel, error) {
	if path == "" {
		return nil, nil
	}
	name := settingName(signal, index, "EXTERNAL_LABELS_FILE")
	raw, err := boundedFile(path, maxExternalLabelsBytes)
	if err != nil || len(raw) > maxExternalLabelsBytes {
		return nil, fmt.Errorf("%s is too large or cannot be read", name)
	}
	var labels []externalLabel
	seen := map[string]bool{}
	for line := range strings.SplitSeq(string(raw), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		labelName, value, found := strings.Cut(line, "=")
		labelName, value = strings.TrimSpace(labelName), strings.TrimSpace(value)
		if !found || !validLabelName(labelName) || seen[labelName] || value == "" || len(value) > maxLabelValueBytes ||
			!utf8.ValidString(value) || strings.ContainsFunc(value, func(character rune) bool { return character < 32 || character == 127 }) {
			return nil, fmt.Errorf("%s contains an invalid label", name)
		}
		if len(labels) == maxExternalLabels {
			return nil, fmt.Errorf("%s has more than %d labels", name, maxExternalLabels)
		}
		seen[labelName] = true
		labels = append(labels, externalLabel{labelName, value})
	}
	return labels, nil
}

func validLabelName(value string) bool {
	if value == "" || len(value) > 128 || strings.HasPrefix(value, "__") {
		return false
	}
	for index, character := range value {
		letter := character == '_' || (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z')
		if !letter && (index == 0 || character < '0' || character > '9') {
			return false
		}
	}
	return true
}

// lokiLabelName turns an attribute key into a Loki label name, as Loki's OTLP ingestion does.
func lokiLabelName(key string) string {
	var builder strings.Builder
	for index, character := range key {
		valid := character == '_' || (character >= 'a' && character <= 'z') || (character >= 'A' && character <= 'Z') ||
			(index > 0 && character >= '0' && character <= '9')
		if valid {
			builder.WriteRune(character)
		} else {
			builder.WriteByte('_')
		}
	}
	return builder.String()
}

// resourceIdentity is the canonical, collision-free identity of a resource.
func resourceIdentity(attributes []otlp.Attribute) string {
	pairs := make([]string, 0, len(attributes))
	for _, attribute := range attributes {
		pairs = append(pairs, attribute.Key+"\x00"+attribute.Value.StringValue)
	}
	slices.Sort(pairs)
	return strings.Join(pairs, "\x01")
}

func hashOf(value string) uint64 {
	return hashBytes([]byte(value))
}

func hashBytes(value []byte) uint64 {
	hash := fnv.New64a()
	_, _ = hash.Write(value)
	return hash.Sum64()
}

// streamKey hashes the attributes that become Loki stream labels, plus the external labels.
func streamKey(attributes []otlp.Attribute, external []externalLabel) uint64 {
	var pairs []string
	for _, attribute := range attributes {
		if slices.Contains(lokiIndexLabels, attribute.Key) {
			pairs = append(pairs, attribute.Key+"\x00"+attribute.Value.StringValue)
		}
	}
	for _, label := range external {
		pairs = append(pairs, label.name+"\x00"+label.value)
	}
	slices.Sort(pairs)
	return hashOf(strings.Join(pairs, "\x01"))
}

// logGroup is the records of one resource in one request, in their order.
type logGroup struct {
	resource []otlp.Attribute
	records  []otlp.LogRecord
}

func groupLogs(value otlp.LogsRequest) []logGroup {
	positions := map[string]int{}
	var groups []logGroup
	for _, resourceLogs := range value.ResourceLogs {
		identity := resourceIdentity(resourceLogs.Resource.Attributes)
		position, found := positions[identity]
		if !found {
			position = len(groups)
			positions[identity] = position
			groups = append(groups, logGroup{resource: resourceLogs.Resource.Attributes})
		}
		for _, scope := range resourceLogs.ScopeLogs {
			groups[position].records = append(groups[position].records, scope.LogRecords...)
		}
	}
	return groups
}

// fragmentBuilder fills one fragment per shard and starts a new one at the size or stream limit.
type fragmentBuilder struct {
	limit, maxStreams int
	json              bool
	current           []*fragment
	output            []planned
	tooLarge          int
}

// The admission time of a fragment is set when it is stored, not here (see Exporter.commit).
func newFragmentBuilder(limit, maxStreams, shards int, json bool) *fragmentBuilder {
	return &fragmentBuilder{limit: limit, maxStreams: maxStreams, json: json, current: make([]*fragment, shards)}
}

func (builder *fragmentBuilder) add(shard int, chunk []byte, count int) {
	current := builder.current[shard]
	separator := 0
	if builder.json && current != nil {
		separator = 1
	}
	if current != nil && (current.size+separator+len(chunk) > builder.limit || (builder.maxStreams > 0 && current.streams+1 > builder.maxStreams)) {
		builder.output = append(builder.output, planned{shard, current})
		current, separator = nil, 0
	}
	if current == nil {
		current = &fragment{}
		builder.current[shard] = current
	}
	if separator == 1 {
		current.body = append(current.body, ',')
	}
	current.body = append(current.body, chunk...)
	current.size, current.count, current.streams = len(current.body), current.count+count, current.streams+1
}

func (builder *fragmentBuilder) finish() []planned {
	for shard, current := range builder.current {
		if current != nil {
			builder.output = append(builder.output, planned{shard, current})
			builder.current[shard] = nil
		}
	}
	return builder.output
}

// chunks splits encoded items (records or spans) into chunks whose framed size fits the limit.
// head is the bytes that every chunk repeats. Items that cannot fit alone are counted and skipped.
func (builder *fragmentBuilder) chunks(head int, items [][]byte, emit func(items [][]byte)) {
	start, size := 0, head+chunkFraming
	for index, item := range items {
		if head+chunkFraming+len(item)+1 > builder.limit {
			if index > start {
				emit(items[start:index])
			}
			builder.tooLarge++
			start, size = index+1, head+chunkFraming
			continue
		}
		if size+len(item)+1 > builder.limit && index > start {
			emit(items[start:index])
			start, size = index, head+chunkFraming
		}
		size += len(item) + 1
	}
	if start < len(items) {
		emit(items[start:])
	}
}

// logFragments encodes logs for one destination, split by shard and size.
func (target *destination) logFragments(groups []logGroup) ([]planned, int) {
	builder := newFragmentBuilder(target.fragmentLimit, target.configuration.MaxStreams, len(target.shards), target.loki)
	for _, group := range groups {
		if len(group.records) == 0 {
			continue
		}
		shard := int(streamKey(group.resource, target.externalLabels) % uint64(len(target.shards))) // #nosec G115 -- small
		if target.loki {
			target.lokiChunks(builder, shard, group)
			continue
		}
		attributes := group.resource
		for _, label := range target.externalLabels {
			if !slices.ContainsFunc(attributes, func(attribute otlp.Attribute) bool { return attribute.Key == label.name }) {
				attributes = append(slices.Clip(attributes), otlp.String(label.name, label.value))
			}
		}
		resourceField := message(1, resource(otlp.Resource{Attributes: attributes}))
		records := make([][]byte, len(group.records))
		for index, record := range group.records {
			records[index] = message(2, encodeLogRecord(record))
		}
		builder.chunks(len(resourceField), records, func(items [][]byte) {
			builder.add(shard, message(1, resourceField, message(2, items...)), len(items))
		})
	}
	return builder.finish(), builder.tooLarge
}

// lokiChunks encodes one group as Loki push API streams: indexed labels from a fixed list, every
// other resource attribute and the severity as structured metadata.
func (target *destination) lokiChunks(builder *fragmentBuilder, shard int, group logGroup) {
	labels := map[string]string{}
	metadata := map[string]string{}
	for _, attribute := range group.resource {
		if slices.Contains(lokiIndexLabels, attribute.Key) {
			labels[lokiLabelName(attribute.Key)] = attribute.Value.StringValue
		} else {
			metadata[lokiLabelName(attribute.Key)] = attribute.Value.StringValue
		}
	}
	for _, label := range target.externalLabels {
		if _, present := labels[label.name]; !present {
			labels[label.name] = label.value
		}
	}
	if len(labels) == 0 {
		labels["service_name"] = "unknown_service"
	}
	head, _ := json.Marshal(labels)
	now := time.Now().UnixNano()
	values := make([][]byte, len(group.records))
	for index, record := range group.records {
		timestamp := int64(record.TimeUnixNano) // #nosec G115 -- nanoseconds since 1970 fit
		if timestamp <= 0 {
			timestamp = now
		}
		entry := []any{strconv.FormatInt(timestamp, 10), record.Body.StringValue}
		entryMetadata := metadata
		if record.SeverityText != "" || len(record.Attributes) > 0 || record.TraceID != "" || record.SpanID != "" {
			entryMetadata = make(map[string]string, len(metadata)+len(record.Attributes)+3)
			for key, value := range metadata {
				entryMetadata[key] = value
			}
			for _, attribute := range record.Attributes {
				key := lokiLabelName(attribute.Key)
				_, indexed := labels[key]
				if _, present := entryMetadata[key]; !indexed && !present {
					entryMetadata[key] = attribute.Value.StringValue
				}
			}
			if record.SeverityText != "" {
				entryMetadata["severity_text"] = record.SeverityText
			}
			if record.TraceID != "" {
				entryMetadata["trace_id"] = record.TraceID
			}
			if record.SpanID != "" {
				entryMetadata["span_id"] = record.SpanID
			}
		}
		if len(entryMetadata) > 0 {
			entry = append(entry, entryMetadata)
		}
		values[index], _ = json.Marshal(entry)
	}
	builder.chunks(len(head)+len(`{"stream":,"values":[]}`), values, func(items [][]byte) {
		chunk := make([]byte, 0, len(head)+32)
		chunk = append(append(append(chunk, `{"stream":`...), head...), `,"values":[`...)
		for index, item := range items {
			if index > 0 {
				chunk = append(chunk, ',')
			}
			chunk = append(chunk, item...)
		}
		builder.add(shard, append(chunk, "]}"...), len(items))
	})
}

// traceFragments encodes traces for one destination, split by shard and size.
func (target *destination) traceFragments(value otlp.TracesRequest) ([]planned, int, int) {
	builder := newFragmentBuilder(target.fragmentLimit, 0, len(target.shards), false)
	repaired := 0
	positions := map[string]int{}
	type traceGroup struct {
		resource []otlp.Attribute
		spans    [][]byte
	}
	var groups []traceGroup
	for _, resourceSpans := range value.ResourceSpans {
		identity := resourceIdentity(resourceSpans.Resource.Attributes)
		position, found := positions[identity]
		if !found {
			position = len(groups)
			positions[identity] = position
			groups = append(groups, traceGroup{resource: resourceSpans.Resource.Attributes})
		}
		for _, scope := range resourceSpans.ScopeSpans {
			for _, span := range scope.Spans {
				encoded, invalidParent := encodeSpan(span)
				if invalidParent {
					repaired++
				}
				if encoded != nil {
					groups[position].spans = append(groups[position].spans, message(2, encoded))
				}
			}
		}
	}
	for _, group := range groups {
		if len(group.spans) == 0 {
			continue
		}
		shard := int(hashOf(resourceIdentity(group.resource)) % uint64(len(target.shards))) // #nosec G115 -- small
		resourceField := message(1, resource(otlp.Resource{Attributes: group.resource}))
		builder.chunks(len(resourceField), group.spans, func(items [][]byte) {
			builder.add(shard, message(1, resourceField, message(2, items...)), len(items))
		})
	}
	return builder.finish(), builder.tooLarge, repaired
}

// requestBody joins the fragments of a batch into one request.
func (target *destination) requestBody(batch []*fragment) []byte {
	if !target.loki && len(batch) == 1 {
		return batch[0].body
	}
	total := 0
	for _, item := range batch {
		total += item.size
	}
	if !target.loki {
		body := make([]byte, 0, total)
		for _, item := range batch {
			body = append(body, item.body...)
		}
		return body
	}
	body := make([]byte, 0, total+lokiEnvelopeSize+max(0, len(batch)-1))
	body = append(body, `{"streams":[`...)
	for index, item := range batch {
		if index > 0 {
			body = append(body, ',')
		}
		body = append(body, item.body...)
	}
	return append(body, "]}"...)
}

var errTooLarge = errors.New("too large")
