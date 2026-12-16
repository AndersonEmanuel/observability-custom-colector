package collector

import (
	"container/list"
	"strconv"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/kube"
	"andersonemanuel/log-sentinel-collector/internal/telemetry"
)

const maxFuture = 5 * time.Minute

// The event reasons that say something about a service's health; every other event is ignored.
var eventReasons = map[string]string{
	"OOMKilled":        telemetry.ReasonOOMKilled,
	"BackOff":          telemetry.ReasonCrashBackoff,
	"FailedScheduling": telemetry.ReasonPodsNotReady,
	"Unhealthy":        telemetry.ReasonPodsNotReady,
	"Failed":           telemetry.ReasonMetricsUnavailable,
}

// newEvents converts the pod events not yet forwarded. An event is forwarded again when its count
// or time changes.
func newEvents(
	cluster string, events []kube.Event, pods []kube.Pod, owners kube.Controllers,
	seen *seenEvents, now time.Time,
) []telemetry.Event {
	type podKey struct{ namespace, name string }
	byName := make(map[podKey]int, len(pods))
	for index, pod := range pods {
		byName[podKey{pod.Metadata.Namespace, pod.Metadata.Name}] = index
	}
	var result []telemetry.Event
	for _, event := range events {
		reason, relevant := eventReasons[event.Reason]
		if !relevant || event.InvolvedObject.Kind != "Pod" {
			continue
		}
		index, known := byName[podKey{event.InvolvedObject.Namespace, event.InvolvedObject.Name}]
		if !known {
			continue
		}
		identity := identityOf(cluster, pods[index], owners)
		moment := eventText(event)
		uniqueIdentifier := event.Metadata.UID
		if uniqueIdentifier == "" {
			uniqueIdentifier = event.Metadata.Namespace + "/" + event.Metadata.Name
		}
		if !identity.Valid() || !seen.add(uniqueIdentifier, strconv.FormatInt(event.Count, 10)+"|"+moment) {
			continue
		}
		result = append(result, telemetry.Event{
			Timestamp: eventTime(moment, now),
			Identity:  identity,
			Reason:    reason,
			Message:   telemetry.SanitizeMessage(event.Message),
			Count:     min(max(event.Count, 1), telemetry.MaxEventCount),
		})
	}
	return result
}

func eventText(event kube.Event) string {
	for _, value := range []string{event.LastTimestamp, event.EventTime, event.FirstTimestamp} {
		if value != "" && len(value) <= 64 {
			return value
		}
	}
	return ""
}

// eventTime falls back to now for a missing, malformed or future time.
func eventTime(raw string, now time.Time) time.Time {
	moment, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil || moment.Year() < 1970 || moment.After(now.Add(maxFuture)) {
		return now
	}
	return moment.UTC()
}

// seenEvents remembers the last forwarded version of each event, least recently forwarded out first.
type seenEvents struct {
	limit int
	order *list.List
	items map[string]*list.Element
}

type seenEvent struct{ uniqueIdentifier, version string }

func newSeenEvents(limit int) *seenEvents {
	return &seenEvents{limit: limit, order: list.New(), items: map[string]*list.Element{}}
}

// add reports whether this version of the event is new, and remembers it.
func (seenEvents *seenEvents) add(uniqueIdentifier, version string) bool {
	if element, ok := seenEvents.items[uniqueIdentifier]; ok {
		known := element.Value.(*seenEvent)
		seenEvents.order.MoveToBack(element)
		if known.version == version {
			return false
		}
		known.version = version
		return true
	}
	seenEvents.items[uniqueIdentifier] = seenEvents.order.PushBack(&seenEvent{uniqueIdentifier, version})
	if seenEvents.order.Len() > seenEvents.limit {
		oldest := seenEvents.order.Remove(seenEvents.order.Front()).(*seenEvent)
		delete(seenEvents.items, oldest.uniqueIdentifier)
	}
	return true
}
