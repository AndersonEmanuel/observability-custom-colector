package traces

import (
	"encoding/json"
	"strconv"
	"strings"

	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

// flexible is a 64-bit integer that OTLP JSON writes as a string and some senders as a number.
type flexible uint64

func (flexibleValue *flexible) UnmarshalJSON(raw []byte) error {
	value, err := strconv.ParseUint(strings.Trim(string(raw), `"`), 10, 64)
	if err != nil {
		return errJSON
	}
	*flexibleValue = flexible(value)
	return nil
}

var errJSON = &json.UnsupportedValueError{Str: "not an unsigned integer"}

type jsonAttribute struct {
	Key   string `json:"key"`
	Value struct {
		String *string          `json:"stringValue"`
		Bool   *bool            `json:"boolValue"`
		Int    *json.RawMessage `json:"intValue"`
		Double *json.RawMessage `json:"doubleValue"`
	} `json:"value"`
}

type jsonSpan struct {
	TraceID    string          `json:"traceId"`
	SpanID     string          `json:"spanId"`
	ParentID   string          `json:"parentSpanId"`
	Name       string          `json:"name"`
	Kind       int             `json:"kind"`
	Start      flexible        `json:"startTimeUnixNano"`
	End        flexible        `json:"endTimeUnixNano"`
	Attributes []jsonAttribute `json:"attributes"`
	Events     []struct {
		Name       string          `json:"name"`
		Attributes []jsonAttribute `json:"attributes"`
	} `json:"events"`
	Status struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
	} `json:"status"`
}

func decodeJSON(data []byte, out *collected) error {
	// The spans stay raw until each is counted against the span limit, then are decoded one by one:
	// a request never becomes a whole tree of decoded spans.
	var request struct {
		ResourceSpans []struct {
			Resource struct {
				Attributes []jsonAttribute `json:"attributes"`
			} `json:"resource"`
			ScopeSpans []struct {
				Spans []json.RawMessage `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}
	if err := json.Unmarshal(data, &request); err != nil {
		return err
	}
	for _, resource := range request.ResourceSpans {
		group := out.group(attributeMap(resource.Resource.Attributes))
		for _, scope := range resource.ScopeSpans {
			for index, rawItem := range scope.Spans {
				scope.Spans[index] = nil
				if err := out.next(); err != nil {
					return err
				}
				var item jsonSpan
				if err := json.Unmarshal(rawItem, &item); err != nil {
					return err
				}
				span := rawSpan{
					traceID: item.TraceID, spanID: item.SpanID, parentID: item.ParentID,
					name: boundedString(item.Name, maxFieldBytes), kind: item.Kind,
					start: otlp.Nanos(item.Start), end: otlp.Nanos(item.End),
					status: item.Status.Code, statusMessage: boundedString(item.Status.Message, maxFieldBytes),
					attributes: attributeMap(item.Attributes),
				}
				for _, event := range item.Events {
					span.exception(event.Name, attributeMap(event.Attributes))
				}
				out.add(group, span)
			}
		}
	}
	return nil
}

func attributeMap(items []jsonAttribute) map[string]string {
	result := make(map[string]string, min(len(items), maxRawAttributes))
	for _, item := range items[:min(len(items), maxRawAttributes)] {
		switch value := item.Value; {
		case value.String != nil:
			result[boundedString(item.Key, maxFieldBytes)] = boundedString(*value.String, maxFieldBytes)
		case value.Bool != nil:
			result[item.Key] = strconv.FormatBool(*value.Bool)
		case value.Int != nil:
			result[item.Key] = strings.Trim(string(*value.Int), `"`)
		case value.Double != nil:
			result[item.Key] = strings.Trim(string(*value.Double), `"`)
		}
	}
	return result
}
