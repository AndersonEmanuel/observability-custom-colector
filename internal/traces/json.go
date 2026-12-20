package traces

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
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

// errJSONShape is a request whose structure is not OTLP JSON.
var errJSONShape = errors.New("invalid OTLP JSON")

// maxRawEvents is how many events of one span are read; the rest are skipped unread.
const maxRawEvents = 128

type jsonAttribute struct {
	Key   string `json:"key"`
	Value struct {
		String *string          `json:"stringValue"`
		Bool   *bool            `json:"boolValue"`
		Int    *json.RawMessage `json:"intValue"`
		Double *json.RawMessage `json:"doubleValue"`
	} `json:"value"`
}

// decodeJSON reads an OTLP JSON request one token at a time: every span is counted against the span
// limit before it is decoded, and the attributes and events past their limits are skipped without
// being kept, so a request never becomes a tree of decoded values.
func decodeJSON(data []byte, out *collected) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	err := eachJSONField(decoder, func(key string) error {
		if !strings.EqualFold(key, "resourceSpans") {
			return skipValue(decoder)
		}
		return eachJSONElement(decoder, func() error { return decodeResource(data, decoder, out) })
	})
	if err != nil {
		return err
	}
	if _, err := decoder.Token(); err != io.EOF {
		return errJSONShape
	}
	return nil
}

// decodeResource reads one element of resourceSpans. Its spans are decoded once the resource is
// known: when scopeSpans comes first, its place in data is kept and read after the resource.
func decodeResource(data []byte, decoder *json.Decoder, out *collected) error {
	var resourceGroup *group
	known := false
	var deferred []byte
	err := eachJSONField(decoder, func(key string) error {
		switch {
		case strings.EqualFold(key, "resource"):
			attributes := map[string]string{}
			if err := eachJSONField(decoder, func(key string) error {
				if !strings.EqualFold(key, "attributes") {
					return skipValue(decoder)
				}
				clear(attributes)
				return decodeAttributes(decoder, attributes)
			}); err != nil {
				return err
			}
			resourceGroup, known = out.group(attributes), true
			return nil
		case strings.EqualFold(key, "scopeSpans"):
			if known {
				return decodeScopes(decoder, out, resourceGroup)
			}
			start := decoder.InputOffset()
			if err := skipValue(decoder); err != nil {
				return err
			}
			deferred = data[start:decoder.InputOffset()]
			return nil
		}
		return skipValue(decoder)
	})
	if err != nil {
		return err
	}
	if !known {
		resourceGroup = out.group(nil)
	}
	if deferred == nil {
		return nil
	}
	return decodeScopes(json.NewDecoder(bytes.NewReader(bytes.TrimLeft(deferred, " \t\r\n:"))), out, resourceGroup)
}

func decodeScopes(decoder *json.Decoder, out *collected, resourceGroup *group) error {
	return eachJSONElement(decoder, func() error {
		return eachJSONField(decoder, func(key string) error {
			if !strings.EqualFold(key, "spans") {
				return skipValue(decoder)
			}
			return eachJSONElement(decoder, func() error {
				if err := out.next(); err != nil {
					return err
				}
				span, err := decodeSpan(decoder)
				if err != nil {
					return err
				}
				out.add(resourceGroup, span)
				return nil
			})
		})
	})
}

func decodeSpan(decoder *json.Decoder) (rawSpan, error) {
	span := rawSpan{attributes: map[string]string{}}
	// The exceptions are applied after the attributes, whatever the order of the fields.
	exceptions := rawSpan{attributes: map[string]string{}}
	err := eachJSONField(decoder, func(key string) error {
		switch strings.ToLower(key) {
		case "traceid":
			return decoder.Decode(&span.traceID)
		case "spanid":
			return decoder.Decode(&span.spanID)
		case "parentspanid":
			return decoder.Decode(&span.parentID)
		case "name":
			var name string
			err := decoder.Decode(&name)
			span.name = boundedString(name, maxFieldBytes)
			return err
		case "kind":
			return decoder.Decode(&span.kind)
		case "starttimeunixnano", "endtimeunixnano":
			var value flexible
			if err := decoder.Decode(&value); err != nil {
				return err
			}
			if strings.EqualFold(key, "startTimeUnixNano") {
				span.start = otlp.Nanos(value)
			} else {
				span.end = otlp.Nanos(value)
			}
			return nil
		case "attributes":
			clear(span.attributes)
			return decodeAttributes(decoder, span.attributes)
		case "events":
			return decodeEvents(decoder, &exceptions)
		case "status":
			var status struct {
				Code    int    `json:"code"`
				Message string `json:"message"`
			}
			err := decoder.Decode(&status)
			span.status, span.statusMessage = status.Code, boundedString(status.Message, maxFieldBytes)
			return err
		}
		return skipValue(decoder)
	})
	for key, value := range exceptions.attributes {
		span.attributes[key] = value
	}
	return span, err
}

// decodeEvents keeps the type and the message of the exceptions among the first maxRawEvents events.
func decodeEvents(decoder *json.Decoder, exceptions *rawSpan) error {
	count := 0
	return eachJSONElement(decoder, func() error {
		if count == maxRawEvents {
			return skipValue(decoder)
		}
		count++
		name := ""
		attributes := map[string]string{}
		if err := eachJSONField(decoder, func(key string) error {
			switch {
			case strings.EqualFold(key, "name"):
				return decoder.Decode(&name)
			case strings.EqualFold(key, "attributes"):
				clear(attributes)
				return decodeAttributes(decoder, attributes)
			}
			return skipValue(decoder)
		}); err != nil {
			return err
		}
		exceptions.exception(name, attributes)
		return nil
	})
}

// decodeAttributes reads the first maxRawAttributes attributes into result and skips the rest.
func decodeAttributes(decoder *json.Decoder, result map[string]string) error {
	count := 0
	return eachJSONElement(decoder, func() error {
		if count == maxRawAttributes {
			return skipValue(decoder)
		}
		count++
		var item jsonAttribute
		if err := decoder.Decode(&item); err != nil {
			return err
		}
		key := boundedString(item.Key, maxFieldBytes)
		switch value := item.Value; {
		case value.String != nil:
			result[key] = boundedString(*value.String, maxFieldBytes)
		case value.Bool != nil:
			result[key] = strconv.FormatBool(*value.Bool)
		case value.Int != nil:
			if number, ok := numericAttribute(*value.Int, true); ok {
				result[key] = number
			}
		case value.Double != nil:
			if number, ok := numericAttribute(*value.Double, false); ok {
				result[key] = number
			}
		}
		return nil
	})
}

// numericAttribute bounds the spelling before conversion. OTLP may quote
// numbers, including the three special protobuf floating-point values.
func numericAttribute(raw []byte, integer bool) (string, bool) {
	quoted := len(raw) >= 2 && raw[0] == '"'
	if quoted {
		raw = raw[1 : len(raw)-1]
	}
	if len(raw) == 0 || len(raw) > 64 {
		return "", false
	}
	if quoted {
		if !integer {
			switch string(raw) {
			case "NaN", "Infinity", "-Infinity":
				return string(raw), true
			}
		}
		// Unquoted values have already passed the JSON decoder.
		if !json.Valid(raw) {
			return "", false
		}
	}
	value := string(raw)
	if integer {
		_, err := strconv.ParseInt(value, 10, 64)
		return value, err == nil
	}
	_, err := strconv.ParseFloat(value, 64)
	return value, err == nil
}

// open reads the first token of a value: false for null, an error for anything but delimiter.
func open(decoder *json.Decoder, delimiter json.Delim) (bool, error) {
	token, err := decoder.Token()
	switch {
	case err != nil:
		return false, err
	case token == nil:
		return false, nil
	case token != delimiter:
		return false, errJSONShape
	}
	return true, nil
}

// eachJSONElement calls visit for every element of an array, which visit reads whole. null is empty.
func eachJSONElement(decoder *json.Decoder, visit func() error) error {
	present, err := open(decoder, '[')
	if err != nil || !present {
		return err
	}
	for decoder.More() {
		if err := visit(); err != nil {
			return err
		}
	}
	return closing(decoder, ']')
}

// eachJSONField calls visit with the key of every field of an object; visit reads its value whole.
func eachJSONField(decoder *json.Decoder, visit func(key string) error) error {
	present, err := open(decoder, '{')
	if err != nil || !present {
		return err
	}
	for decoder.More() {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		key, ok := token.(string)
		if !ok {
			return errJSONShape
		}
		if err := visit(key); err != nil {
			return err
		}
	}
	return closing(decoder, '}')
}

func closing(decoder *json.Decoder, delimiter json.Delim) error {
	token, err := decoder.Token()
	if err != nil {
		return err
	}
	if token != delimiter {
		return errJSONShape
	}
	return nil
}

// skipValue reads one value without keeping it. The depth is a counter, not a recursion.
func skipValue(decoder *json.Decoder) error {
	depth := 0
	for {
		token, err := decoder.Token()
		if err != nil {
			return err
		}
		switch token {
		case json.Delim('['), json.Delim('{'):
			depth++
		case json.Delim(']'), json.Delim('}'):
			depth--
		}
		if depth == 0 {
			return nil
		}
	}
}
