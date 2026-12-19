package traces

import (
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"strconv"

	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

// The few messages of an ExportTraceServiceRequest are read straight from the wire format: only
// the fields in use are copied, so a request never takes much more memory than its own size.

var errProtobuf = errors.New("not an OTLP trace request")

const (
	wireVarint  = 0
	wireFixed64 = 1
	wireBytes   = 2
	wireFixed32 = 5

	maxFieldNumber = 1<<29 - 1
)

// field is one protobuf field: number holds a varint or fixed value, bytes a nested one.
type field struct {
	fieldNumber uint64
	wire        uint64
	number      uint64
	bytes       []byte
}

// eachField calls visit for every field of one message.
func eachField(data []byte, visit func(field) error) error {
	for len(data) > 0 {
		tag, size := binary.Uvarint(data)
		if size <= 0 || tag>>3 == 0 || tag>>3 > maxFieldNumber {
			return errProtobuf
		}
		data = data[size:]
		item := field{fieldNumber: tag >> 3, wire: tag & 7}
		switch item.wire {
		case wireVarint:
			item.number, size = binary.Uvarint(data)
			if size <= 0 {
				return errProtobuf
			}
			data = data[size:]
		case wireFixed64:
			if len(data) < 8 {
				return errProtobuf
			}
			item.number, data = binary.LittleEndian.Uint64(data), data[8:]
		case wireFixed32:
			if len(data) < 4 {
				return errProtobuf
			}
			item.number, data = uint64(binary.LittleEndian.Uint32(data)), data[4:]
		case wireBytes:
			length, size := binary.Uvarint(data)
			if size <= 0 || length > uint64(len(data)-size) { // #nosec G115 -- size <= len(data)
				return errProtobuf
			}
			end := size + int(length) // #nosec G115 -- bounded by len(data) above
			item.bytes, data = data[size:end], data[end:]
		default: // groups are not used by OTLP
			return errProtobuf
		}
		if err := visit(item); err != nil {
			return err
		}
	}
	return nil
}

// submessage calls visit for the fields of the message held in item.
func submessage(item field, visit func(field) error) error {
	if item.wire != wireBytes {
		return errProtobuf
	}
	return eachField(item.bytes, visit)
}

func decodeProtobuf(data []byte, out *collected) error {
	return eachField(data, func(item field) error {
		if item.fieldNumber != 1 {
			return nil
		}
		// The resource can come after its spans, so it is read in a pass of its own.
		resource := map[string]string{}
		err := submessage(item, func(part field) error {
			if part.fieldNumber != 1 {
				return nil
			}
			return submessage(part, func(attribute field) error {
				if attribute.fieldNumber != 1 {
					return nil
				}
				return addAttribute(attribute, resource)
			})
		})
		if err != nil {
			return err
		}
		group := out.group(resource)
		return submessage(item, func(part field) error {
			if part.fieldNumber != 2 {
				return nil
			}
			return submessage(part, func(scope field) error {
				if scope.fieldNumber != 2 {
					return nil
				}
				if err := out.next(); err != nil {
					return err
				}
				raw, err := protobufSpan(scope)
				if err != nil {
					return err
				}
				out.add(group, raw)
				return nil
			})
		})
	})
}

func protobufSpan(item field) (rawSpan, error) {
	span := rawSpan{attributes: map[string]string{}}
	err := submessage(item, func(part field) error {
		switch part.fieldNumber {
		case 1:
			span.traceID = hex.EncodeToString(part.bytes[:min(len(part.bytes), 17)])
		case 2:
			span.spanID = hex.EncodeToString(part.bytes[:min(len(part.bytes), 9)])
		case 4:
			span.parentID = hex.EncodeToString(part.bytes[:min(len(part.bytes), 9)])
		case 5:
			span.name = boundedText(part.bytes, maxFieldBytes)
		case 6:
			span.kind = int(part.number & 0xff) // #nosec G115 -- masked
		case 7:
			span.start = otlp.Nanos(part.number)
		case 8:
			span.end = otlp.Nanos(part.number)
		case 9:
			return addAttribute(part, span.attributes)
		case 11:
			return protobufEvent(part, &span)
		case 15:
			return submessage(part, func(status field) error {
				switch status.fieldNumber {
				case 2:
					span.statusMessage = boundedText(status.bytes, maxFieldBytes)
				case 3:
					span.status = int(status.number & 0xff) // #nosec G115 -- masked
				}
				return nil
			})
		}
		return nil
	})
	return span, err
}

// protobufEvent keeps the type and message of a recorded exception; other events are dropped.
func protobufEvent(item field, span *rawSpan) error {
	attributes := map[string]string{}
	name := ""
	err := submessage(item, func(part field) error {
		switch part.fieldNumber {
		case 2:
			name = boundedText(part.bytes, maxFieldBytes)
		case 3:
			return addAttribute(part, attributes)
		}
		return nil
	})
	span.exception(name, attributes)
	return err
}

// addAttribute reads a KeyValue. Arrays, maps and binary values are not kept.
func addAttribute(item field, attributes map[string]string) error {
	key, value, known := "", "", false
	err := submessage(item, func(part field) error {
		switch part.fieldNumber {
		case 1:
			key = boundedText(part.bytes, maxFieldBytes)
		case 2:
			return submessage(part, func(content field) error {
				switch content.fieldNumber {
				case 1:
					value, known = boundedText(content.bytes, maxFieldBytes), true
				case 2:
					value, known = strconv.FormatBool(content.number != 0), true
				case 3:
					value, known = strconv.FormatInt(int64(content.number), 10), true // #nosec G115 -- two's complement
				case 4:
					value, known = strconv.FormatFloat(math.Float64frombits(content.number), 'g', -1, 64), true
				}
				return nil
			})
		}
		return nil
	})
	if err == nil && known && len(attributes) < maxRawAttributes {
		attributes[key] = value
	}
	return err
}
