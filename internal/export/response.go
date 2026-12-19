package export

import (
	"encoding/binary"
	"io"
)

// maxResponseBytes bounds the read of a successful OTLP response.
const maxResponseBytes = 16 << 10

// partialSuccess returns the records that an OTLP Export*ServiceResponse refused. The three
// responses share the layout: field 1 is partial_success, whose field 1 is the refused count and
// field 2 a message that is never kept. A body that is empty, too large or not this message counts
// as a full success, as the OTLP exporter does; the count is capped at the records sent.
func partialSuccess(reader io.Reader, count int) int {
	body, err := io.ReadAll(io.LimitReader(reader, maxResponseBytes+1))
	if err != nil || len(body) == 0 || len(body) > maxResponseBytes {
		return 0
	}
	refused := uint64(0)
	wellFormed := walk(body, func(number int, wire byte, value []byte, _ uint64) bool {
		if number != 1 || wire != 2 {
			return true
		}
		return walk(value, func(innerNumber int, innerWire byte, _ []byte, varintValue uint64) bool {
			if innerNumber == 1 && innerWire == 0 {
				refused = varintValue
			}
			return true
		})
	})
	if !wellFormed {
		return 0
	}
	if refused > uint64(count) {
		return count
	}
	return int(refused) // #nosec G115 -- at most count
}

// walk visits the fields of one protobuf message. It returns false on malformed input.
func walk(data []byte, visit func(number int, wire byte, value []byte, varintValue uint64) bool) bool {
	for len(data) > 0 {
		tag, width := binary.Uvarint(data)
		if width <= 0 || tag>>3 == 0 || tag>>3 > 1<<29 {
			return false
		}
		data = data[width:]
		number, wire := int(tag>>3), byte(tag&7) // #nosec G115 -- bounded above
		var value []byte
		var varintValue uint64
		switch wire {
		case 0:
			varintValue, width = binary.Uvarint(data)
			if width <= 0 {
				return false
			}
			data = data[width:]
		case 1:
			if len(data) < 8 {
				return false
			}
			data = data[8:]
		case 2:
			length, lengthWidth := binary.Uvarint(data)
			if lengthWidth <= 0 || length > uint64(len(data)-lengthWidth) {
				return false
			}
			value = data[lengthWidth : lengthWidth+int(length)] // #nosec G115 -- bounded by len(data)
			data = data[lengthWidth+int(length):]               // #nosec G115 -- bounded by len(data)
		case 5:
			if len(data) < 4 {
				return false
			}
			data = data[4:]
		default:
			return false
		}
		if !visit(number, wire, value, varintValue) {
			return false
		}
	}
	return true
}
