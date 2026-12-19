package traces

import (
	"encoding/binary"
	"strconv"
)

// partialMessage is the fixed explanation of an OTLP partial success.
const partialMessage = "invalid spans or spans past the resource limit were dropped"

// jsonResponse is the ExportTraceServiceResponse in OTLP JSON. Rejected spans are reported as a
// partial success; spans left out by sampling are not rejected.
func jsonResponse(rejected int) []byte {
	if rejected == 0 {
		return []byte("{}")
	}
	return []byte(`{"partialSuccess":{"rejectedSpans":"` + strconv.Itoa(rejected) +
		`","errorMessage":"` + partialMessage + `"}}`)
}

// protobufResponse is the ExportTraceServiceResponse in protobuf; it is empty without rejections.
func protobufResponse(rejected int) []byte {
	if rejected == 0 {
		return nil
	}
	partial := binary.AppendUvarint([]byte{1<<3 | wireVarint}, uint64(rejected)) // #nosec G115 -- a count
	partial = append(partial, 2<<3|wireBytes)
	partial = binary.AppendUvarint(partial, uint64(len(partialMessage)))
	partial = append(partial, partialMessage...)
	response := []byte{1<<3 | wireBytes}
	response = binary.AppendUvarint(response, uint64(len(partial)))
	return append(response, partial...)
}
