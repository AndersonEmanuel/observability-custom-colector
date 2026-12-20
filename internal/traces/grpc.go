package traces

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"mime"
	"net/http"
	"os"
	"slices"
	"strconv"
	"time"
)

const grpcExportPath = "/opentelemetry.proto.collector.trace.v1.TraceService/Export"

// gRPC status codes, as written in the grpc-status trailer.
const (
	grpcOK                = "0"
	grpcInvalidArgument   = "3"
	grpcPermissionDenied  = "7"
	grpcResourceExhausted = "8"
	grpcUnimplemented     = "12"
	grpcInternal          = "13"
	grpcUnavailable       = "14"
	grpcUnauthenticated   = "16"
)

var grpcMessages = map[string]string{
	grpcOK: "ok", grpcInvalidArgument: "invalid argument", grpcPermissionDenied: "permission denied",
	grpcResourceExhausted: "resource exhausted", grpcUnimplemented: "unimplemented", grpcInternal: "internal",
	grpcUnavailable: "unavailable", grpcUnauthenticated: "unauthenticated",
}

// ServeGRPC serves only the unary OTLP/gRPC Export method on the gRPC listener. Messages may be
// compressed with gzip (grpc-encoding); grpc-timeout bounds the request.
func (server *Server) ServeGRPC(writer http.ResponseWriter, request *http.Request) {
	if request.URL.Path != grpcExportPath {
		writer.WriteHeader(http.StatusNotFound)
		return
	}
	header := writer.Header()
	header.Set("Content-Type", "application/grpc")
	header.Set("grpc-accept-encoding", "gzip")
	header.Set("Trailer", "grpc-status, grpc-message")
	code, response := server.exportGRPC(writer, request)
	writer.WriteHeader(http.StatusOK)
	if code == grpcOK {
		frame := binary.BigEndian.AppendUint32([]byte{0}, uint32(len(response))) // #nosec G115 -- a short response
		_, _ = writer.Write(append(frame, response...))
	}
	header.Set("grpc-status", code)
	header.Set("grpc-message", grpcMessages[code])
}

// exportGRPC handles one Export call and returns its status and, on success, its response message.
func (server *Server) exportGRPC(writer http.ResponseWriter, request *http.Request) (string, []byte) {
	requestContext := request.Context()
	if timeout, ok := grpcTimeout(request.Header.Get("grpc-timeout")); ok {
		var cancel context.CancelFunc
		requestContext, cancel = context.WithTimeout(requestContext, timeout)
		defer cancel()
	}
	if deadline, ok := requestContext.Deadline(); ok && time.Until(deadline) < server.settings.HTTPReadTimeout {
		_ = http.NewResponseController(writer).SetReadDeadline(deadline)
	}
	if request.Method != http.MethodPost {
		return grpcUnimplemented, nil
	}
	if !server.authorized(request.Header.Get("Authorization")) {
		return grpcUnauthenticated, nil
	}
	media, _, _ := mime.ParseMediaType(request.Header.Get("Content-Type"))
	if media != "application/grpc" && media != "application/grpc+proto" {
		server.refuse(&server.malformed, "malformed")
		return grpcInvalidArgument, nil
	}
	encoding := request.Header.Get("grpc-encoding")
	if !slices.Contains([]string{"", "identity", "gzip"}, encoding) {
		server.refuse(&server.malformed, "malformed")
		return grpcUnimplemented, nil
	}
	pod, known := server.sender(request.RemoteAddr)
	if !known {
		server.refuse(&server.unknown, "unknown_sender")
		return grpcUnavailable, nil
	}
	if !slices.Contains(server.namespaces, pod.Namespace) {
		server.refuse(&server.notAllowed, "namespace_not_allowed")
		return grpcPermissionDenied, nil
	}
	if server.overMemoryLimit() {
		return grpcUnavailable, nil
	}
	if !server.acquireSlot() {
		server.refuse(&server.postponed, "busy")
		return grpcUnavailable, nil
	}
	spans, code := server.decodeGRPC(requestContext, request.Body, encoding)
	server.releaseSlot()
	if requestContext.Err() != nil || code == grpcUnavailable {
		server.refuse(&server.postponed, "not_admitted")
		return grpcUnavailable, nil
	}
	if code != grpcOK {
		server.refuse(&server.malformed, "malformed")
		return code, nil
	}
	spans = server.count(spans)
	switch err := server.admit(requestContext, pod, spans); {
	case err == nil:
		return grpcOK, protobufResponse(spans.invalid + spans.rejected)
	case errors.Is(err, errRejected):
		return grpcInvalidArgument, nil
	case errors.Is(err, errRetry):
		return grpcUnavailable, nil
	default:
		return grpcInternal, nil
	}
}

// decodeGRPC reads one length-prefixed message within COLLECTOR_TRACES_GRPC_MAX_RECV_MSG_SIZE, which
// bounds both the message received and the message after decompression.
func (server *Server) decodeGRPC(requestContext context.Context, body io.Reader, encoding string) (*collected, string) {
	if requestContext.Err() != nil {
		return nil, grpcUnavailable
	}
	limit := server.settings.GRPCMaxReceiveMessageSize
	data, err := io.ReadAll(io.LimitReader(body, int64(limit)+6))
	if requestContext.Err() != nil || errors.Is(err, os.ErrDeadlineExceeded) {
		return nil, grpcUnavailable
	}
	if err != nil {
		return nil, grpcInvalidArgument
	}
	compressed, message, code := decodeGRPCFrame(data, limit)
	if code != grpcOK {
		return nil, code
	}
	if compressed {
		if encoding != "gzip" {
			return nil, grpcInternal // the gRPC protocol's answer to a compressed message without encoding
		}
		if message, code = gunzipBounded(message, limit); code != grpcOK {
			return nil, code
		}
	}
	if requestContext.Err() != nil {
		return nil, grpcUnavailable
	}
	result := newCollected(server.settings.MaxSpansPerRequest, server.settings.MaxResourceGroups)
	switch err := decodeProtobuf(message, result); {
	case errors.Is(err, errTooManySpans):
		return nil, grpcResourceExhausted
	case err != nil:
		return nil, grpcInvalidArgument
	}
	return result, grpcOK
}

// decodeGRPCFrame validates one unary gRPC frame of at most limit bytes.
func decodeGRPCFrame(data []byte, limit int) (compressed bool, message []byte, code string) {
	if len(data) < 5 || data[0] > 1 {
		return false, nil, grpcInvalidArgument
	}
	length := binary.BigEndian.Uint32(data[1:5])
	if uint64(length) > uint64(limit) { // #nosec G115 -- a positive setting
		return false, nil, grpcResourceExhausted
	}
	if uint64(len(data)) != uint64(length)+5 {
		return false, nil, grpcInvalidArgument
	}
	return data[0] == 1, data[5:], grpcOK
}

func gunzipBounded(message []byte, limit int) ([]byte, string) {
	reader, err := gzip.NewReader(bytes.NewReader(message))
	if err != nil {
		return nil, grpcInvalidArgument
	}
	plain, err := io.ReadAll(io.LimitReader(reader, int64(limit)+1))
	switch {
	case len(plain) > limit:
		return nil, grpcResourceExhausted
	case err != nil:
		return nil, grpcInvalidArgument
	}
	return plain, grpcOK
}

// grpcTimeout reads the grpc-timeout header: at most eight digits and a unit.
func grpcTimeout(value string) (time.Duration, bool) {
	if len(value) < 2 || len(value) > 9 {
		return 0, false
	}
	units := map[byte]time.Duration{
		'H': time.Hour, 'M': time.Minute, 'S': time.Second, 'm': time.Millisecond, 'u': time.Microsecond, 'n': time.Nanosecond,
	}
	unit, known := units[value[len(value)-1]]
	number, err := strconv.ParseUint(value[:len(value)-1], 10, 32)
	if !known || err != nil || number == 0 {
		return 0, false
	}
	return time.Duration(number) * unit, true // #nosec G115 -- eight digits of hours fit
}
