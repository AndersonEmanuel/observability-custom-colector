package traces

import (
	"bufio"
	"compress/gzip"
	"compress/zlib"
	"errors"
	"io"
	"mime"
	"net/http"
	"slices"

	"andersonemanuel/log-sentinel-collector/internal/otlp"
)

// ServeHTTP implements the OTLP/HTTP trace export.
func (server *Server) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	writer.Header().Set("X-Content-Type-Options", "nosniff")
	if request.URL.Path != otlp.TracesPath {
		writer.WriteHeader(http.StatusNotFound)
		return
	}
	if request.Method != http.MethodPost {
		writer.Header().Set("Allow", http.MethodPost)
		writer.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if !server.authorized(request.Header.Get("Authorization")) {
		writer.WriteHeader(http.StatusUnauthorized)
		return
	}
	pod, known := server.sender(request.RemoteAddr)
	if !known { // a new pod is known after the next cycle, so the sender may try again
		server.refuse(&server.unknown, "unknown_sender")
		unavailable(writer)
		return
	}
	if !slices.Contains(server.namespaces, pod.Namespace) {
		server.refuse(&server.notAllowed, "namespace_not_allowed")
		writer.WriteHeader(http.StatusForbidden)
		return
	}
	if server.overMemoryLimit() {
		unavailable(writer)
		return
	}
	if !server.acquireSlot() {
		server.refuse(&server.postponed, "busy")
		unavailable(writer)
		return
	}
	media, _, _ := mime.ParseMediaType(request.Header.Get("Content-Type"))
	spans, status := server.decodeHTTP(writer, request, media)
	server.releaseSlot()
	if status != 0 {
		server.refuse(&server.malformed, "malformed")
		writer.WriteHeader(status)
		return
	}
	spans = server.count(spans)
	switch err := server.admit(request.Context(), pod, spans); {
	case err == nil:
	case errors.Is(err, errRejected):
		writer.WriteHeader(http.StatusBadRequest)
		return
	case errors.Is(err, errRetry):
		unavailable(writer)
		return
	default:
		writer.WriteHeader(http.StatusInternalServerError)
		return
	}
	writer.Header().Set("Content-Type", media)
	rejected := spans.invalid + spans.rejected
	if media == "application/json" {
		_, _ = writer.Write(jsonResponse(rejected))
		return
	}
	_, _ = writer.Write(protobufResponse(rejected))
}

func unavailable(writer http.ResponseWriter) {
	writer.Header().Set("Retry-After", retryAfter)
	writer.WriteHeader(http.StatusServiceUnavailable)
}

// decodeHTTP reads the request within the limits. A status other than 0 refuses it. The body limit
// applies to the bytes received and again to the bytes after decompression.
func (server *Server) decodeHTTP(writer http.ResponseWriter, request *http.Request, media string) (*collected, int) {
	var read func([]byte, *collected) error
	switch media {
	case "application/x-protobuf":
		read = decodeProtobuf
	case "application/json":
		read = decodeJSON
	default:
		return nil, http.StatusUnsupportedMediaType
	}
	limit := server.settings.HTTPMaxRequestBodySize
	if request.ContentLength > int64(limit) {
		return nil, http.StatusRequestEntityTooLarge
	}
	var body io.Reader = http.MaxBytesReader(writer, request.Body, int64(limit))
	encoding := request.Header.Get("Content-Encoding")
	if encoding != "" && !slices.Contains(server.settings.HTTPCompressionAlgorithms, encoding) {
		return nil, http.StatusUnsupportedMediaType
	}
	// Give decompressors a ByteReader so their read-ahead stays visible here.
	var wire *bufio.Reader
	if encoding != "" && encoding != "identity" {
		wire = bufio.NewReader(body)
		body = wire
	}
	switch encoding {
	case "", "identity":
	case "gzip":
		reader, err := gzip.NewReader(body)
		if err != nil {
			return nil, http.StatusBadRequest
		}
		body = reader
	case "zlib", "deflate": // HTTP's deflate is the zlib format
		reader, err := zlib.NewReader(body)
		if err != nil {
			return nil, http.StatusBadRequest
		}
		body = reader
	}
	data, err := io.ReadAll(io.LimitReader(body, int64(limit)+1))
	if _, large := errors.AsType[*http.MaxBytesError](err); large || len(data) > limit {
		return nil, http.StatusRequestEntityTooLarge
	}
	if err != nil {
		return nil, http.StatusBadRequest
	}
	if wire != nil {
		if _, err := wire.ReadByte(); err != io.EOF {
			if _, large := errors.AsType[*http.MaxBytesError](err); large {
				return nil, http.StatusRequestEntityTooLarge
			}
			return nil, http.StatusBadRequest
		}
	}
	result := newCollected(server.settings.MaxSpansPerRequest, server.settings.MaxResourceGroups)
	switch err := read(data, result); {
	case errors.Is(err, errTooManySpans):
		return nil, http.StatusRequestEntityTooLarge
	case err != nil:
		return nil, http.StatusBadRequest
	}
	return result, 0
}
