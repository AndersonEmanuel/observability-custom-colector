// Package delivery sends encoded batches to the central instance, by REST or Kafka, and keeps the
// ones that cannot be sent yet.
package delivery

import "context"

// Result is what happened to a batch.
type Result int

const (
	// Retry keeps the batch: the receiver is unavailable, or refuses the credential.
	Retry Result = iota
	// Delivered means the receiver has accepted the batch.
	Delivered
	// Rejected means the receiver refused this batch for good; sending it again cannot help.
	Rejected
	// Failed means the collector could not encode or send the batch.
	Failed
)

// Transport sends one batch. The reason is a fixed word or a status, safe to log; it is empty when
// the batch was delivered.
type Transport interface {
	Send(requestContext context.Context, body []byte) (result Result, reason string)
	Close()
}

// Noop accepts a batch without sending it to a central instance.
// Standalone mode uses it so the existing signal workers keep one path.
type Noop struct{}

func (Noop) Send(context.Context, []byte) (Result, string) { return Delivered, "" }
func (Noop) Close()                                        {}

// IsStandalone reports whether central delivery is intentionally absent.
func IsStandalone(transport Transport) bool {
	_, ok := transport.(Noop)
	return ok
}
