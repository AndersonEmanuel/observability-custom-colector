package logship

import (
	"testing"
	"time"

	"andersonemanuel/log-sentinel-collector/internal/inventory"
)

// A pod that discovery publishes is followed at once, not at the next refresh.
func TestANewPodIsFollowedAsSoonAsItIsPublished(t *testing.T) {
	source := newKubelet()
	source.write("app", line(0, "first"))
	transport := &recordingTransport{}
	shipper := newTestShipper(t, offLines(), source, transport)
	shipper.timing.refresh = time.Hour
	stop := runShipper(t, shipper)
	defer stop()
	time.Sleep(20 * time.Millisecond)
	shipper.pods.Set([]inventory.Pod{testPod("pay", 0, "app")})
	eventually(t, "the record of the new pod", func() bool { return len(transport.sent()) == 1 })
}
