package logship

import (
	"strings"
	"testing"

	"andersonemanuel/log-sentinel-collector/internal/config"
	"andersonemanuel/log-sentinel-collector/internal/logprocess"
)

// A masking processor masks every record once, last; any other processor gets masked records.
func TestSecurityEveryRecordIsMaskedOnceWhateverTheProcessor(t *testing.T) {
	secrets := []string{"password=hunter2", "Authorization: Bearer abc.def", "mail admin@example.com",
		"key AKIAABCDEFGHIJKLMNOP", "\x1b[31mtoken=s3cret\x1b[0m"}
	for name, processor := range map[string]Processor{
		"logprocess": logprocess.New(config.LogsProcessing{}), "custom": dropping{"none"}, "none": nil,
	} {
		t.Run(name, func(t *testing.T) {
			source := newKubelet()
			for index, secret := range secrets {
				source.write("app", line(0, secret+" "+strings.Repeat("x", index)))
			}
			transport := &recordingTransport{}
			shipper := newTestShipper(t, offLines(), source, transport, testPod("pay", 0, "app"))
			shipper.SetProcessor(processor)
			stop := runShipper(t, shipper)
			eventually(t, "records", func() bool { return len(transport.sent()) == len(secrets) })
			stop()
			for _, body := range transport.bodies() {
				for _, secret := range []string{"hunter2", "abc.def", "admin@example.com", "AKIAABCDEFGHIJKLMNOP", "s3cret", "\x1b"} {
					if strings.Contains(body, secret) {
						t.Errorf("%q leaves with %q", body, secret)
					}
				}
			}
		})
	}
	var _ MaskingProcessor = (*logprocess.Processor)(nil)
}
