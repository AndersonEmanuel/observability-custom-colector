package export

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestSecurityHeadersFileLineLimitIgnoresTrailingNewline(t *testing.T) {
	for _, count := range []int{maxHeaderLines + 1, maxHeaderLines + 4} {
		var builder strings.Builder
		for i := range count {
			fmt.Fprintf(&builder, "X-Extra-%d: value\n", i)
		}
		path := filepath.Join(t.TempDir(), "headers")
		if err := os.WriteFile(path, []byte(builder.String()), 0o600); err != nil {
			t.Fatal(err)
		}
		if _, err := readHeaders(path, 0, 0); err == nil || !strings.Contains(err.Error(), "too many lines") {
			t.Fatalf("%d header lines: err=%v", count, err)
		}
	}
}
