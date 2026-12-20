package telemetry

import "testing"

func TestLiteralSetFindsLiteralsInOnePass(t *testing.T) {
	exact := NewLiteralSet(false, "ghp_", "AKIA", "SG.")
	folded := NewLiteralSet(true, "token", "api_key")
	for _, test := range []struct {
		set  *LiteralSet
		text string
		want bool
	}{
		{exact, "key AKIAXYZ", true}, {exact, "key akiaXYZ", false}, {exact, "x ghp_", true}, {exact, "gh_p", false},
		{exact, "SG", false}, {exact, "", false}, {folded, "Auth TOKEN=x", true}, {folded, "API_KEY: x", true},
		{folded, "tokn", false}, {folded, "tok", false}, {folded, "ünicode", true}, {folded, "plain text", false},
	} {
		if got := ContainsAny(test.set, test.text); got != test.want {
			t.Errorf("%q: %v, want %v", test.text, got, test.want)
		}
		if got := ContainsAny(test.set, []byte(test.text)); got != test.want {
			t.Errorf("bytes %q: %v, want %v", test.text, got, test.want)
		}
	}
}
