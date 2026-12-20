package netguard

import "testing"

func TestDialerAddressPolicy(t *testing.T) {
	dialer := Dialer(false)
	if dialer.Timeout <= 0 {
		t.Error("dial has no independent timeout")
	}
	for _, address := range []string{"127.0.0.1:443", "10.0.0.1:443", "100.64.0.1:443"} {
		if err := dialer.Control("tcp", address, nil); err != nil {
			t.Errorf("accepted private address %s: %v", address, err)
		}
	}
	for _, address := range []string{"0.0.0.0:443", "169.254.1.1:443", "198.51.100.1:443", "bad"} {
		if err := dialer.Control("tcp", address, nil); err == nil {
			t.Errorf("accepted forbidden address %s", address)
		}
	}
	if err := Dialer(true).Control("tcp", "198.51.100.1:443", nil); err != nil {
		t.Fatal(err)
	}
	if err := Dialer(true).Control("tcp", "169.254.1.1:443", nil); err == nil {
		t.Error("accepted link-local address")
	}
}
