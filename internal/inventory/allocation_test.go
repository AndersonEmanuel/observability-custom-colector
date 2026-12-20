//go:build !race

package inventory

import (
	"net/netip"
	"testing"
)

func TestAddressLookupOnlyClonesNestedSlices(t *testing.T) {
	address := netip.MustParseAddr("10.0.0.1")
	inventory := &Inventory{}
	inventory.Set([]Pod{{Addresses: []netip.Addr{address}, Containers: []Container{{Name: "app"}}}})
	allocations := testing.AllocsPerRun(100, func() {
		pod, ok := inventory.ByAddress(address)
		if !ok || pod.Addresses[0] != address || pod.Containers[0].Name != "app" {
			t.Fatal("lookup changed the published pod")
		}
		pod.Addresses[0] = netip.Addr{}
		pod.Containers[0].Name = "changed"
	})
	if allocations > 2 {
		t.Errorf("got %v allocations, want at most two", allocations)
	}
}
