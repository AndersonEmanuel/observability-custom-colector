package inventory

import (
	"net/netip"
	"sync"
	"testing"
	"time"
)

func TestStaleNamespacesIdentifyNoAddress(t *testing.T) {
	address := netip.MustParseAddr("10.0.0.1")
	inventory := &Inventory{}
	now := time.Now()
	inventory.now = func() time.Time { return now }
	inventory.SetFresh([]Pod{{Namespace: "shop", Name: "a", Addresses: []netip.Addr{address}}},
		map[string]time.Time{"shop": now.Add(time.Minute)})
	if pod, ok := inventory.ByAddress(address); !ok || pod.Name != "a" {
		t.Fatalf("fresh pod not found: %v", ok)
	}
	now = now.Add(2 * time.Minute)
	if _, ok := inventory.ByAddress(address); ok || inventory.StaleLookups() != 1 {
		t.Errorf("a stale address identified a pod: %v, %d", ok, inventory.StaleLookups())
	}
	inventory.SetFresh(inventory.Pods(), map[string]time.Time{})
	if _, ok := inventory.ByAddress(address); ok {
		t.Error("a namespace without freshness identified a pod")
	}
	inventory.Set(inventory.Pods())
	if _, ok := inventory.ByAddress(address); !ok {
		t.Error("Set keeps every namespace authoritative")
	}
}

func TestChangesWakeEveryWaiterAndCoalesce(t *testing.T) {
	inventory := &Inventory{}
	first, second := inventory.Changed(), inventory.Changed()
	if first != second {
		t.Fatal("waiters of one change have different channels")
	}
	var waiters sync.WaitGroup
	for range 3 {
		waiters.Go(func() { <-first })
	}
	inventory.Set(nil)
	inventory.Set(nil) // nobody waits for this one: it is seen with the next Changed
	waiters.Wait()
	if inventory.Generation() != 2 {
		t.Errorf("generation %d", inventory.Generation())
	}
	select {
	case <-inventory.Changed():
		t.Error("a new channel was already closed")
	default:
	}
}
