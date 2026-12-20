// Package inventory shares the pods that discovery knows with the log reader and the trace
// receiver.
package inventory

import (
	"net/netip"
	"slices"
	"sync"
	"sync/atomic"
	"time"
)

// Container is one container of a pod that has started at least once. Restarts is the restart
// generation: a new value means a new run of the container, whose log is another stream.
type Container struct {
	Name       string
	Restarts   int64
	Terminated bool
}

// Pod is what logs and traces need to know about a pod. Every name is a valid Kubernetes name.
type Pod struct {
	Namespace    string
	Name         string
	UID          string
	Workload     string
	WorkloadKind string
	Addresses    []netip.Addr
	Containers   []Container
}

// Inventory holds the pods of the last publication. It is safe for concurrent use.
type Inventory struct {
	mu         sync.RWMutex
	pods       []Pod
	byAddress  map[netip.Addr]int
	freshUntil map[string]time.Time // nil: every namespace is fresh
	changed    chan struct{}
	generation uint64
	stale      atomic.Uint64
	now        func() time.Time
}

// Set replaces the pods with a copy. An address claimed by two pods identifies neither. The pods
// stay authoritative until the next Set.
func (inventory *Inventory) Set(pods []Pod) { inventory.SetFresh(pods, nil) }

// SetFresh is Set with, for each namespace, the moment its pods stop being authoritative. After
// it, ByAddress identifies no pod of that namespace: the address may already belong to another
// pod. A nil freshUntil keeps every namespace authoritative.
func (inventory *Inventory) SetFresh(pods []Pod, freshUntil map[string]time.Time) {
	owned := clonePods(pods)
	byAddress := make(map[netip.Addr]int, len(owned))
	for index, pod := range owned {
		for _, address := range pod.Addresses {
			if _, taken := byAddress[address]; taken {
				byAddress[address] = -1
				continue
			}
			byAddress[address] = index
		}
	}
	var fresh map[string]time.Time
	if freshUntil != nil {
		fresh = make(map[string]time.Time, len(freshUntil))
		for namespace, until := range freshUntil {
			fresh[namespace] = until
		}
	}
	inventory.mu.Lock()
	defer inventory.mu.Unlock()
	inventory.pods, inventory.byAddress, inventory.freshUntil = owned, byAddress, fresh
	inventory.generation++
	if inventory.changed != nil {
		close(inventory.changed) // wakes every waiter at once; later changes coalesce
		inventory.changed = nil
	}
}

// Changed returns a channel that is closed at the next Set. Take a new one after each change:
// changes made while nobody waits are seen as one.
func (inventory *Inventory) Changed() <-chan struct{} {
	inventory.mu.Lock()
	defer inventory.mu.Unlock()
	if inventory.changed == nil {
		inventory.changed = make(chan struct{})
	}
	return inventory.changed
}

// Generation counts the Set calls, so a reader can tell whether it has seen the last one.
func (inventory *Inventory) Generation() uint64 {
	inventory.mu.RLock()
	defer inventory.mu.RUnlock()
	return inventory.generation
}

// StaleLookups counts the addresses ByAddress refused because their namespace was stale.
func (inventory *Inventory) StaleLookups() uint64 { return inventory.stale.Load() }

// Pods returns a copy of the last pods, including their nested slices.
func (inventory *Inventory) Pods() []Pod {
	inventory.mu.RLock()
	defer inventory.mu.RUnlock()
	return clonePods(inventory.pods)
}

// ByAddress finds the pod that uses an address, while its namespace is authoritative.
func (inventory *Inventory) ByAddress(address netip.Addr) (Pod, bool) {
	inventory.mu.RLock()
	index, known := inventory.byAddress[address.Unmap()]
	if !known || index < 0 {
		inventory.mu.RUnlock()
		return Pod{}, false
	}
	pod := inventory.pods[index]
	if inventory.freshUntil != nil {
		now := time.Now
		if inventory.now != nil {
			now = inventory.now
		}
		if until, fresh := inventory.freshUntil[pod.Namespace]; !fresh || !now().Before(until) {
			inventory.mu.RUnlock()
			inventory.stale.Add(1)
			return Pod{}, false
		}
	}
	inventory.mu.RUnlock()
	// Published slices are immutable, so the defensive copies can happen after unlocking.
	pod.Addresses = slices.Clone(pod.Addresses)
	pod.Containers = slices.Clone(pod.Containers)
	return pod, true
}

func clonePods(pods []Pod) []Pod {
	result := slices.Clone(pods)
	for index := range result {
		result[index].Addresses = slices.Clone(result[index].Addresses)
		result[index].Containers = slices.Clone(result[index].Containers)
	}
	return result
}
