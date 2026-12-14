// Package inventory shares the pods of the last cycle with the log reader and the trace receiver.
package inventory

import (
	"net/netip"
	"sync"
)

// Container is one container of a pod that has started at least once.
type Container struct {
	Name     string
	Restarts int64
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

// Inventory holds the pods of one cycle. It is safe for concurrent use.
type Inventory struct {
	mu        sync.RWMutex
	pods      []Pod
	byAddress map[netip.Addr]int
}

// Set replaces the pods. An address claimed by two pods identifies neither.
func (i *Inventory) Set(pods []Pod) {
	byAddress := make(map[netip.Addr]int, len(pods))
	for index, pod := range pods {
		for _, address := range pod.Addresses {
			if _, taken := byAddress[address]; taken {
				byAddress[address] = -1
				continue
			}
			byAddress[address] = index
		}
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	i.pods, i.byAddress = pods, byAddress
}

// Pods returns the last pods. The slice is never modified.
func (i *Inventory) Pods() []Pod {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return i.pods
}

// ByAddress finds the pod that uses an address.
func (i *Inventory) ByAddress(address netip.Addr) (Pod, bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	index, known := i.byAddress[address.Unmap()]
	if !known || index < 0 {
		return Pod{}, false
	}
	return i.pods[index], true
}
