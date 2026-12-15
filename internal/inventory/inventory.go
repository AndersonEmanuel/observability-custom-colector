// Package inventory shares the pods of the last cycle with the log reader and the trace receiver.
package inventory

import (
	"net/netip"
	"slices"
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

// Set replaces the pods with a copy. An address claimed by two pods identifies neither.
func (i *Inventory) Set(pods []Pod) {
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
	i.mu.Lock()
	defer i.mu.Unlock()
	i.pods, i.byAddress = owned, byAddress
}

// Pods returns a copy of the last pods, including their nested slices.
func (i *Inventory) Pods() []Pod {
	i.mu.RLock()
	defer i.mu.RUnlock()
	return clonePods(i.pods)
}

// ByAddress finds the pod that uses an address.
func (i *Inventory) ByAddress(address netip.Addr) (Pod, bool) {
	i.mu.RLock()
	defer i.mu.RUnlock()
	index, known := i.byAddress[address.Unmap()]
	if !known || index < 0 {
		return Pod{}, false
	}
	return clonePods(i.pods[index : index+1])[0], true
}

func clonePods(pods []Pod) []Pod {
	result := slices.Clone(pods)
	for index := range result {
		result[index].Addresses = slices.Clone(result[index].Addresses)
		result[index].Containers = slices.Clone(result[index].Containers)
	}
	return result
}
