package controller

import (
	"fmt"
	"net"
	"sync"
	"time"

	cloudprovider "github.com/openshift/cloud-network-config-controller/pkg/cloudprovider"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/klog/v2"
)

const (
	// defaultBatchWindow is the quiet period after the most recent arrival
	// for the same node and operation type. The batch is flushed once no new
	// operation has arrived for this long. A steady-state single operation
	// pays at most this much extra latency.
	defaultBatchWindow = 1 * time.Second

	// defaultMaxBatchWait caps how long the first operation of a batch waits
	// when arrivals never stop long enough to satisfy the quiet period, as in
	// an eviction storm where CPICs are recreated continuously. Without it the
	// quiet period would never expire and the batch would grow unbounded.
	defaultMaxBatchWait = 5 * time.Second

	// maxBatchSize is the maximum number of operations accumulated for a
	// node and operation type before the batch is flushed early, without
	// waiting for the window to expire. Set to Azure's limit of 255
	// secondary IP configurations per NIC.
	maxBatchSize = 255

	batchOpAssign  = "assign"
	batchOpRelease = "release"
)

type ipBatchKey struct {
	node string
	op   string
}

type ipBatchEntry struct {
	ip   net.IP
	done chan error
}

type pendingBatch struct {
	node         *corev1.Node
	entries      []ipBatchEntry
	timer        *time.Timer
	firstEnqueue time.Time
}

// ipBatcher accumulates IP assign/release operations per node and flushes them
// through a single cloud provider call. A batch is flushed once arrivals have
// stopped for the quiet period, so continuous storm arrivals are coalesced
// rather than each paying its own cloud round-trip; maxWait bounds how long the
// first operation of a batch waits when arrivals never stop. It is
// used at the controller level (before the cloud provider is reached)
// because the per-operation costs of the sync path (Kubernetes API calls,
// status updates) space individual workers apart too much for batching at
// the cloud provider layer to ever observe more than one pending entry.
//
// Callers block until their operation completes, like calling the cloud
// provider directly. Providers that do not implement
// CloudProviderWithBatchIntf are called through directly with no added
// latency.
type ipBatcher struct {
	batchable cloudprovider.CloudProviderWithBatchIntf
	fallback  cloudprovider.CloudProviderIntf
	window    time.Duration
	maxWait   time.Duration

	mu      sync.Mutex
	pending map[ipBatchKey]*pendingBatch
}

// newIPBatcher returns an ipBatcher for the given cloud provider. If the
// provider implements CloudProviderWithBatchIntf, operations are accumulated
// and flushed in batches; otherwise they are passed through directly.
func newIPBatcher(provider cloudprovider.CloudProviderIntf) *ipBatcher {
	b := &ipBatcher{
		fallback: provider,
		window:   defaultBatchWindow,
		maxWait:  defaultMaxBatchWait,
		pending:  make(map[ipBatchKey]*pendingBatch),
	}
	if batchable, ok := provider.(cloudprovider.CloudProviderWithBatchIntf); ok {
		b.batchable = batchable
	}
	return b
}

// AssignPrivateIP assigns the IP to the node, batching with other pending
// assigns for the same node when the cloud provider supports it. The call
// blocks until the assignment completes.
func (b *ipBatcher) AssignPrivateIP(ip net.IP, node *corev1.Node) error {
	return b.submit(batchOpAssign, ip, node)
}

// ReleasePrivateIP releases the IP from the node, batching with other
// pending releases for the same node when the cloud provider supports it.
// The call blocks until the release completes.
func (b *ipBatcher) ReleasePrivateIP(ip net.IP, node *corev1.Node) error {
	return b.submit(batchOpRelease, ip, node)
}

func (b *ipBatcher) submit(op string, ip net.IP, node *corev1.Node) error {
	if b.batchable == nil {
		if op == batchOpAssign {
			return b.fallback.AssignPrivateIP(ip, node)
		}
		return b.fallback.ReleasePrivateIP(ip, node)
	}
	done := make(chan error, 1)
	key := ipBatchKey{node: node.Name, op: op}

	b.mu.Lock()
	now := time.Now()
	pb := b.pending[key]
	if pb == nil {
		pb = &pendingBatch{node: node, firstEnqueue: now}
		pb.timer = time.AfterFunc(b.window, func() { b.flush(key) })
		b.pending[key] = pb
	} else if now.Sub(pb.firstEnqueue) >= b.maxWait {
		// Storm outlasted maxWait: stop waiting for quiet and flush with
		// this entry included.
		pb.timer.Stop()
	} else {
		// Another arrival: restart the quiet period.
		pb.timer.Reset(b.window)
	}
	pb.entries = append(pb.entries, ipBatchEntry{ip: ip, done: done})
	if len(pb.entries) >= maxBatchSize || now.Sub(pb.firstEnqueue) >= b.maxWait {
		pb.timer.Stop()
		delete(b.pending, key)
		entries := pb.entries
		node := pb.node
		b.mu.Unlock()
		b.execute(key, node, entries)
		return <-done
	}
	b.mu.Unlock()
	return <-done
}

// flush drains the pending batch for key, if any, and executes it. Called by
// the batch window timer.
func (b *ipBatcher) flush(key ipBatchKey) {
	b.mu.Lock()
	pb, ok := b.pending[key]
	if !ok {
		b.mu.Unlock()
		return
	}
	delete(b.pending, key)
	b.mu.Unlock()
	b.execute(key, pb.node, pb.entries)
}

// execute issues the batched cloud call and delivers one result per entry.
// New operations arriving while the cloud call is in flight accumulate in a
// fresh pending batch.
func (b *ipBatcher) execute(key ipBatchKey, node *corev1.Node, entries []ipBatchEntry) {
	ips := make([]net.IP, len(entries))
	for i, e := range entries {
		ips[i] = e.ip
	}

	var errs []error
	if key.op == batchOpAssign {
		errs = b.batchable.AssignPrivateIPs(ips, node)
	} else {
		errs = b.batchable.ReleasePrivateIPs(ips, node)
	}
	if len(errs) != len(entries) {
		// Provider contract violation; don't leave callers hanging.
		err := fmt.Errorf("batch %s for node %s returned %d results for %d IPs", key.op, node.Name, len(errs), len(entries))
		klog.Error(err)
		errs = make([]error, len(entries))
		for i := range errs {
			errs[i] = err
		}
	}
	for i, e := range entries {
		e.done <- errs[i]
	}
}
