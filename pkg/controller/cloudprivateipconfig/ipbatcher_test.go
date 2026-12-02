package controller

import (
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	cloudprovider "github.com/openshift/cloud-network-config-controller/pkg/cloudprovider"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func fakeNode(name string) *corev1.Node {
	return &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}}
}

func TestIPBatcherSingleOperationWaitsForWindow(t *testing.T) {
	provider := cloudprovider.NewFakeBatchCloudProvider()
	b := newIPBatcher(provider)
	b.window = 100 * time.Millisecond

	start := time.Now()
	if err := b.AssignPrivateIP(net.ParseIP("10.0.0.1"), fakeNode("node1")); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if elapsed := time.Since(start); elapsed < 100*time.Millisecond {
		t.Fatalf("single operation returned too early: %v", elapsed)
	}
	if len(provider.AssignCalls) != 1 || len(provider.AssignCalls[0]) != 1 {
		t.Fatalf("expected 1 batch of 1, got %v", provider.AssignCalls)
	}
}

func TestIPBatcherCoalescesConcurrentOperations(t *testing.T) {
	provider := cloudprovider.NewFakeBatchCloudProvider()
	b := newIPBatcher(provider)
	b.window = 200 * time.Millisecond

	node := fakeNode("node1")
	var wg sync.WaitGroup
	errs := make([]error, 10)
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ips := net.ParseIP(fmt.Sprintf("10.0.0.%d", i+1))
			errs[i] = b.AssignPrivateIP(ips, node)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("operation %d failed: %v", i, err)
		}
	}
	if len(provider.AssignCalls) != 1 {
		t.Fatalf("expected 1 batched call, got %d: %v", len(provider.AssignCalls), provider.AssignCalls)
	}
	if len(provider.AssignCalls[0]) != 10 {
		t.Fatalf("expected batch of 10, got %d: %v", len(provider.AssignCalls[0]), provider.AssignCalls[0])
	}
}

func TestIPBatcherPerIPErrorAlignment(t *testing.T) {
	provider := cloudprovider.NewFakeBatchCloudProvider()
	provider.AssignErrFor["10.0.0.2"] = cloudprovider.ErrAlreadyExistingIP
	b := newIPBatcher(provider)
	b.window = 50 * time.Millisecond

	node := fakeNode("node1")
	var wg sync.WaitGroup
	errs := make([]error, 3)
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ips := net.ParseIP(fmt.Sprintf("10.0.0.%d", i+1))
			errs[i] = b.AssignPrivateIP(ips, node)
		}(i)
	}
	wg.Wait()
	if errs[0] != nil {
		t.Fatalf("expected nil error for 10.0.0.1, got %v", errs[0])
	}
	if errs[1] != cloudprovider.ErrAlreadyExistingIP {
		t.Fatalf("expected ErrAlreadyExistingIP for 10.0.0.2, got %v", errs[1])
	}
	if errs[2] != nil {
		t.Fatalf("expected nil error for 10.0.0.3, got %v", errs[2])
	}
}

func TestIPBatcherReleaseSplitsPerNode(t *testing.T) {
	provider := cloudprovider.NewFakeBatchCloudProvider()
	b := newIPBatcher(provider)
	b.window = 100 * time.Millisecond

	for _, nodeName := range []string{"node1", "node2"} {
		if err := b.ReleasePrivateIP(net.ParseIP("10.0.0.1"), fakeNode(nodeName)); err != nil {
			t.Fatalf("unexpected error for %s: %v", nodeName, err)
		}
	}
	if len(provider.ReleaseCalls) != 2 {
		t.Fatalf("expected 2 batches (one per node), got %v", provider.ReleaseCalls)
	}
}

func TestIPBatcherQuietPeriodKeepsSteadyStateFast(t *testing.T) {
	provider := cloudprovider.NewFakeBatchCloudProvider()
	b := newIPBatcher(provider)
	b.window = 100 * time.Millisecond
	b.maxWait = 5 * time.Second

	start := time.Now()
	if err := b.AssignPrivateIP(net.ParseIP("10.0.0.1"), fakeNode("node1")); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= time.Second {
		t.Fatalf("single operation waited for maxWait instead of the quiet period: %v", elapsed)
	}
	if len(provider.AssignCalls) != 1 || len(provider.AssignCalls[0]) != 1 {
		t.Fatalf("expected 1 batch of 1, got %v", provider.AssignCalls)
	}
}

func TestIPBatcherStormCoalescesUntilMaxWait(t *testing.T) {
	provider := cloudprovider.NewFakeBatchCloudProvider()
	b := newIPBatcher(provider)
	b.window = 50 * time.Millisecond
	b.maxWait = 400 * time.Millisecond

	node := fakeNode("node1")
	// Arrivals are more frequent than the quiet period, so the batch can only
	// be flushed by maxWait; enough of them are spread past maxWait to force
	// at least one flush.
	const n = 20
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			time.Sleep(time.Duration(i) * 30 * time.Millisecond)
			errs[i] = b.AssignPrivateIP(net.ParseIP(fmt.Sprintf("10.0.0.%d", i+1)), node)
		}(i)
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("operation %d failed: %v", i, err)
		}
	}
	if len(provider.AssignCalls) == 0 {
		t.Fatal("expected at least one batched call")
	}
	if len(provider.AssignCalls[0]) < 4 {
		t.Fatalf("expected maxWait to coalesce a batch, got %d in first batch: %v",
			len(provider.AssignCalls[0]), provider.AssignCalls)
	}
	if len(provider.AssignCalls) > 5 {
		t.Fatalf("expected coalescing to reduce call count, got %d calls: %v",
			len(provider.AssignCalls), provider.AssignCalls)
	}
}

func TestIPBatcherFallsBackWithoutBatchInterface(t *testing.T) {
	fake := cloudprovider.NewFakeCloudProvider(false, false, false, false, 0)
	b := newIPBatcher(fake)
	b.window = time.Minute // must not be waited on in fallback mode

	node := fakeNode("node1")
	if err := b.AssignPrivateIP(net.ParseIP("10.0.0.1"), node); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := b.ReleasePrivateIP(net.ParseIP("10.0.0.1"), node); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	foundAssign, foundRelease := false, false
	for _, entry := range fake.StateTracker {
		if entry == "assign-10.0.0.1-node1" {
			foundAssign = true
		}
		if entry == "release-10.0.0.1-node1" {
			foundRelease = true
		}
	}
	if !foundAssign || !foundRelease {
		t.Fatalf("expected direct assign and release calls, got %v", fake.StateTracker)
	}
}
