package cloudprovider

import (
	"fmt"
	"net"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/sets"
)

type FakeCloudProvider struct {
	mockErrorOnAssign                        bool
	mockErrorOnAssignWithExistingIPCondition bool
	mockErrorOnRelease                       bool
	mockErrorOnWait                          bool
	mockErrorOnGetNodeEgressIPConfiguration  bool
	delayedCompletion                        time.Duration
	StateTracker                             []string
}

func NewFakeCloudProvider(mockErrorOnAssign, mockErrorOnAssignWithExistingIPCondition, mockErrorOnRelease, mockErrorOnWait bool, delayedCompletion time.Duration) *FakeCloudProvider {
	return &FakeCloudProvider{
		mockErrorOnAssign:                        mockErrorOnAssign,
		mockErrorOnAssignWithExistingIPCondition: mockErrorOnAssignWithExistingIPCondition,
		mockErrorOnRelease:                       mockErrorOnRelease,
		mockErrorOnWait:                          mockErrorOnWait,
		delayedCompletion:                        delayedCompletion,
		StateTracker:                             make([]string, 0),
	}
}

func (f *FakeCloudProvider) initCredentials() error {
	return nil
}

func (f *FakeCloudProvider) AssignPrivateIP(ip net.IP, node *corev1.Node) error {
	f.StateTracker = append(f.StateTracker, fmt.Sprintf("assign-%v-%s", ip, node.Name))
	if f.mockErrorOnAssign {
		if f.mockErrorOnAssignWithExistingIPCondition {
			return ErrAlreadyExistingIP
		}
		return fmt.Errorf("assign failed")
	}
	return f.waitForCompletion()
}

func (f *FakeCloudProvider) ReleasePrivateIP(ip net.IP, node *corev1.Node) error {
	f.StateTracker = append(f.StateTracker, fmt.Sprintf("release-%v-%s", ip, node.Name))
	if f.mockErrorOnRelease {
		return fmt.Errorf("release failed")
	}
	return f.waitForCompletion()
}

func (f *FakeCloudProvider) waitForCompletion() error {
	if f.mockErrorOnWait {
		return fmt.Errorf("waiting failed")
	}
	if f.delayedCompletion.Nanoseconds() != 0 {
		time.Sleep(f.delayedCompletion)
	}
	return nil
}

func (f *FakeCloudProvider) GetNodeEgressIPConfiguration(node *corev1.Node, cpicIPs sets.Set[string]) ([]*NodeEgressIPConfiguration, error) {
	if f.mockErrorOnGetNodeEgressIPConfiguration {
		return nil, fmt.Errorf("get node egress ip configuration failed")
	}
	return nil, nil
}

func (f *FakeCloudProvider) CleanupNode(nodeName string) {
}

// FakeBatchCloudProvider extends FakeCloudProvider with the batch interface,
// recording batched calls and returning per-IP errors. Used to test batch
// behavior without a real cloud.
type FakeBatchCloudProvider struct {
	FakeCloudProvider
	mu            sync.Mutex
	AssignCalls   [][]string
	ReleaseCalls  [][]string
	AssignErrFor  map[string]error
	ReleaseErrFor map[string]error
}

func NewFakeBatchCloudProvider() *FakeBatchCloudProvider {
	return &FakeBatchCloudProvider{
		FakeCloudProvider: FakeCloudProvider{StateTracker: make([]string, 0)},
		AssignErrFor:      map[string]error{},
		ReleaseErrFor:     map[string]error{},
	}
}

func (f *FakeBatchCloudProvider) AssignPrivateIPs(ips []net.IP, node *corev1.Node) []error {
	f.mu.Lock()
	defer f.mu.Unlock()
	batch := make([]string, len(ips))
	errs := make([]error, len(ips))
	for i, ip := range ips {
		batch[i] = ip.String()
		errs[i] = f.AssignErrFor[ip.String()]
	}
	f.AssignCalls = append(f.AssignCalls, batch)
	return errs
}

func (f *FakeBatchCloudProvider) ReleasePrivateIPs(ips []net.IP, node *corev1.Node) []error {
	f.mu.Lock()
	defer f.mu.Unlock()
	batch := make([]string, len(ips))
	errs := make([]error, len(ips))
	for i, ip := range ips {
		batch[i] = ip.String()
		errs[i] = f.ReleaseErrFor[ip.String()]
	}
	f.ReleaseCalls = append(f.ReleaseCalls, batch)
	return errs
}
