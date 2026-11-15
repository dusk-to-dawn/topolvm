package runners

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/topolvm/topolvm"
	"github.com/topolvm/topolvm/pkg/lvmd/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

const testNodeName = "node1"

// fakeWatch is one watch: it fails to open with openErr, or sends its
// reports and then ends with err.
type fakeWatch struct {
	grpc.ClientStream
	openErr error
	reports []*proto.WatchResponse
	err     error
}

func (w *fakeWatch) Recv() (*proto.WatchResponse, error) {
	if len(w.reports) == 0 {
		return nil, w.err
	}
	r := w.reports[0]
	w.reports = w.reports[1:]
	return r, nil
}

// fakeVGService answers each Watch call with the next of its watches, and
// fails to open one with openErr when none is left.
type fakeVGService struct {
	proto.VGServiceClient
	mu      sync.Mutex
	watches []*fakeWatch
	openErr error
	calls   int
}

func (s *fakeVGService) Watch(context.Context, *proto.Empty, ...grpc.CallOption) (grpc.ServerStreamingClient[proto.WatchResponse], error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if len(s.watches) == 0 {
		return nil, s.openErr
	}
	w := s.watches[0]
	s.watches = s.watches[1:]
	if w.openErr != nil {
		return nil, w.openErr
	}
	return w, nil
}

func (s *fakeVGService) watchCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

func report(free uint64) *proto.WatchResponse {
	return &proto.WatchResponse{
		FreeBytes: free,
		Items:     []*proto.WatchItem{{DeviceClass: topolvm.DefaultDeviceClassName, FreeBytes: free, SizeBytes: 100 << 30}},
	}
}

func setWatchRetry(t *testing.T, interval, timeout time.Duration) {
	t.Helper()
	oldInterval, oldTimeout := watchRetryInterval, watchRetryTimeout
	watchRetryInterval, watchRetryTimeout = interval, timeout
	t.Cleanup(func() { watchRetryInterval, watchRetryTimeout = oldInterval, oldTimeout })
}

// newTestExporter returns an exporter for testNodeName, which has an
// annotation as every real Node does, and drains its metrics.
func newTestExporter(t *testing.T, vg proto.VGServiceClient) (*metricsExporter, chan NodeMetrics, func() string) {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: testNodeName, Annotations: map[string]string{"a": "b"}}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(node).Build()
	m := NewMetricsExporter(vg, c, testNodeName).(*metricsExporter)

	ch := make(chan NodeMetrics)
	done := make(chan struct{})
	t.Cleanup(func() { close(done) })
	go func() {
		for {
			select {
			case <-ch:
			case <-done:
				return
			}
		}
	}()
	capacity := func() string {
		var n corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: testNodeName}, &n); err != nil {
			t.Fatal(err)
		}
		return n.Annotations[topolvm.GetCapacityKeyPrefix()+topolvm.DefaultDeviceClassAnnotationName]
	}
	return m, ch, capacity
}

// TestWatchReopensWhenLVMDGoesAway ends lvmd's watch as a stopping or killed
// lvmd does, and as a restarted one is not there yet: the exporter must open
// it again and apply the new lvmd's reports, without returning.
func TestWatchReopensWhenLVMDGoesAway(t *testing.T) {
	for name, end := range map[string]error{
		"Unavailable": status.Error(codes.Unavailable, "lvmd is stopping"),
		"EOF":         io.EOF,
	} {
		t.Run(name, func(t *testing.T) {
			setWatchRetry(t, 10*time.Millisecond, time.Second)
			away := status.Error(codes.Unavailable, "no lvmd")
			vg := &fakeVGService{
				watches: []*fakeWatch{
					{reports: []*proto.WatchResponse{report(10 << 30)}, err: end},
					// Two failed opens while lvmd is away.
					{openErr: away},
					{openErr: away},
					// The restarted lvmd, whose watch then fails to open
					// again until the test ends.
					{reports: []*proto.WatchResponse{report(20 << 30)}, err: end},
				},
				openErr: away,
			}
			m, ch, capacity := newTestExporter(t, vg)

			ctx, cancel := context.WithCancel(context.Background())
			result := make(chan error, 1)
			go func() { result <- m.watch(ctx, ch) }()

			deadline := time.Now().Add(5 * time.Second)
			for capacity() != "21474836480" {
				select {
				case err := <-result:
					t.Fatalf("watch returned %v before the restarted lvmd's report", err)
				default:
				}
				if time.Now().After(deadline) {
					t.Fatalf("capacity %q, want the restarted lvmd's 20 GiB", capacity())
				}
				time.Sleep(10 * time.Millisecond)
			}
			if calls := vg.watchCalls(); calls < 4 {
				t.Errorf("%d watch calls, want at least 4: the first, two while lvmd is away, the restarted lvmd's", calls)
			}
			cancel()
			if err := <-result; err != nil {
				t.Errorf("watch returned %v after its context ended, want nil", err)
			}
		})
	}
}

// TestWatchGivesUpWithoutLVMD checks the bound: with no lvmd to reach, the
// exporter tries once per interval and returns an error after the timeout,
// which makes topolvm-node exit.
func TestWatchGivesUpWithoutLVMD(t *testing.T) {
	setWatchRetry(t, 20*time.Millisecond, 300*time.Millisecond)
	vg := &fakeVGService{
		watches: []*fakeWatch{{reports: []*proto.WatchResponse{report(10 << 30)}, err: status.Error(codes.Unavailable, "lvmd is stopping")}},
		openErr: status.Error(codes.Unavailable, "no lvmd"),
	}
	m, ch, _ := newTestExporter(t, vg)

	start := time.Now()
	err := m.watch(context.Background(), ch)
	elapsed := time.Since(start)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("watch returned %v, want lvmd's Unavailable", err)
	}
	if elapsed < watchRetryTimeout || elapsed > watchRetryTimeout+time.Second {
		t.Errorf("watch gave up after %v, want about %v", elapsed, watchRetryTimeout)
	}
	// One open every 20 ms for 300 ms, after the first watch.
	if calls := vg.watchCalls(); calls < 8 || calls > 17 {
		t.Errorf("%d watch calls in %v, want about 16", calls, elapsed)
	}
}

// TestWatchReturnsOtherErrors checks that an error that does not mean lvmd
// went away still ends the exporter at once, as before.
func TestWatchReturnsOtherErrors(t *testing.T) {
	setWatchRetry(t, 10*time.Millisecond, time.Second)
	fault := status.Error(codes.Internal, "lvm failed")
	vg := &fakeVGService{watches: []*fakeWatch{{err: fault}}, openErr: errors.New("not reached")}
	m, ch, _ := newTestExporter(t, vg)

	if err := m.watch(context.Background(), ch); status.Code(err) != codes.Internal {
		t.Fatalf("watch returned %v, want the Internal error", err)
	}
	if calls := vg.watchCalls(); calls != 1 {
		t.Errorf("%d watch calls, want 1", calls)
	}
}
