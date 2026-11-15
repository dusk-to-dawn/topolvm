package app

import (
	"context"
	"errors"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/topolvm/topolvm"
	"github.com/topolvm/topolvm/internal/runners"
	"github.com/topolvm/topolvm/pkg/lvmd/proto"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func setLVMDWait(t *testing.T, interval, timeout time.Duration) {
	t.Helper()
	oldInterval, oldTimeout := lvmdWaitInterval, lvmdWaitTimeout
	lvmdWaitInterval, lvmdWaitTimeout = interval, timeout
	t.Cleanup(func() { lvmdWaitInterval, lvmdWaitTimeout = oldInterval, oldTimeout })
}

// staleSocket leaves a socket file at path that nothing listens on, as an
// lvmd that was killed does.
func staleSocket(path string) error {
	lis, err := net.Listen("unix", path)
	if err != nil {
		return err
	}
	lis.(*net.UnixListener).SetUnlinkOnClose(false)
	_ = lis.Close()
	_, err = os.Stat(path)
	return err
}

// TestWaitForLVMD starts lvmd's socket after topolvm-node: first nothing is
// there, then a socket file that nothing listens on, then lvmd. topolvm-node
// must wait for lvmd itself.
func TestWaitForLVMD(t *testing.T) {
	setLVMDWait(t, 20*time.Millisecond, 5*time.Second)
	path := filepath.Join(t.TempDir(), "lvmd.sock")

	listening := make(chan time.Time, 1)
	go func() {
		time.Sleep(150 * time.Millisecond)
		if err := staleSocket(path); err != nil {
			t.Error(err)
			close(listening)
			return
		}
		time.Sleep(150 * time.Millisecond)
		_ = os.Remove(path)
		at := time.Now()
		lis, err := net.Listen("unix", path)
		if err != nil {
			t.Error(err)
			close(listening)
			return
		}
		t.Cleanup(func() { _ = lis.Close() })
		listening <- at
	}()

	if err := waitForLVMD(context.Background(), path); err != nil {
		t.Fatal(err)
	}
	returned := time.Now()
	at, ok := <-listening
	if !ok {
		t.FailNow()
	}
	if returned.Before(at) {
		t.Fatalf("returned %v before lvmd listened", at.Sub(returned))
	}
	if late := returned.Sub(at); late > time.Second {
		t.Errorf("returned %v after lvmd listened, want within an interval", late)
	}
}

// TestWaitForLVMDGivesUp checks the bound: without lvmd, topolvm-node returns
// an error after the timeout, so that it exits as it did before.
func TestWaitForLVMDGivesUp(t *testing.T) {
	setLVMDWait(t, 20*time.Millisecond, 200*time.Millisecond)
	path := filepath.Join(t.TempDir(), "lvmd.sock")
	if err := staleSocket(path); err != nil {
		t.Fatal(err)
	}

	start := time.Now()
	err := waitForLVMD(context.Background(), path)
	elapsed := time.Since(start)
	if !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("got %v, want the refused connection", err)
	}
	if elapsed < lvmdWaitTimeout || elapsed > lvmdWaitTimeout+time.Second {
		t.Errorf("gave up after %v, want about %v", elapsed, lvmdWaitTimeout)
	}
}

// TestWaitForLVMDStopsWithContext checks that a signal ends the wait.
func TestWaitForLVMDStopsWithContext(t *testing.T) {
	setLVMDWait(t, 20*time.Millisecond, time.Minute)
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	err := waitForLVMD(ctx, filepath.Join(t.TempDir(), "lvmd.sock"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want the context's error", err)
	}
}

// fakeLVMD serves a watch as lvmd does: one report, then nothing until its
// client goes or it stops, which ends the watch with Unavailable.
type fakeLVMD struct {
	proto.UnimplementedVGServiceServer
	free     uint64
	stopping chan struct{}
}

func (l *fakeLVMD) Watch(_ *proto.Empty, server proto.VGService_WatchServer) error {
	if err := server.Send(&proto.WatchResponse{
		FreeBytes: l.free,
		Items:     []*proto.WatchItem{{DeviceClass: topolvm.DefaultDeviceClassName, FreeBytes: l.free, SizeBytes: 100 << 30}},
	}); err != nil {
		return err
	}
	select {
	case <-server.Context().Done():
		return server.Context().Err()
	case <-l.stopping:
		return status.Error(codes.Unavailable, "lvmd is stopping")
	}
}

func serveFakeLVMD(t *testing.T, path string, free uint64) (*grpc.Server, *fakeLVMD) {
	t.Helper()
	lis, err := net.Listen("unix", path)
	if err != nil {
		t.Fatal(err)
	}
	l := &fakeLVMD{free: free, stopping: make(chan struct{})}
	srv := grpc.NewServer()
	proto.RegisterVGServiceServer(srv, l)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return srv, l
}

// TestWatchRidesLVMDRestart restarts lvmd under topolvm-node's metrics
// exporter, over a real socket and the connection topolvm-node dials: the
// old lvmd ends the watch and stops, and the next one comes up a little
// later. The exporter must take the new lvmd's reports without returning,
// which would make topolvm-node exit.
func TestWatchRidesLVMDRestart(t *testing.T) {
	setLVMDWait(t, 50*time.Millisecond, 5*time.Second)
	path := filepath.Join(t.TempDir(), "lvmd.sock")
	first, firstLVMD := serveFakeLVMD(t, path, 10<<30)

	conn, err := dialLVMD(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close() }()
	node := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node1", Annotations: map[string]string{"a": "b"}}}
	c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(node).Build()
	capacity := func() string {
		var n corev1.Node
		if err := c.Get(context.Background(), types.NamespacedName{Name: "node1"}, &n); err != nil {
			t.Fatal(err)
		}
		return n.Annotations[topolvm.GetCapacityKeyPrefix()+topolvm.DefaultDeviceClassAnnotationName]
	}
	waitCapacity := func(want string) {
		t.Helper()
		deadline := time.Now().Add(10 * time.Second)
		for capacity() != want {
			if time.Now().After(deadline) {
				t.Fatalf("capacity %q, want %q", capacity(), want)
			}
			time.Sleep(10 * time.Millisecond)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	exporter := runners.NewMetricsExporter(proto.NewVGServiceClient(conn), c, "node1")
	result := make(chan error, 1)
	go func() { result <- exporter.Start(ctx) }()
	waitCapacity("10737418240")

	// The old lvmd stops: it ends the watch, then stops gracefully.
	close(firstLVMD.stopping)
	stopped := make(chan struct{})
	go func() { first.GracefulStop(); close(stopped) }()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("the old lvmd's graceful stop waited for the watch")
	}
	// No lvmd for a while: the exporter's opens fail.
	time.Sleep(500 * time.Millisecond)
	_ = os.Remove(path)
	serveFakeLVMD(t, path, 20<<30)
	waitCapacity("21474836480")

	select {
	case err := <-result:
		t.Fatalf("the exporter returned %v across the restart", err)
	default:
	}
	cancel()
	if err := <-result; err != nil {
		t.Errorf("the exporter returned %v after its context ended, want nil", err)
	}
}
