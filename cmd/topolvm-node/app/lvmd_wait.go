package app

import (
	"context"
	"fmt"
	"net"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
)

// topolvm-node waits at start for lvmd's socket to accept a connection,
// trying every lvmdWaitInterval for at most lvmdWaitTimeout. lvmd's Pod
// starts next to this one and needs a few seconds, more if an earlier lvmd
// is still stopping; past the bound topolvm-node exits, so that a missing
// lvmd still shows as a crash loop.
var (
	lvmdWaitInterval = time.Second
	lvmdWaitTimeout  = 60 * time.Second
)

// waitForLVMD returns once the unix socket at path accepts a connection. A
// socket file that nothing listens on, as a killed lvmd leaves, does not.
func waitForLVMD(ctx context.Context, path string) error {
	start := time.Now()
	var dialer net.Dialer
	for attempt := 1; ; attempt++ {
		dialCtx, cancel := context.WithTimeout(ctx, lvmdWaitInterval)
		conn, err := dialer.DialContext(dialCtx, "unix", path)
		cancel()
		if err == nil {
			_ = conn.Close()
			if attempt > 1 {
				setupLog.Info("lvmd's socket accepts connections", "socket", path,
					"waited", time.Since(start).Round(time.Millisecond).String())
			}
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if time.Since(start) >= lvmdWaitTimeout {
			return fmt.Errorf("lvmd's socket %s did not accept a connection within %v: %w", path, lvmdWaitTimeout, err)
		}
		setupLog.Info("waiting for lvmd's socket", "socket", path, "attempt", attempt, "error", err.Error())
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(lvmdWaitInterval):
		}
	}
}

// dialLVMD returns the connection that carries the watch on lvmd, which
// reopens after lvmd restarts, and the health check. lvmd is local, so it
// reconnects every lvmdWaitInterval rather than backing off for up to two
// minutes.
func dialLVMD(path string) (*grpc.ClientConn, error) {
	reconnect := backoff.DefaultConfig
	reconnect.MaxDelay = lvmdWaitInterval
	return grpc.NewClient(
		"unix:"+path,
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithConnectParams(grpc.ConnectParams{Backoff: reconnect, MinConnectTimeout: 20 * time.Second}),
	)
}
