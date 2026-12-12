package container

import (
	"net"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/spf13/viper"
)

// S6: the readiness probe returns soon after the executor starts listening,
// not at the next step of an exponential backoff.
func TestWaitForExecutorDetectsReadinessPromptly(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close() // nothing listens on addr for now

	const startup = 120 * time.Millisecond
	go func() {
		time.Sleep(startup)
		l, err := net.Listen("tcp", addr)
		if err != nil {
			return
		}
		defer l.Close()
		time.Sleep(time.Second)
	}()

	start := time.Now()
	if err := waitForExecutor(addr); err != nil {
		t.Fatal(err)
	}
	elapsed := time.Since(start)
	if elapsed < startup || elapsed > startup+40*time.Millisecond {
		t.Errorf("ready after %v, want within 40 ms of %v", elapsed, startup)
	}
}

func TestWaitForExecutorTimesOut(t *testing.T) {
	viper.Set(config.CONTAINER_READINESS_TIMEOUT, 1)
	defer viper.Set(config.CONTAINER_READINESS_TIMEOUT, nil)

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	start := time.Now()
	if err := waitForExecutor(addr); err == nil {
		t.Fatal("expected a timeout")
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Errorf("timed out after %v, want about 1 s", elapsed)
	}
}
