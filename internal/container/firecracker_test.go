package container

import (
	"archive/tar"
	"bytes"
	"encoding/base64"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/executor"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// stubFactory records the containers it creates and destroys. (We cannot use
// package fakefactory here, as it imports this one.)
type stubFactory struct {
	Factory
	id        ContainerID
	created   int
	destroyed int
	exited    chan struct{}
}

func (s *stubFactory) Create(string, *ContainerOptions) (ContainerID, error) {
	s.created++
	return s.id, nil
}
func (s *stubFactory) Start(ContainerID) error                  { return nil }
func (s *stubFactory) GetIPAddress(ContainerID) (string, error) { return "127.0.0.1", nil }
func (s *stubFactory) GetLog(ContainerID) (string, error)       { return "log of " + s.id, nil }
func (s *stubFactory) Destroy(ContainerID) error                { s.destroyed++; return nil }

type stoppingFactory struct{ stubFactory }

func (s *stoppingFactory) Exited(ContainerID) <-chan struct{} { return s.exited }

func useFactories(t *testing.T, docker, firecracker Factory) {
	oldDocker, oldFirecracker, oldProbe := cf, fcFactory, readinessProbe
	t.Cleanup(func() { cf, fcFactory, readinessProbe = oldDocker, oldFirecracker, oldProbe })
	cf, fcFactory = docker, firecracker
	readinessProbe = func(string) error { return nil }
}

func TestSandboxSelectsFactory(t *testing.T) {
	docker, firecracker := &stubFactory{id: "0123abcd"}, &stubFactory{id: microVMPrefix + "1"}
	useFactories(t, docker, firecracker)

	for _, c := range []struct {
		sandbox     string
		used, other *stubFactory
	}{
		{"", docker, firecracker},
		{function.SandboxDocker, docker, firecracker},
		{function.SandboxFirecracker, firecracker, docker},
	} {
		used, other := *c.used, *c.other
		cont, err := CreateContainer(&function.Function{Name: "f", Runtime: "python314", Sandbox: c.sandbox}, false)
		require.NoError(t, err)
		log, err := GetLog(cont.ID)
		assert.NoError(t, err)
		assert.Equal(t, "log of "+used.id, log)
		assert.NoError(t, Destroy(cont.ID))
		assert.Equal(t, used.created+1, c.used.created)
		assert.Equal(t, used.destroyed+1, c.used.destroyed)
		assert.Equal(t, other, *c.other)
	}
}

func TestNoFallbackToDocker(t *testing.T) {
	docker := &stubFactory{id: "0123abcd"}
	useFactories(t, docker, nil)
	_, err := CreateContainer(&function.Function{Name: "f", Runtime: "python314", Sandbox: function.SandboxFirecracker}, true)
	assert.ErrorContains(t, err, "not enabled")
	assert.Zero(t, docker.created)
}

func TestStoppedMicroVMFailsImmediately(t *testing.T) {
	firecracker := &stoppingFactory{stubFactory{id: microVMPrefix + "1", exited: make(chan struct{})}}
	useFactories(t, &stubFactory{}, firecracker)
	release := make(chan struct{})
	defer close(release)
	readinessProbe = func(string) error { <-release; return nil }
	close(firecracker.exited)

	_, err := CreateContainer(&function.Function{Name: "f", Runtime: "python314", Sandbox: function.SandboxFirecracker}, false)
	assert.ErrorContains(t, err, "log of fc-1")
	assert.Equal(t, 1, firecracker.destroyed)
}

func TestVCPUs(t *testing.T) {
	for quota, want := range map[float64]int{0: 1, 0.1: 1, 1: 1, 1.5: 2, 2: 2} {
		assert.Equal(t, want, vCPUs(quota), "quota %v", quota)
	}
}

// useMicroVMs enables Firecracker for a test. It skips the test if there are no
// network interfaces for the microVMs, or no kernel. The variables
// SERVERLEDGE_TEST_* tell where Firecracker, its kernel, and microvm-init are.
func useMicroVMs(t *testing.T) *FirecrackerFactory {
	t.Helper()
	if taps, err := findTaps("sledge", t.TempDir()); err != nil {
		t.Skipf("cannot run microVMs: %v (found %d)", err, len(taps))
	}
	kernel := os.Getenv("SERVERLEDGE_TEST_KERNEL")
	if kernel == "" {
		t.Skip("cannot run microVMs: SERVERLEDGE_TEST_KERNEL is not set")
	}
	init := filepath.Join(t.TempDir(), "microvm-init")
	build := exec.Command("go", "build", "-o", init, "../../cmd/microvm-init")
	build.Env = append(os.Environ(), "CGO_ENABLED=0")
	out, err := build.CombinedOutput()
	require.NoError(t, err, string(out))

	settings := map[string]string{
		config.FIRECRACKER_KERNEL: kernel,
		config.FIRECRACKER_BINARY: os.Getenv("SERVERLEDGE_TEST_FIRECRACKER"),
		config.FIRECRACKER_INIT:   init,
		config.FIRECRACKER_DIR:    os.Getenv("SERVERLEDGE_TEST_DIR"), // to keep the images
	}
	if settings[config.FIRECRACKER_DIR] == "" {
		settings[config.FIRECRACKER_DIR] = t.TempDir()
	}
	for k, v := range settings {
		if v != "" {
			viper.Set(k, v)
			t.Cleanup(func() { viper.Set(k, nil) })
		}
	}
	useFactories(t, &stubFactory{}, nil)
	readinessProbe = waitForExecutor
	ff, err := InitFirecrackerFactory()
	require.NoError(t, err)
	t.Cleanup(func() {
		assert.Empty(t, ff.vms, "microVMs left")
		if ff.snapshots != nil {
			ff.snapshots.saving.Wait()
			ff.DeleteSnapshots("fun")
		}
		_ = os.RemoveAll(ff.runDir)
		_ = ff.lock.Close()
	})
	return ff
}

func pythonFunction(t *testing.T, code string) *function.Function {
	t.Helper()
	return newFunction(t, "python314", "fun.py", code)
}

func newFunction(t *testing.T, runtime, file, code string) *function.Function {
	t.Helper()
	var b bytes.Buffer
	w := tar.NewWriter(&b)
	require.NoError(t, w.WriteHeader(&tar.Header{Name: file, Mode: 0644, Size: int64(len(code))}))
	_, err := w.Write([]byte(code))
	require.NoError(t, err)
	require.NoError(t, w.Close())
	return &function.Function{Name: "fun", Runtime: runtime, Handler: "fun.handler", MemoryMB: 256,
		Sandbox: function.SandboxFirecracker, TarFunctionCode: base64.StdEncoding.EncodeToString(b.Bytes())}
}

func createMicroVM(t *testing.T, f *function.Function) *Container {
	t.Helper()
	start := time.Now()
	cont, err := CreateContainer(f, false)
	require.NoError(t, err)
	t.Logf("%s ready in %v", cont.ID, time.Since(start))
	return cont
}

func invoke(t *testing.T, cont *Container, params map[string]any) string {
	t.Helper()
	res, _, err := Execute(cont, &executor.InvocationRequest{Handler: "fun.handler", HandlerDir: "/app", Params: params, ReturnOutput: true})
	if !assert.NoError(t, err) || !assert.True(t, res.Success) {
		log, _ := GetLog(cont.ID)
		t.Fatalf("console: %s", log)
	}
	return res.Result
}

func TestMicroVM(t *testing.T) {
	ff := useMicroVMs(t)
	f := pythonFunction(t, `
import os, platform, socket
def handler(params, context):
    with open("/tmp/x", "a") as f, open("/etc/y", "w") as g:
        f.write("x")
    return [params["n"] + 1, os.stat("/tmp/x").st_size, os.cpu_count(), platform.release(),
        socket.gethostbyname("localhost"), os.environ["PYTHON_VERSION"] != "", os.getpid() != 1]
`)
	f.CPUDemand = 1.5
	first, second := createMicroVM(t, f), createMicroVM(t, f)
	host, err := os.ReadFile("/proc/sys/kernel/osrelease")
	require.NoError(t, err)

	result := invoke(t, first, map[string]any{"n": 1})
	t.Log(result)
	assert.True(t, strings.HasPrefix(result, "[2, 1, 2, "), result)
	assert.True(t, strings.HasSuffix(result, `"127.0.0.1", true, true]`), result)
	assert.NotContains(t, result, strings.TrimSpace(string(host)))
	assert.Contains(t, invoke(t, first, map[string]any{"n": 1}), "[2, 2, ") // same state
	assert.Contains(t, invoke(t, second, map[string]any{"n": 1}), "[2, 1, ")

	pid := ff.vms[first.ID].process.Pid
	comm, _ := os.ReadFile(fmt.Sprintf("/proc/%d/comm", pid))
	assert.Contains(t, string(comm), "firecracker")
	require.NoError(t, Destroy(first.ID))
	require.NoError(t, Destroy(second.ID))
	assert.NoFileExists(t, fmt.Sprintf("/proc/%d/comm", pid))
	assert.Error(t, Destroy(first.ID))
}

// A microVM with half a CPU must use half a CPU.
func TestMicroVMCPUQuota(t *testing.T) {
	useMicroVMs(t)
	f := pythonFunction(t, `
import time
def handler(params, context):
    n, start = 0, time.monotonic()
    while time.monotonic() - start < 2:
        n += 1
    return n
`)
	loops := map[float64]float64{}
	for _, quota := range []float64{1, 0.5} {
		f.CPUDemand = quota
		cont := createMicroVM(t, f)
		n, err := strconv.ParseFloat(invoke(t, cont, nil), 64)
		require.NoError(t, err)
		loops[quota] = n
		require.NoError(t, Destroy(cont.ID))
	}
	assert.InDelta(t, 0.5, loops[0.5]/loops[1], 0.12)
}

func TestMicroVMWithoutExecutorFails(t *testing.T) {
	useMicroVMs(t)
	f := &function.Function{Name: "f", Runtime: CUSTOM_RUNTIME, CustomImage: "busybox:latest", MemoryMB: 128, Sandbox: function.SandboxFirecracker}
	start := time.Now()
	_, err := CreateContainer(f, false) // its command, a shell, exits
	assert.ErrorContains(t, err, "the command of the image exited")
	assert.Less(t, time.Since(start), 20*time.Second)
}

func TestMicroVMInterfacesAreReleased(t *testing.T) {
	ff := useMicroVMs(t)
	f := pythonFunction(t, "")
	var conts []*Container
	for range ff.taps {
		conts = append(conts, createMicroVM(t, f))
	}
	_, err := CreateContainer(f, false)
	assert.ErrorContains(t, err, "in use")
	for _, c := range conts {
		require.NoError(t, Destroy(c.ID))
	}
	require.NoError(t, Destroy(createMicroVM(t, f).ID))
}

// A new microVM may have the address of one that was killed, whose connections
// (this runtime keeps them open) must not be used again.
func TestMicroVMAddressIsReused(t *testing.T) {
	ff := useMicroVMs(t)
	ff.taps = ff.taps[:1]
	f := newFunction(t, "nodejs17ng", "fun.js", "module.exports = (params, context) => params['n'] + 1\n")
	for i := range 3 {
		cont, err := CreateContainer(f, false) // waits for the previous one to be destroyed
		require.NoError(t, err)
		res, _, err := Execute(cont, &executor.InvocationRequest{Handler: "fun", HandlerDir: "/app", Params: map[string]any{"n": i}})
		if assert.NoError(t, err) {
			assert.Equal(t, strconv.Itoa(i+1), res.Result)
		}
		destroyed := make(chan struct{})
		go func() { defer close(destroyed); assert.NoError(t, Destroy(cont.ID)) }()
		require.Eventually(t, func() bool { // as when it is evicted: the destruction has started
			ff.mu.Lock()
			defer ff.mu.Unlock()
			return len(ff.vms) == 0
		}, time.Second, time.Millisecond)
		if i == 2 {
			<-destroyed
		}
	}
}
