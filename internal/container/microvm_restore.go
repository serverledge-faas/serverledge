package container

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/executor"
	"github.com/serverledge-faas/serverledge/internal/microvm"
)

const (
	// restoreTimeout is for each step of a restore.
	restoreTimeout = 10 * time.Second
	// snapshotTimeout is for writing the memory of a microVM.
	snapshotTimeout = 2 * time.Minute
)

// TakeSnapshot takes a snapshot of a microVM that is ready, after loading the
// code of the function (if the runtime can do it).
func (ff *FirecrackerFactory) TakeSnapshot(id ContainerID) error {
	v, err := ff.get(id)
	if err != nil {
		return err
	}
	if v.snapshot == "" {
		return nil
	}
	var broken error
	err = ff.snapshots.take(v.snapshot, v.opts.MemoryMB, func(dir string) error {
		// This changes nothing, but tells whether the copies will be able to
		// change theirs: it depends on the kernel.
		if err := ff.sendIdentity(id, v, time.Second); err != nil {
			return err
		}
		if v.opts.Snapshot.When == SnapshotAfterLoad {
			if err := loadFunction(v); err != nil {
				return err
			}
		}
		if err := v.call(http.MethodPatch, "/vm", map[string]any{"state": "Paused"}, restoreTimeout); err != nil {
			return err
		}
		err := v.call(http.MethodPut, "/snapshot/create", map[string]any{
			"snapshot_type":       "Full",
			"snapshot_path":       filepath.Join(dir, snapshotState),
			"mem_file_path":       filepath.Join(dir, snapshotMemory),
			"sync_snapshot_files": false, // see snapshotStore.save
		}, snapshotTimeout)
		broken = v.call(http.MethodPatch, "/vm", map[string]any{"state": "Resumed"}, restoreTimeout)
		return errors.Join(err, broken)
	})
	if err != nil {
		log.Printf("Could not take snapshot %s: %v\n", v.snapshot, err)
	}
	return broken
}

// DeleteSnapshots deletes the snapshots of a function.
func (ff *FirecrackerFactory) DeleteSnapshots(function string) {
	if ff.snapshots != nil {
		ff.snapshots.deleteFunction(function)
	}
}

// loadFunction asks the executor to load the function, without running it.
func loadFunction(v *vm) error {
	body, err := json.Marshal(executor.InvocationRequest{Handler: v.opts.Snapshot.Handler, HandlerDir: microvm.CodeDir})
	if err != nil {
		return err
	}
	timeout := time.Duration(config.GetInt(config.CONTAINER_READINESS_TIMEOUT, 30)) * time.Second
	client := &http.Client{Timeout: timeout, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Post(fmt.Sprintf("http://%s/load", executorAddress(v.tap.guest.String())), "application/json", bytes.NewReader(body))
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		return nil
	case http.StatusNotFound:
		return errors.New("the image of the runtime is too old for snapshots")
	default:
		return fmt.Errorf("the function could not be loaded: %s", resp.Status)
	}
}

// restore starts a microVM from the snapshot with the given name, if it exists.
func (ff *FirecrackerFactory) restore(id ContainerID, v *vm, name string) (found bool, err error) {
	found, err = ff.snapshots.use(name, func(dir string) error {
		// The unit cannot have the name of the one used if the restore fails.
		if err := ff.launch(id, v, "serverledge-"+id+"-restored", "--api-sock", apiSocket); err != nil {
			return err
		}
		if err := v.retry(restoreTimeout, func() error {
			conn, err := v.dial(apiSocket)
			if err != nil {
				return err
			}
			return conn.Close()
		}); err != nil {
			return err
		}
		return v.call(http.MethodPut, "/snapshot/load", map[string]any{
			"snapshot_path":     filepath.Join(dir, snapshotState),
			"mem_backend":       map[string]any{"backend_type": "File", "backend_path": filepath.Join(dir, snapshotMemory)},
			"network_overrides": []map[string]any{{"iface_id": "eth0", "host_dev_name": v.tap.name}},
			"resume_vm":         true,
		}, restoreTimeout)
	})
	if !found || err != nil {
		return found, err
	}
	if err := ff.sendIdentity(id, v, restoreTimeout); err != nil {
		return true, err
	}
	conn, err := net.DialTimeout("tcp", executorAddress(v.tap.guest.String()), restoreTimeout)
	if err != nil {
		return true, err
	}
	return true, conn.Close()
}

// sendIdentity tells a microVM its addresses, its name, and the time, and waits
// until it has applied them.
func (ff *FirecrackerFactory) sendIdentity(id ContainerID, v *vm, timeout time.Duration) error {
	return v.retry(timeout, func() error {
		conn, err := v.dial(vsockSocket)
		if err != nil {
			return err
		}
		defer conn.Close()
		if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
			return err
		}
		answers := bufio.NewReader(conn)
		// This is how Firecracker connects to a port of the guest.
		if _, err := fmt.Fprintf(conn, "CONNECT %d\n", microvm.IdentityPort); err != nil {
			return err
		}
		if _, err := answers.ReadString('\n'); err != nil {
			return fmt.Errorf("no answer from the init process of the microVM: %w", err)
		}
		if err := json.NewEncoder(conn).Encode(microvm.Identity{ // and a newline
			Time:     time.Now().UnixNano(),
			Address:  v.tap.guest.String(),
			Netmask:  net.IP(v.tap.mask).String(),
			Gateway:  v.tap.host.String(),
			MAC:      v.tap.mac(),
			Hostname: hostnameOf(id),
			DNS:      ff.dns,
		}); err != nil {
			return err
		}
		answer, err := answers.ReadString('\n')
		if err != nil {
			return fmt.Errorf("no answer from the init process of the microVM: %w", err)
		}
		if answer = strings.TrimSpace(answer); answer != microvm.IdentityOK {
			return fmt.Errorf("the microVM could not change its identity: %s", answer)
		}
		return nil
	})
}

// retry calls f until it succeeds, the microVM stops, or the time is over.
func (v *vm) retry(timeout time.Duration, f func() error) error {
	deadline := time.Now().Add(timeout)
	for {
		err := f()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return err
		}
		select {
		case <-v.exited:
			output, _ := os.ReadFile(v.consolePath())
			return fmt.Errorf("Firecracker stopped: %s", output[max(0, len(output)-1000):])
		case <-time.After(time.Millisecond):
		}
	}
}

// dial connects to a Unix socket in the directory of the microVM, whose path
// may be longer than what is allowed for a socket (107 characters).
func (v *vm) dial(socket string) (net.Conn, error) {
	dir, err := os.Open(v.dir)
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	return net.Dial("unix", fmt.Sprintf("/proc/self/fd/%d/%s", dir.Fd(), socket))
}

// call sends a request to the API of the Firecracker process.
func (v *vm) call(method, path string, body any, timeout time.Duration) error {
	content, err := json.Marshal(body)
	if err != nil {
		return err
	}
	req, err := http.NewRequest(method, "http://localhost"+path, bytes.NewReader(content))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: timeout, Transport: &http.Transport{
		DisableKeepAlives: true,
		DialContext:       func(context.Context, string, string) (net.Conn, error) { return v.dial(apiSocket) },
	}}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		answer, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("%s %s: %s", method, path, bytes.TrimSpace(answer))
	}
	return nil
}
