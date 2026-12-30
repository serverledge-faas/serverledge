package container

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testStore(t *testing.T, maxSize int64) *snapshotStore {
	t.Helper()
	dir := t.TempDir()
	s, err := newSnapshotStore(filepath.Join(dir, "snapshots"), filepath.Join(dir, "new"), maxSize)
	require.NoError(t, err)
	return s
}

// takeFake stores a snapshot with a memory of 2 MB, half of which is empty.
func takeFake(t *testing.T, s *snapshotStore, name string) {
	t.Helper()
	require.NoError(t, s.take(name, 1, func(dir string) error { return writeFake(dir) }))
}

func writeFake(dir string) error {
	memory := make([]byte, 2<<20)
	for i := range memory[:1<<20] {
		memory[i] = 1
	}
	return errors.Join(os.WriteFile(filepath.Join(dir, snapshotMemory), memory, 0600),
		os.WriteFile(filepath.Join(dir, snapshotState), []byte("state"), 0600))
}

func has(s *snapshotStore, name string) bool {
	_, ok := s.find(name)
	return ok
}

func TestSnapshotIsSaved(t *testing.T) {
	s := testStore(t, 100<<20)
	takeFake(t, s, "f@1")
	assert.True(t, has(s, "f@1"), "can be used before it is written")
	s.saving.Wait()

	assert.NoDirExists(t, filepath.Join(s.newDir, "f@1"))
	content, err := os.ReadFile(filepath.Join(s.dir, "f@1", snapshotMemory))
	require.NoError(t, err)
	assert.Len(t, content, 2<<20)
	assert.Equal(t, []byte{1, 0}, content[1<<20-1:1<<20+1])
	assert.InDelta(t, 1<<20, diskUsage(filepath.Join(s.dir, "f@1", snapshotMemory)), 64<<10)

	found, err := s.use("f@1", func(dir string) error { return errors.New(filepath.Base(dir)) })
	assert.True(t, found)
	assert.EqualError(t, err, "f@1")
	found, err = s.use("f@2", nil)
	assert.False(t, found)
	assert.NoError(t, err)
	require.NoError(t, s.take("f@1", 1, func(string) error { t.Error("taken again"); return nil }))
}

func TestSnapshotReplacesOlderOnes(t *testing.T) {
	s := testStore(t, 100<<20)
	for _, name := range []string{"f@1", "ff@1", "f%40@1", "f@2"} {
		takeFake(t, s, name)
		s.saving.Wait()
	}
	assert.False(t, has(s, "f@1"))
	s.deleteFunction("f")
	assert.False(t, has(s, "f@2"))
	assert.True(t, has(s, "ff@1"))
	assert.True(t, has(s, "f%40@1"))
	s.deleteFunction("f@")
	assert.False(t, has(s, "f%40@1"))
}

func TestSnapshotLimit(t *testing.T) {
	s := testStore(t, 5<<20/2) // two of them: only the space really used counts
	for i, name := range []string{"a@1", "b@1"} {
		takeFake(t, s, name)
		s.saving.Wait()
		used := time.Now().Add(time.Duration(i-10) * time.Minute)
		require.NoError(t, os.Chtimes(filepath.Join(s.dir, name), used, used))
	}
	assert.True(t, has(s, "a@1") && has(s, "b@1"))
	_, _ = s.use("a@1", func(string) error { return nil })
	takeFake(t, s, "c@1")
	s.saving.Wait()
	assert.True(t, has(s, "a@1"))
	assert.False(t, has(s, "b@1"), "the least recently used")
	assert.True(t, has(s, "c@1"))

	require.NoError(t, s.take("large@1", 3, func(string) error { t.Error("larger than the limit"); return nil }))

	restarted, err := newSnapshotStore(s.dir, s.newDir, 3<<20/2)
	require.NoError(t, err)
	assert.False(t, has(restarted, "a@1") && has(restarted, "c@1"), "the limit is lower")
}

func TestSnapshotFailures(t *testing.T) {
	s := testStore(t, 100<<20)
	calls := 0
	for range maxSnapshotFailures + 1 {
		_ = s.take("f@1", 1, func(dir string) error {
			calls++
			return errors.Join(writeFake(dir), errors.New("failed"))
		})
		assert.False(t, has(s, "f@1"))
	}
	assert.Equal(t, maxSnapshotFailures, calls)
	entries, err := os.ReadDir(s.newDir)
	require.NoError(t, err)
	assert.Empty(t, entries)
}

func TestSnapshotDeletedWhileTaken(t *testing.T) {
	s := testStore(t, 100<<20)
	require.NoError(t, s.take("f@1", 1, func(dir string) error {
		require.NoError(t, writeFake(dir))
		s.deleteFunction("f")
		return nil
	}))
	s.saving.Wait()
	assert.False(t, has(s, "f@1"))
}

func TestSnapshotTakenOnce(t *testing.T) {
	s := testStore(t, 100<<20)
	var wg sync.WaitGroup
	var mu sync.Mutex
	calls := 0
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			assert.NoError(t, s.take("f@1", 1, func(dir string) error {
				mu.Lock()
				calls++
				mu.Unlock()
				time.Sleep(20 * time.Millisecond)
				return writeFake(dir)
			}))
			_, err := s.use("f@1", func(dir string) error {
				_, err := os.Stat(filepath.Join(dir, snapshotState))
				return err
			})
			assert.NoError(t, err)
		}()
	}
	wg.Wait()
	s.saving.Wait()
	assert.Equal(t, 1, calls)
	assert.True(t, has(s, "f@1"))
}

func TestSnapshotName(t *testing.T) {
	s := testStore(t, 1)
	code := filepath.Join(t.TempDir(), "code")
	names := map[string]string{}
	add := func(what, rootfs, content string, opts ContainerOptions) {
		codePath := ""
		if content != "" {
			codePath = code
			require.NoError(t, os.WriteFile(code, []byte(content), 0600))
		}
		name, err := s.name(&opts, rootfs, codePath)
		require.NoError(t, err)
		again, err := s.name(&opts, rootfs, codePath)
		require.NoError(t, err)
		assert.Equal(t, name, again)
		assert.Empty(t, names[name], what)
		names[name] = what
	}
	sn := &SnapshotOptions{Function: "f", Handler: "h"}
	add("base", "r", "c", ContainerOptions{MemoryMB: 128, CPUQuota: 1, Snapshot: sn})
	add("image", "r2", "c", ContainerOptions{MemoryMB: 128, CPUQuota: 1, Snapshot: sn})
	add("code", "r", "c2", ContainerOptions{MemoryMB: 128, CPUQuota: 1, Snapshot: sn})
	add("no code", "r", "", ContainerOptions{MemoryMB: 128, CPUQuota: 1, Snapshot: sn})
	add("memory", "r", "c", ContainerOptions{MemoryMB: 256, CPUQuota: 1, Snapshot: sn})
	add("CPU", "r", "c", ContainerOptions{MemoryMB: 128, CPUQuota: 0.5, Snapshot: sn})
	add("function", "r", "c", ContainerOptions{MemoryMB: 128, CPUQuota: 1, Snapshot: &SnapshotOptions{Function: "../g", Handler: "h"}})
	add("handler", "r", "c", ContainerOptions{MemoryMB: 128, CPUQuota: 1, Snapshot: &SnapshotOptions{Function: "f", Handler: "h2"}})
	for name := range names {
		assert.Equal(t, name, filepath.Base(name), "not the name of a file")
	}
	s.host += "another kernel"
	add("host", "r", "c", ContainerOptions{MemoryMB: 128, CPUQuota: 1, Snapshot: sn})
}

type snapshottingFactory struct {
	stubFactory
	taken   int
	deleted []string
	opts    *ContainerOptions
	err     error
}

func (s *snapshottingFactory) Create(image string, opts *ContainerOptions) (ContainerID, error) {
	s.opts = opts
	return s.stubFactory.Create(image, opts)
}
func (s *snapshottingFactory) TakeSnapshot(ContainerID) error { s.taken++; return s.err }
func (s *snapshottingFactory) DeleteSnapshots(f string)       { s.deleted = append(s.deleted, f) }

func TestNoSnapshot(t *testing.T) {
	firecracker := &snapshottingFactory{stubFactory: stubFactory{id: microVMPrefix + "1"}}
	useFactories(t, &stubFactory{id: "0123"}, firecracker)
	f := &function.Function{Name: "f", Runtime: "python314", Handler: "h", Sandbox: function.SandboxFirecracker}

	_, err := CreateContainer(f, false)
	require.NoError(t, err)
	assert.Equal(t, 1, firecracker.taken)
	assert.Equal(t, &SnapshotOptions{Function: "f", Handler: "h", When: SnapshotAfterLoad}, firecracker.opts.Snapshot)
	assert.Empty(t, firecracker.deleted)

	f.Runtime = "nodejs17ng"
	_, err = CreateContainer(f, false)
	require.NoError(t, err)
	assert.Equal(t, 1, firecracker.taken)
	assert.Nil(t, firecracker.opts.Snapshot)
	f.Runtime = "python314"

	f.NoSnapshot = true
	_, err = CreateContainer(f, false)
	require.NoError(t, err)
	assert.Equal(t, 1, firecracker.taken)
	assert.Nil(t, firecracker.opts.Snapshot)
	assert.Equal(t, []string{"f"}, firecracker.deleted)

	f.NoSnapshot, firecracker.err = false, errors.New("broken")
	_, err = CreateContainer(f, false)
	assert.ErrorContains(t, err, "broken")
	assert.Equal(t, 1, firecracker.destroyed)
}

// The following tests need microVMs (see useMicroVMs), and an image of the
// Python runtime whose executor can load a function.

func useSnapshots(t *testing.T) *FirecrackerFactory {
	t.Helper()
	viper.Set(config.FIRECRACKER_SNAPSHOTS_ENABLED, true)
	t.Cleanup(func() { viper.Set(config.FIRECRACKER_SNAPSHOTS_ENABLED, nil) })
	ff := useMicroVMs(t)
	ff.DeleteSnapshots("fun") // of a test that was interrupted
	return ff
}

func restored(ff *FirecrackerFactory, cont *Container) bool { return ff.vms[cont.ID].snapshot == "" }

// saved returns the snapshots of the test function that are on disk.
func saved(t *testing.T, ff *FirecrackerFactory) (dirs []string) {
	t.Helper()
	entries, err := os.ReadDir(ff.snapshots.dir)
	require.NoError(t, err)
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), snapshotPrefix("fun")) {
			dirs = append(dirs, filepath.Join(ff.snapshots.dir, e.Name()))
		}
	}
	return dirs
}

// The time when it was loaded tells whether an instance comes from a snapshot.
const statefulFunction = `
import os, random, socket, ssl, time
ssl.RAND_bytes(1)
random.random()
loaded, count = time.time_ns(), 0
def handler(params, context):
    global count
    count += 1
    with open("/etc/hostname") as f, open("/etc/hosts") as g:
        names = [f.read().strip(), g.readline().split()[2]]
    return {"Loaded": loaded, "Count": count, "Time": time.time_ns(), "Names": [socket.gethostname()] + names,
        "Random": [random.random(), ssl.RAND_bytes(8).hex(), os.urandom(8).hex()], "Address": params["peer"] and address(params["peer"])}
def address(peer):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.connect((peer, 1))
        return s.getsockname()[0]
`

type state struct {
	Loaded, Time int64
	Count        int
	Names        []string
	Random       []any
	Address      string
}

func stateOf(t *testing.T, cont *Container) (s state) {
	t.Helper()
	before := time.Now().UnixNano()
	require.NoError(t, json.Unmarshal([]byte(invoke(t, cont, map[string]any{"peer": "1.1.1.1"})), &s))
	assert.InDelta(t, before, s.Time, float64(500*time.Millisecond), "clock")
	assert.Equal(t, cont.IPAddress, s.Address)
	for _, n := range s.Names {
		assert.Equal(t, hostnameOf(cont.ID), n)
	}
	return s
}

func TestMicroVMSnapshot(t *testing.T) {
	ff := useSnapshots(t)
	f := pythonFunction(t, statefulFunction)
	original := createMicroVM(t, f)
	assert.False(t, restored(ff, original))
	time.Sleep(time.Second) // for the clock of the copies

	conts := []*Container{original}
	for range min(3, len(ff.taps)) - 1 {
		conts = append(conts, createMicroVM(t, f)) // the snapshot may not be on disk yet
	}
	seen := map[string]bool{}
	first := stateOf(t, original)
	for i, c := range conts {
		s := stateOf(t, c)
		if i > 0 {
			assert.True(t, restored(ff, c))
			assert.Equal(t, 1, s.Count, "requests of another instance")
			assert.Equal(t, first.Loaded, s.Loaded)
		}
		for _, r := range append(s.Random, s.Address) {
			assert.False(t, seen[fmt.Sprint(r)], "repeated: %v", r)
			seen[fmt.Sprint(r)] = true
		}
	}
	for _, c := range conts {
		require.NoError(t, Destroy(c.ID))
	}

	// also when a copy gets the address of the original
	ff.snapshots.saving.Wait()
	ff.taps = slices.DeleteFunc(ff.taps, func(t *tap) bool { return t.guest.String() != original.IPAddress })
	same := createMicroVM(t, f)
	assert.Equal(t, original.IPAddress, same.IPAddress)
	assert.Equal(t, first.Loaded, stateOf(t, same).Loaded)
	require.NoError(t, Destroy(same.ID))
}

func TestMicroVMSnapshotSurvivesRestart(t *testing.T) {
	ff := useSnapshots(t)
	f := pythonFunction(t, statefulFunction)
	first := createMicroVM(t, f)
	loaded := stateOf(t, first).Loaded
	require.NoError(t, Destroy(first.ID))
	ff.snapshots.saving.Wait()

	restarted, err := InitFirecrackerFactory()
	require.NoError(t, err)
	defer func() { _ = os.RemoveAll(restarted.runDir); _ = restarted.lock.Close() }()
	cont := createMicroVM(t, f)
	assert.True(t, restored(restarted, cont))
	assert.Equal(t, loaded, stateOf(t, cont).Loaded)
	require.NoError(t, Destroy(cont.ID))
}

func TestMicroVMNoSnapshot(t *testing.T) {
	ff := useSnapshots(t)
	f := pythonFunction(t, statefulFunction)
	f.NoSnapshot = true
	var last int64
	for i, exclude := range []bool{true, true, false, true, true} {
		f.NoSnapshot = exclude
		cont := createMicroVM(t, f)
		s := stateOf(t, cont)
		assert.NotEqual(t, last, s.Loaded, "restored (%d)", i)
		last = s.Loaded
		require.NoError(t, Destroy(cont.ID))
		ff.snapshots.saving.Wait()
		if exclude {
			assert.Empty(t, saved(t, ff))
		} else {
			assert.Len(t, saved(t, ff), 1)
		}
	}
}

// The new code must run, whatever the snapshots left by the old one.
func TestMicroVMSnapshotAfterUpdate(t *testing.T) {
	ff := useSnapshots(t)
	for _, version := range []string{"1", "2", "1"} {
		f := pythonFunction(t, "def handler(params, context):\n    return "+version+"\n")
		for range 2 {
			cont := createMicroVM(t, f)
			assert.Equal(t, version, invoke(t, cont, nil))
			require.NoError(t, Destroy(cont.ID))
			ff.snapshots.saving.Wait()
		}
	}
}

func TestMicroVMDamagedSnapshot(t *testing.T) {
	ff := useSnapshots(t)
	for name, damage := range map[string]func(dir string) error{
		"empty state": func(dir string) error { return os.Truncate(filepath.Join(dir, snapshotState), 0) },
		"wrong state": func(dir string) error {
			return os.WriteFile(filepath.Join(dir, snapshotState), make([]byte, 9999), 0600)
		},
		"empty memory": func(dir string) error { return os.Truncate(filepath.Join(dir, snapshotMemory), 0) },
		"half memory":  func(dir string) error { return os.Truncate(filepath.Join(dir, snapshotMemory), 100<<20) },
		"no memory":    func(dir string) error { return os.Remove(filepath.Join(dir, snapshotMemory)) },
	} {
		t.Run(name, func(t *testing.T) {
			f := pythonFunction(t, statefulFunction+"# "+name)
			f.CPUDemand = 1 // the failed microVM leaves a systemd unit
			first := createMicroVM(t, f)
			loaded := stateOf(t, first).Loaded
			require.NoError(t, Destroy(first.ID))
			ff.snapshots.saving.Wait()
			dirs := saved(t, ff)
			require.Len(t, dirs, 1)
			require.NoError(t, damage(dirs[0]))

			for i := range 2 { // then, there is a new snapshot
				cont := createMicroVM(t, f)
				assert.Equal(t, i == 1, restored(ff, cont))
				assert.NotEqual(t, loaded, stateOf(t, cont).Loaded)
				require.NoError(t, Destroy(cont.ID))
			}
		})
	}
}
