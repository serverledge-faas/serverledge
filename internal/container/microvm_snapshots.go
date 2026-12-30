package container

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"time"
)

// snapshotFormat must change when snapshots taken by an older version of the
// node cannot be used any more, for a reason that is not covered by the rest of
// the name (see snapshotStore.name).
const snapshotFormat = 1

// maxSnapshotFailures is how many times a snapshot can fail before giving up
// (until the node restarts).
const maxSnapshotFailures = 2

// Files of a snapshot.
const (
	snapshotMemory = "memory"
	snapshotState  = "state"
)

// snapshotStore keeps the snapshots of microVMs on disk, each in a directory
// with the name of the function and a hash of all that the snapshot depends on:
//
//	<dir>/<function>@<hash>/      completely written
//	<newDir>/<function>@<hash>/   taken by this process, may not be on disk yet
//
// newDir is deleted if the process terminates before a snapshot is written.
type snapshotStore struct {
	dir     string
	newDir  string
	maxSize int64  // bytes, for all the snapshots in dir
	host    string // what all the snapshots depend on
	dig     string // fallocate command

	// files is locked for reading while the files of a snapshot are being
	// opened, and for writing when snapshots are moved or deleted.
	files sync.RWMutex

	mu       sync.Mutex
	taking   map[string]bool
	failures map[string]int

	saving sync.WaitGroup
}

func newSnapshotStore(dir, newDir string, maxSize int64, dependencies ...string) (*snapshotStore, error) {
	s := &snapshotStore{dir: dir, newDir: newDir, maxSize: maxSize,
		taking: make(map[string]bool), failures: make(map[string]int)}
	var err error
	if s.dig, err = exec.LookPath("fallocate"); err != nil {
		return nil, err
	}
	if s.host, err = snapshotHost(dependencies); err != nil {
		return nil, err
	}
	for _, d := range []string{dir, newDir} {
		if err := os.MkdirAll(d, 0700); err != nil {
			return nil, err
		}
	}
	s.files.Lock()
	defer s.files.Unlock()
	s.evict() // the limit may be lower than before
	return s, nil
}

// snapshotHost describes the CPU and the kernel of this host, and the given
// files: a snapshot can only be restored if they are the same.
func snapshotHost(files []string) (string, error) {
	kernel, err := os.ReadFile("/proc/sys/kernel/osrelease")
	if err != nil {
		return "", err
	}
	cpuinfo, err := os.ReadFile("/proc/cpuinfo")
	if err != nil {
		return "", err
	}
	host := []string{strings.TrimSpace(string(kernel))}
	first, _, _ := strings.Cut(string(cpuinfo), "\n\n")
	for _, line := range strings.Split(first, "\n") {
		field, _, _ := strings.Cut(line, ":")
		switch strings.TrimSpace(field) {
		case "vendor_id", "cpu family", "model", "model name", "stepping", "microcode", "flags", // x86
			"Features", "CPU implementer", "CPU architecture", "CPU variant", "CPU part", "CPU revision": // ARM
			host = append(host, line)
		}
	}
	for _, f := range files {
		info, err := os.Stat(f)
		if err != nil {
			return "", err
		}
		host = append(host, fmt.Sprintf("%s %d %d", f, info.Size(), info.ModTime().UnixNano()))
	}
	return strings.Join(host, "\n"), nil
}

func snapshotPrefix(function string) string { return url.QueryEscape(function) + "@" }

// name returns the name of the snapshot of a function with the given options,
// root filesystem and code (a file, or empty).
func (s *snapshotStore) name(opts *ContainerOptions, rootfs, codePath string) (string, error) {
	code := sha256.New()
	if codePath != "" {
		f, err := os.Open(codePath)
		if err != nil {
			return "", err
		}
		defer f.Close()
		if _, err := io.Copy(code, f); err != nil {
			return "", err
		}
	}
	key, err := json.Marshal([]any{snapshotFormat, s.host, rootfs, code.Sum(nil), opts.Snapshot, opts.MemoryMB, opts.CPUQuota})
	if err != nil {
		return "", err
	}
	return fmt.Sprintf("%s%x", snapshotPrefix(opts.Snapshot.Function), sha256.Sum256(key)), nil
}

func (s *snapshotStore) find(name string) (string, bool) {
	for _, d := range []string{s.newDir, s.dir} {
		dir := filepath.Join(d, name)
		if _, err := os.Stat(dir); err == nil {
			return dir, true
		}
	}
	return "", false
}

// use calls restore with the directory of a snapshot, if it exists.
func (s *snapshotStore) use(name string, restore func(dir string) error) (found bool, err error) {
	s.files.RLock()
	defer s.files.RUnlock()
	dir, ok := s.find(name)
	if !ok {
		return false, nil
	}
	now := time.Now()
	_ = os.Chtimes(dir, now, now) // it is the most recently used
	return true, restore(dir)
}

// failed deletes a snapshot that could not be taken or restored.
func (s *snapshotStore) failed(name string) {
	s.mu.Lock()
	s.failures[name]++
	s.mu.Unlock()
	s.delete(func(n string) bool { return n == name })
}

// deleteFunction deletes all the snapshots of a function.
func (s *snapshotStore) deleteFunction(function string) {
	s.delete(func(n string) bool { return strings.HasPrefix(n, snapshotPrefix(function)) })
}

func (s *snapshotStore) delete(match func(name string) bool) {
	s.files.Lock()
	defer s.files.Unlock()
	s.deleteLocked(match)
}

func (s *snapshotStore) deleteLocked(match func(name string) bool) {
	for _, d := range []string{s.newDir, s.dir} {
		entries, err := os.ReadDir(d)
		if err != nil {
			log.Printf("Could not list the snapshots: %v\n", err)
		}
		for _, e := range entries {
			if !match(e.Name()) {
				continue
			}
			if err := os.RemoveAll(filepath.Join(d, e.Name())); err != nil {
				log.Printf("Could not delete a snapshot: %v\n", err)
			}
		}
	}
}

// take takes a snapshot, calling create to write its files in a directory. It
// does nothing if the snapshot exists, is being taken, or cannot be kept.
func (s *snapshotStore) take(name string, memoryMB int64, create func(dir string) error) error {
	s.mu.Lock()
	skip := s.taking[name] || s.failures[name] >= maxSnapshotFailures || memoryMB<<20 > s.maxSize
	if _, exists := s.find(name); exists || skip {
		s.mu.Unlock()
		return nil
	}
	s.taking[name] = true
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		delete(s.taking, name)
	}()

	// until it is complete, nobody finds it with this name
	tmp := filepath.Join(s.newDir, name+".tmp")
	_ = os.RemoveAll(tmp)
	if err := os.Mkdir(tmp, 0700); err != nil {
		return err
	}
	start := time.Now()
	if err := create(tmp); err != nil {
		_ = os.RemoveAll(tmp)
		s.failed(name)
		return err
	}
	s.files.Lock()
	err := os.Rename(tmp, filepath.Join(s.newDir, name))
	s.files.Unlock()
	if errors.Is(err, os.ErrNotExist) {
		return nil // deleted meanwhile, with deleteFunction
	} else if err != nil {
		return err
	}
	log.Printf("Took snapshot %s in %v\n", name, time.Since(start).Round(time.Millisecond))

	s.saving.Add(1)
	go func() {
		defer s.saving.Done()
		if err := s.save(name); err != nil {
			log.Printf("Could not save snapshot %s: %v\n", name, err)
			s.failed(name)
		}
	}()
	return nil
}

// save makes sure that a new snapshot is on disk, and moves it to its final
// directory, where it can be used after a restart. Meanwhile, it can be used.
func (s *snapshotStore) save(name string) error {
	dir := filepath.Join(s.newDir, name)
	// Most of the memory may have never been used: free those blocks.
	if out, err := exec.Command(s.dig, "--dig-holes", filepath.Join(dir, snapshotMemory)).CombinedOutput(); err != nil {
		if _, errStat := os.Stat(dir); errStat == nil {
			log.Printf("Could not reduce the size of snapshot %s: %v: %s\n", name, err, bytes.TrimSpace(out))
		}
	}
	for _, f := range []string{snapshotMemory, snapshotState, "."} {
		if err := syncFile(filepath.Join(dir, f)); errors.Is(err, os.ErrNotExist) {
			return nil // deleted meanwhile
		} else if err != nil {
			return err
		}
	}

	s.files.Lock()
	defer s.files.Unlock()
	if _, err := os.Stat(dir); errors.Is(err, os.ErrNotExist) {
		return nil
	}
	// The function has changed: its older snapshots are useless.
	function, _, _ := strings.Cut(name, "@")
	s.deleteLocked(func(n string) bool {
		return strings.HasPrefix(n, function+"@") && strings.TrimSuffix(n, ".tmp") != name
	})
	if err := os.Rename(dir, filepath.Join(s.dir, name)); errors.Is(err, os.ErrExist) || errors.Is(err, syscall.ENOTEMPTY) {
		return os.RemoveAll(dir) // another node on this host was faster
	} else if err != nil {
		return err
	}
	s.evict()
	return syncFile(s.dir)
}

func syncFile(name string) error {
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// evict deletes the least recently used snapshots, until the others fit in the
// maximum size. It must be called with s.files locked.
func (s *snapshotStore) evict() {
	type snapshot struct {
		dir  string
		size int64
		used time.Time
	}
	var snapshots []snapshot
	var total int64
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		log.Printf("Could not list the snapshots: %v\n", err)
	}
	for _, e := range entries {
		info, err := e.Info()
		if err != nil || !e.IsDir() {
			continue
		}
		sn := snapshot{dir: filepath.Join(s.dir, e.Name()), used: info.ModTime()}
		for _, f := range []string{snapshotMemory, snapshotState} {
			sn.size += diskUsage(filepath.Join(sn.dir, f))
		}
		total += sn.size
		snapshots = append(snapshots, sn)
	}
	slices.SortFunc(snapshots, func(a, b snapshot) int { return cmp.Compare(a.used.UnixNano(), b.used.UnixNano()) })
	for _, sn := range snapshots {
		if total <= s.maxSize {
			return
		}
		log.Printf("Deleting snapshot %s (%d MB) to free space\n", filepath.Base(sn.dir), sn.size>>20)
		if err := os.RemoveAll(sn.dir); err != nil {
			log.Printf("Could not delete a snapshot: %v\n", err)
			continue
		}
		total -= sn.size
	}
}

// diskUsage returns the space really used by a file, which may have holes.
func diskUsage(name string) int64 {
	var st syscall.Stat_t
	if err := syscall.Stat(name, &st); err != nil {
		return 0
	}
	return st.Blocks * 512
}
