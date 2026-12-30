//go:build linux

// microvm-init is the first process of the microVMs that run functions (see
// docs/firecracker.md). It does what a container runtime would do: it prepares
// a writable root filesystem, copies the code of the function, and runs the
// command of the container image.
package main

import (
	"archive/tar"
	"bufio"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"

	"github.com/serverledge-faas/serverledge/internal/microvm"
)

func main() {
	if os.Getpid() != 1 {
		fmt.Fprintln(os.Stderr, "microvm-init must run as the init process of a microVM")
		os.Exit(1)
	}
	if err := run(); err != nil {
		fmt.Printf("microvm-init: %v\n", err)
	}
	// Firecracker exits when the guest reboots.
	syscall.Sync()
	_ = syscall.Reboot(syscall.LINUX_REBOOT_CMD_RESTART)
	select {}
}

func run() error {
	content, err := os.ReadFile(microvm.ConfigPath)
	if err != nil {
		return err
	}
	var conf microvm.GuestConfig
	if err := json.Unmarshal(content, &conf); err != nil {
		return fmt.Errorf("invalid %s: %w", microvm.ConfigPath, err)
	}
	if err := setupRoot(); err != nil {
		return err
	}
	hostname, err := os.Hostname()
	if err != nil {
		return err
	}
	if err := setupNames(hostname, os.Getenv(microvm.DNSVariable)); err != nil {
		return err
	}
	if err := serveIdentity(); err != nil {
		// only needed for snapshots: the host will notice
		fmt.Printf("microvm-init: no vsock: %v\n", err)
	}
	if err := copyCode(); err != nil {
		return fmt.Errorf("could not copy the code: %w", err)
	}
	return runCommand(&conf)
}

func mount(source, target, fstype string, flags uintptr, data string) error {
	if err := os.MkdirAll(target, 0755); err != nil {
		return err
	}
	if err := syscall.Mount(source, target, fstype, flags, data); err != nil {
		return fmt.Errorf("could not mount %s: %w", target, err)
	}
	return nil
}

// setupRoot replaces the root filesystem, which is read-only and shared by many
// microVMs, with an overlay that keeps the changes in memory.
func setupRoot() error {
	rw := microvm.RWDir
	if err := mount("tmpfs", rw, "tmpfs", 0, "mode=0755"); err != nil {
		return err
	}
	upper, work, root := rw+"/upper", rw+"/work", rw+"/root"
	for _, d := range []string{upper, work} {
		if err := os.Mkdir(d, 0755); err != nil {
			return err
		}
	}
	if err := mount("overlay", root, "overlay", 0, "lowerdir=/,upperdir="+upper+",workdir="+work); err != nil {
		return err
	}
	if err := mount("/dev", root+"/dev", "", syscall.MS_MOVE, ""); err != nil {
		return err
	}
	const safe = syscall.MS_NOSUID | syscall.MS_NODEV | syscall.MS_NOEXEC
	for _, m := range []struct {
		fstype, target string
		flags          uintptr
		data           string
	}{
		{"proc", "/proc", safe, ""},
		{"sysfs", "/sys", safe, ""},
		{"devpts", "/dev/pts", syscall.MS_NOSUID | syscall.MS_NOEXEC, "mode=0620,ptmxmode=0666"},
		{"tmpfs", "/dev/shm", syscall.MS_NOSUID | syscall.MS_NODEV, "mode=1777"},
	} {
		if err := mount(m.fstype, root+m.target, m.fstype, m.flags, m.data); err != nil {
			return err
		}
	}
	for name, target := range map[string]string{"fd": "/proc/self/fd", "stdin": "/proc/self/fd/0",
		"stdout": "/proc/self/fd/1", "stderr": "/proc/self/fd/2"} {
		if err := os.Symlink(target, root+"/dev/"+name); err != nil && !errors.Is(err, os.ErrExist) {
			return err
		}
	}

	if err := os.Chdir(root); err != nil {
		return err
	}
	if err := syscall.Mount(".", "/", "", syscall.MS_MOVE, ""); err != nil {
		return fmt.Errorf("could not move the root: %w", err)
	}
	if err := syscall.Chroot("."); err != nil {
		return err
	}
	if err := os.Chdir("/"); err != nil {
		return err
	}
	if err := os.MkdirAll("/tmp", 0755); err != nil {
		return err
	}
	return os.Chmod("/tmp", 0777|os.ModeSticky)
}

// setupNames writes the files that a container runtime would provide for the
// resolution of names.
func setupNames(hostname, dns string) error {
	var resolv strings.Builder
	for _, server := range strings.Split(dns, ",") {
		if server != "" {
			fmt.Fprintf(&resolv, "nameserver %s\n", server)
		}
	}
	if err := os.MkdirAll("/etc", 0755); err != nil {
		return err
	}
	for name, content := range map[string]string{
		"/etc/hosts":       "127.0.0.1 localhost " + hostname + "\n::1 localhost\n",
		"/etc/hostname":    hostname + "\n",
		"/etc/resolv.conf": resolv.String(),
	} {
		_ = os.Remove(name) // it may be a symbolic link
		if err := os.WriteFile(name, []byte(content), 0644); err != nil {
			return err
		}
	}
	return nil
}

func copyCode() error {
	if err := os.MkdirAll(microvm.CodeDir, 0755); err != nil {
		return err
	}
	disk, err := os.Open(microvm.CodeDevice)
	if errors.Is(err, os.ErrNotExist) {
		return nil // no code
	} else if err != nil {
		return err
	}
	defer disk.Close()
	return extract(disk, microvm.CodeDir)
}

// extract extracts a tar archive, possibly compressed with gzip, in dir. What
// follows the end of the archive is ignored.
func extract(r io.Reader, dir string) error {
	buffered := bufio.NewReaderSize(r, 1<<20)
	r = buffered
	if magic, err := buffered.Peek(2); err == nil && bytes.Equal(magic, []byte{0x1f, 0x8b}) {
		if r, err = gzip.NewReader(buffered); err != nil {
			return err
		}
	}
	archive := tar.NewReader(r)
	for {
		h, err := archive.Next()
		if err == io.EOF {
			return nil
		} else if err != nil {
			return err
		}
		if err := extractEntry(dir, archive, h); err != nil {
			return fmt.Errorf("%s: %w", h.Name, err)
		}
	}
}

func extractEntry(dir string, content io.Reader, h *tar.Header) error {
	inDir := func(name string) string { return filepath.Join(dir, filepath.Clean("/"+name)) }
	name := inDir(h.Name)
	if name == filepath.Clean(dir) {
		return nil
	}
	mode := h.FileInfo().Mode().Perm()
	if h.Typeflag == tar.TypeDir {
		if err := os.MkdirAll(name, 0755); err != nil {
			return err
		}
		return os.Chmod(name, mode)
	}
	if err := os.MkdirAll(filepath.Dir(name), 0755); err != nil {
		return err
	}
	if err := os.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	switch h.Typeflag {
	case tar.TypeReg:
		f, err := os.OpenFile(name, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
		if err != nil {
			return err
		}
		_, err = io.Copy(f, content)
		return errors.Join(err, f.Close())
	case tar.TypeSymlink:
		return os.Symlink(h.Linkname, name)
	case tar.TypeLink:
		return os.Link(inDir(h.Linkname), name)
	default:
		return nil // devices and the like: not code
	}
}

// credential returns the credentials of a user as written in a container image.
func credential(spec string) (*syscall.Credential, error) {
	if spec == "" {
		return nil, nil
	}
	name, group, hasGroup := strings.Cut(spec, ":")
	uid, gid := name, "0"
	u, err := user.Lookup(name)
	if err != nil {
		u, err = user.LookupId(name)
	}
	if err == nil {
		uid, gid = u.Uid, u.Gid
	}
	if hasGroup {
		gid = group
		if g, err := user.LookupGroup(group); err == nil {
			gid = g.Gid
		}
	}
	uidN, err := strconv.ParseUint(uid, 10, 32)
	if err != nil {
		return nil, fmt.Errorf("unknown user %q", name)
	}
	gidN, err := strconv.ParseUint(gid, 10, 32)
	if err != nil {
		return nil, fmt.Errorf("unknown group %q", group)
	}
	return &syscall.Credential{Uid: uint32(uidN), Gid: uint32(gidN)}, nil
}

// runCommand runs the command of the image until it exits. Meanwhile, it also
// waits for the orphan processes, which become children of init.
func runCommand(conf *microvm.GuestConfig) error {
	if len(conf.Cmd) == 0 {
		return errors.New("the image has no command")
	}
	cred, err := credential(conf.User)
	if err != nil {
		return err
	}

	os.Clearenv()
	for _, kv := range append([]string{"PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin",
		"HOME=/root"}, conf.Env...) {
		if k, v, ok := strings.Cut(kv, "="); ok {
			if err := os.Setenv(k, v); err != nil {
				return err
			}
		}
	}

	dir := conf.WorkingDir
	if dir == "" {
		dir = "/"
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	if err := os.Chdir(dir); err != nil { // also for relative commands
		return err
	}

	cmd := exec.Command(conf.Cmd[0], conf.Cmd[1:]...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.SysProcAttr = &syscall.SysProcAttr{Credential: cred, Setsid: true}
	if err := cmd.Start(); err != nil {
		return err
	}
	for {
		var status syscall.WaitStatus
		pid, err := syscall.Wait4(-1, &status, 0, nil)
		if err == syscall.EINTR {
			continue
		} else if err != nil {
			return err
		}
		if pid == cmd.Process.Pid {
			return fmt.Errorf("the command of the image exited (status %d, signal %d)", status.ExitStatus(), status.Signal())
		}
	}
}
