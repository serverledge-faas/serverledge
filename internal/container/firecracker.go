package container

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"

	"github.com/lithammer/shortuuid"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/microvm"
)

// microVMPrefix starts the ID of every microVM (Docker IDs are hexadecimal).
const microVMPrefix = "fc-"

// Limits of the resources of a microVM.
const (
	MicroVMMinMemoryMB = 128 // the guest kernel uses part of it
	MicroVMMaxCPUs     = 32
)

// cpuQuotaPeriod is the same as for the containers in Docker.
const cpuQuotaPeriod = "50ms"

func isMicroVM(id ContainerID) bool {
	return strings.HasPrefix(id, microVMPrefix)
}

// microVMClient sends the requests to the executors in microVMs. When a microVM
// is killed its connections are not closed, and its address is used again: we
// have to be able to drop the idle connections (see Destroy).
var microVMClient = &http.Client{Transport: http.DefaultTransport.(*http.Transport).Clone()}

// FirecrackerFactory runs each container in a Firecracker microVM.
type FirecrackerFactory struct {
	binary string
	kernel string
	dns    string
	images *microVMImages
	runDir string   // with a directory for each microVM
	lock   *os.File // held as long as this process uses runDir

	snapshots *snapshotStore // nil if not enabled

	mu         sync.Mutex // protects what follows
	taps       []*tap     // the least recently used first
	destroying int        // microVMs being destroyed, which still have a tap
	released   *sync.Cond // signals that destroying has decreased
	vms        map[ContainerID]*vm
	refreshed  map[string]bool // images pulled since the node started
}

// A tap is a network interface of the host connected to a microVM.
type tap struct {
	name        string
	host, guest net.IP
	mask        net.IPMask
	lockPath    string
	lock        *os.File // not nil if it is in use
}

type vm struct {
	dir     string
	rootfs  string
	hasCode bool
	opts    ContainerOptions
	tap     *tap
	// snapshot is the name of the snapshot for microVMs like this one; empty
	// if they cannot have one, or this microVM comes from it.
	snapshot string

	process *os.Process   // nil if not started
	exited  chan struct{} // closed when the process exits
}

// InitFirecrackerFactory makes the node able to run microVMs, or returns an
// error if something that they need is missing.
func InitFirecrackerFactory() (*FirecrackerFactory, error) {
	cacheDir, err := os.UserCacheDir()
	if err != nil {
		cacheDir = "/var/cache"
	}
	dir, err := filepath.Abs(config.GetString(config.FIRECRACKER_DIR, filepath.Join(cacheDir, "serverledge", "firecracker")))
	if err != nil {
		return nil, err
	}
	initPath := config.GetString(config.FIRECRACKER_INIT, "")
	if initPath == "" {
		exe, err := os.Executable()
		if err != nil {
			return nil, err
		}
		initPath = filepath.Join(filepath.Dir(exe), "microvm-init")
	}

	ff := &FirecrackerFactory{
		dns:       config.GetString(config.FIRECRACKER_DNS, hostNameServers()),
		vms:       make(map[ContainerID]*vm),
		refreshed: make(map[string]bool),
	}
	ff.released = sync.NewCond(&ff.mu)
	if ff.binary, err = exec.LookPath(config.GetString(config.FIRECRACKER_BINARY, "firecracker")); err != nil {
		return nil, err
	}
	if ff.binary, err = filepath.Abs(ff.binary); err != nil {
		return nil, err
	}
	if ff.kernel, err = filepath.Abs(config.GetString(config.FIRECRACKER_KERNEL, filepath.Join(dir, "vmlinux"))); err != nil {
		return nil, err
	}
	if _, err := os.Stat(ff.kernel); err != nil {
		return nil, fmt.Errorf("no kernel for the microVMs (%s): %w", config.FIRECRACKER_KERNEL, err)
	}
	kvm, err := os.OpenFile("/dev/kvm", os.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("KVM is not available: %w", err)
	}
	_ = kvm.Close()
	if _, err := exec.LookPath("mksquashfs"); err != nil {
		return nil, err
	}
	scope := scopeCommand("", 1)
	if out, err := exec.Command(scope[0], append(scope[1:], "true")...).CombinedOutput(); err != nil {
		return nil, fmt.Errorf("systemd-run cannot limit the CPU of the microVMs: %w: %s", err, strings.TrimSpace(string(out)))
	}
	if ff.images, err = newMicroVMImages(filepath.Join(dir, "images"), initPath); err != nil {
		return nil, err
	}
	if ff.taps, err = findTaps(config.GetString(config.FIRECRACKER_TAP_PREFIX, "sledge"), filepath.Join(dir, "taps")); err != nil {
		return nil, err
	}
	if err := ff.initRunDir(filepath.Join(dir, "run")); err != nil {
		return nil, err
	}

	if config.GetBool(config.FIRECRACKER_SNAPSHOTS_ENABLED, false) {
		maxSize := int64(config.GetInt(config.FIRECRACKER_SNAPSHOTS_MAX_SIZE, 10240)) << 20
		ff.snapshots, err = newSnapshotStore(filepath.Join(dir, "snapshots"), filepath.Join(ff.runDir, "snapshots"), maxSize, ff.binary, ff.kernel)
		if err != nil {
			return nil, err
		}
	}

	fcFactory = ff
	log.Printf("Firecracker enabled, with %d network interfaces for microVMs\n", len(ff.taps))
	// The scheduler only considers memory and CPUs.
	if needed := config.GetInt(config.POOL_MEMORY_MB, 1024) / MicroVMMinMemoryMB; len(ff.taps) < needed {
		log.Printf("WARNING: the memory of the node is enough for %d microVMs, but there are %d network interfaces: "+
			"without a free one, requests are dropped. Create more with scripts/firecracker-net.sh\n", needed, len(ff.taps))
	}
	return ff, nil
}

// lockFile acquires a lock that is released when the returned file is closed,
// or the process exits. It fails if the lock is taken, unless wait is true.
func lockFile(name string, wait bool) (*os.File, error) {
	f, err := os.OpenFile(name, os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, err
	}
	how := syscall.LOCK_EX
	if !wait {
		how |= syscall.LOCK_NB
	}
	for {
		err = syscall.Flock(int(f.Fd()), how)
		if err != syscall.EINTR {
			break
		}
	}
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return f, nil
}

// initRunDir creates the directory for the microVMs of this process in base,
// and removes what is left of the processes that did not terminate properly.
func (ff *FirecrackerFactory) initRunDir(base string) error {
	if err := os.MkdirAll(base, 0755); err != nil {
		return err
	}
	starting, err := lockFile(filepath.Join(base, "lock"), true)
	if err != nil {
		return err
	}
	defer starting.Close()

	entries, err := os.ReadDir(base)
	if err != nil {
		return err
	}
	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		dir := filepath.Join(base, e.Name())
		lock, err := lockFile(filepath.Join(dir, "lock"), false)
		if err != nil {
			continue // another node is running on this host
		}
		killLeftovers(dir)
		if err := os.RemoveAll(dir); err != nil {
			log.Printf("Could not remove %s: %v\n", dir, err)
		}
		_ = lock.Close()
	}

	ff.runDir = filepath.Join(base, shortuuid.New())
	if err := os.Mkdir(ff.runDir, 0700); err != nil {
		return err
	}
	ff.lock, err = lockFile(filepath.Join(ff.runDir, "lock"), false)
	return err
}

// killLeftovers kills the microVMs whose directories are in dir.
func killLeftovers(dir string) {
	pidFiles, _ := filepath.Glob(filepath.Join(dir, "*", "pid"))
	for _, pidFile := range pidFiles {
		content, err := os.ReadFile(pidFile)
		if err != nil {
			continue
		}
		pid, err := strconv.Atoi(string(content))
		if err != nil {
			continue
		}
		// the PID may belong to another process by now
		id := filepath.Base(filepath.Dir(pidFile))
		cmdline, err := os.ReadFile(fmt.Sprintf("/proc/%d/cmdline", pid))
		if err != nil || !strings.Contains(string(cmdline), id) {
			continue
		}
		log.Printf("Killing a microVM left running (PID: %d)\n", pid)
		_ = syscall.Kill(pid, syscall.SIGKILL)
	}
}

// findTaps returns the interfaces created by scripts/firecracker-net.sh: each
// of them has a /30 network, with the host and the microVM.
func findTaps(prefix, lockDir string) ([]*tap, error) {
	if err := os.MkdirAll(lockDir, 0755); err != nil {
		return nil, err
	}
	interfaces, err := net.Interfaces()
	if err != nil {
		return nil, err
	}
	var taps []*tap
	for _, i := range interfaces {
		number, ok := strings.CutPrefix(i.Name, prefix)
		if _, err := strconv.Atoi(number); !ok || err != nil {
			continue
		}
		addresses, err := i.Addrs()
		if err != nil {
			return nil, err
		}
		for _, a := range addresses {
			ipNet, ok := a.(*net.IPNet)
			if !ok || ipNet.IP.To4() == nil {
				continue
			}
			if ones, _ := ipNet.Mask.Size(); ones != 30 {
				continue
			}
			host := ipNet.IP.To4()
			guest := make(net.IP, 4)
			binary.BigEndian.PutUint32(guest, binary.BigEndian.Uint32(host)+1)
			taps = append(taps, &tap{name: i.Name, host: host, guest: guest, mask: ipNet.Mask,
				lockPath: filepath.Join(lockDir, i.Name)})
			break
		}
	}
	if len(taps) == 0 {
		return nil, fmt.Errorf("no network interfaces %s0, %s1, ... for the microVMs: create them with scripts/firecracker-net.sh", prefix, prefix)
	}
	return taps, nil
}

// mac returns the address of the microVM, which the host knows in advance.
func (t *tap) mac() string {
	return net.HardwareAddr(append([]byte{0x06, 0x00}, t.guest...)).String()
}

// hostNameServers returns the name servers of the host that microVMs can use.
func hostNameServers() string {
	for _, file := range []string{"/run/systemd/resolve/resolv.conf", "/etc/resolv.conf"} {
		content, err := os.ReadFile(file)
		if err != nil {
			continue
		}
		var servers []string
		for _, line := range strings.Split(string(content), "\n") {
			fields := strings.Fields(line)
			if len(fields) < 2 || fields[0] != "nameserver" {
				continue
			}
			if ip := net.ParseIP(fields[1]).To4(); ip != nil && !ip.IsLoopback() {
				servers = append(servers, ip.String())
			}
		}
		if len(servers) > 0 {
			return strings.Join(servers, ",")
		}
	}
	return "8.8.8.8,8.8.4.4" // as Docker does
}

// acquireTap returns an interface that no microVM is using, not even those of
// other nodes on this host. If there is none, but some microVMs are being
// destroyed (e.g., evicted to make room for this one), it waits for them.
// It must be called with ff.mu locked.
func (ff *FirecrackerFactory) acquireTap() (*tap, error) {
	for {
		for i, t := range ff.taps {
			if t.lock != nil {
				continue
			}
			lock, err := lockFile(t.lockPath, false)
			if err != nil {
				continue
			}
			t.lock = lock
			ff.taps = append(slices.Delete(ff.taps, i, i+1), t)
			return t, nil
		}
		if ff.destroying == 0 {
			return nil, fmt.Errorf("all the %d network interfaces for microVMs are in use", len(ff.taps))
		}
		ff.released.Wait()
	}
}

func (ff *FirecrackerFactory) get(id ContainerID) (*vm, error) {
	ff.mu.Lock()
	defer ff.mu.Unlock()
	if v, ok := ff.vms[id]; ok {
		return v, nil
	}
	return nil, fmt.Errorf("no microVM %s", id)
}

// Create prepares a microVM, without starting it.
func (ff *FirecrackerFactory) Create(image string, opts *ContainerOptions) (ContainerID, error) {
	if opts.CPUQuota > MicroVMMaxCPUs {
		return "", fmt.Errorf("a microVM can have at most %d CPUs", MicroVMMaxCPUs)
	}
	if config.GetBool(config.FACTORY_REFRESH_IMAGES, false) && !ff.HasImage(image) {
		// if it fails, as with Docker, we may still have an older copy
		if err := ff.PullImage(image); err != nil {
			log.Println(err)
		}
	}
	rootfs, err := ff.images.findOrPull(image)
	if err != nil {
		return "", err
	}

	id := microVMPrefix + strings.ToLower(shortuuid.New())
	v := &vm{dir: filepath.Join(ff.runDir, id), rootfs: rootfs, opts: *opts}
	if err := os.Mkdir(v.dir, 0700); err != nil {
		return "", err
	}
	ff.mu.Lock()
	defer ff.mu.Unlock()
	if v.tap, err = ff.acquireTap(); err != nil {
		_ = os.RemoveAll(v.dir)
		return "", err
	}
	ff.vms[id] = v
	return id, nil
}

// CopyToContainer prepares the disk with the code of the function, given as a
// tar archive: the microVM extracts it when it starts.
func (ff *FirecrackerFactory) CopyToContainer(id ContainerID, content io.Reader, destPath string) error {
	v, err := ff.get(id)
	if err != nil {
		return err
	}
	if path.Clean(destPath) != microvm.CodeDir || v.process != nil {
		return fmt.Errorf("files can only be copied to %s, before the microVM starts", microvm.CodeDir)
	}
	f, err := os.Create(v.codePath())
	if err != nil {
		return err
	}
	n, err := io.Copy(f, content)
	if err == nil {
		const sector = 512
		err = f.Truncate(max(1, (n+sector-1)/sector) * sector)
	}
	v.hasCode = true
	return errors.Join(err, f.Close())
}

// Files in the directory of a microVM. Firecracker runs there, and is given only
// their names: the path is not the same for the microVMs restored from a snapshot.
const (
	codeFile    = "code.tar"
	apiSocket   = "api.sock"
	vsockSocket = "vsock.sock"
)

func (v *vm) codePath() string    { return filepath.Join(v.dir, codeFile) }
func (v *vm) consolePath() string { return filepath.Join(v.dir, "console.log") }

func hostnameOf(id ContainerID) string { return id[:min(len(id), 12)] }

// microVMConfig is the content of the configuration file of Firecracker.
func (ff *FirecrackerFactory) microVMConfig(id ContainerID, v *vm) map[string]any {
	drive := func(id, file string, root bool) map[string]any {
		return map[string]any{"drive_id": id, "path_on_host": file, "is_root_device": root, "is_read_only": true}
	}
	drives := []map[string]any{drive("rootfs", v.rootfs, true)}
	if v.hasCode {
		drives = append(drives, drive("code", codeFile, false))
	}
	// Looking for a keyboard (i8042) would take half a second.
	bootArgs := fmt.Sprintf("console=ttyS0 quiet reboot=k panic=1 i8042.nokbd i8042.noaux i8042.nopnp i8042.nomux "+
		"rootfstype=squashfs init=%s ip=%s::%s:%s:%s:eth0:off %s=%s", microvm.InitPath,
		v.tap.guest, v.tap.host, net.IP(v.tap.mask), hostnameOf(id), microvm.DNSVariable, ff.dns)
	conf := map[string]any{
		"boot-source": map[string]any{"kernel_image_path": ff.kernel, "boot_args": bootArgs},
		"drives":      drives,
		"machine-config": map[string]any{
			"vcpu_count":   vCPUs(v.opts.CPUQuota),
			"mem_size_mib": v.opts.MemoryMB,
		},
		"network-interfaces": []map[string]any{
			{"iface_id": "eth0", "guest_mac": v.tap.mac(), "host_dev_name": v.tap.name},
		},
	}
	if v.snapshot != "" {
		conf["vsock"] = map[string]any{"guest_cid": 3, "uds_path": vsockSocket}
	}
	return conf
}

// vCPUs returns how many CPUs a microVM needs to use up to quota CPUs.
func vCPUs(quota float64) int {
	return max(1, int(math.Ceil(quota)))
}

// scopeCommand returns the beginning of a command that runs a process with a
// limit on the CPU it uses, which does not need any privilege. The name of its
// systemd unit is optional.
func scopeCommand(unit string, quota float64) []string {
	cmd := []string{"systemd-run", "--scope", "--quiet", "--collect",
		"-p", fmt.Sprintf("CPUQuota=%.2f%%", quota*100), "-p", "CPUQuotaPeriodSec=" + cpuQuotaPeriod}
	if unit != "" {
		cmd = append(cmd, "--unit="+unit)
	}
	if os.Geteuid() != 0 {
		cmd = append(cmd, "--user")
	}
	return append(cmd, "--")
}

// Start starts the microVM: from a snapshot, if there is one, or by booting it.
func (ff *FirecrackerFactory) Start(id ContainerID) error {
	v, err := ff.get(id)
	if err != nil {
		return err
	}
	if ff.snapshots != nil && v.opts.Snapshot != nil {
		code := ""
		if v.hasCode {
			code = v.codePath()
		}
		name, err := ff.snapshots.name(&v.opts, v.rootfs, code)
		if err != nil {
			return err
		}
		found, err := ff.restore(id, v, name)
		if found && err == nil {
			return nil
		} else if err != nil {
			log.Printf("Could not restore snapshot %s, booting instead: %v\n", name, err)
			ff.snapshots.failed(name)
			v.kill(id)
			for _, socket := range []string{apiSocket, vsockSocket} {
				_ = os.Remove(filepath.Join(v.dir, socket))
			}
		}
		v.snapshot = name
	}
	return ff.boot(id, v)
}

func (ff *FirecrackerFactory) boot(id ContainerID, v *vm) error {
	conf, err := json.Marshal(ff.microVMConfig(id, v))
	if err != nil {
		return err
	}
	configPath := filepath.Join(v.dir, "config.json")
	if err := os.WriteFile(configPath, conf, 0600); err != nil {
		return err
	}
	api := []string{"--no-api"}
	if v.snapshot != "" {
		api = []string{"--api-sock", apiSocket}
	}
	return ff.launch(id, v, "serverledge-"+id, append(api, "--config-file", configPath)...)
}

// launch starts Firecracker with the given arguments, besides the usual ones.
// The systemd unit must have a new name.
func (ff *FirecrackerFactory) launch(id ContainerID, v *vm, unit string, extraArgs ...string) error {
	console, err := os.Create(v.consolePath())
	if err != nil {
		return err
	}
	defer console.Close() // the process has its own copy

	args := append([]string{ff.binary, "--id", id, "--enable-pci", "--level", "Warn"}, extraArgs...)
	if v.opts.CPUQuota > 0 {
		args = append(scopeCommand(unit, v.opts.CPUQuota), args...)
	}
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Dir = v.dir
	cmd.Stdout, cmd.Stderr = console, console
	// Ctrl-C on the node must not reach the microVMs
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return err
	}
	// systemd-run replaces itself with Firecracker: the PID does not change
	exited := make(chan struct{})
	v.process, v.exited = cmd.Process, exited
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	return os.WriteFile(filepath.Join(v.dir, "pid"), []byte(strconv.Itoa(cmd.Process.Pid)), 0600)
}

// kill kills the process of the microVM, if any, and waits for its end.
func (v *vm) kill(id ContainerID) {
	if v.process == nil {
		return
	}
	if err := v.process.Kill(); err != nil && !errors.Is(err, os.ErrProcessDone) {
		log.Printf("Could not kill microVM %s: %v\n", id, err)
	}
	<-v.exited
	microVMClient.CloseIdleConnections()
}

// Exited returns a channel that is closed when the microVM stops.
func (ff *FirecrackerFactory) Exited(id ContainerID) <-chan struct{} {
	v, err := ff.get(id)
	if err != nil {
		return nil
	}
	return v.exited
}

// Destroy kills the microVM and frees its resources.
func (ff *FirecrackerFactory) Destroy(id ContainerID) error {
	ff.mu.Lock()
	v, ok := ff.vms[id]
	if ok {
		delete(ff.vms, id)
		ff.destroying++
	}
	ff.mu.Unlock()
	if !ok {
		return fmt.Errorf("no microVM %s", id)
	}

	v.kill(id)
	err := os.RemoveAll(v.dir)

	ff.mu.Lock()
	defer ff.mu.Unlock()
	_ = v.tap.lock.Close()
	v.tap.lock = nil
	ff.destroying--
	ff.released.Broadcast()
	return err
}

// HasImage reports whether the root filesystem for an image is available, and
// does not have to be refreshed.
func (ff *FirecrackerFactory) HasImage(image string) bool {
	if _, ok := ff.images.find(image); !ok {
		return false
	}
	if !config.GetBool(config.FACTORY_REFRESH_IMAGES, false) {
		return true
	}
	ff.mu.Lock()
	defer ff.mu.Unlock()
	return ff.refreshed[image]
}

func (ff *FirecrackerFactory) PullImage(image string) error {
	if err := ff.images.pull(image); err != nil {
		return err
	}
	ff.mu.Lock()
	defer ff.mu.Unlock()
	ff.refreshed[image] = true
	return nil
}

func (ff *FirecrackerFactory) GetIPAddress(id ContainerID) (string, error) {
	v, err := ff.get(id)
	if err != nil {
		return "", err
	}
	return v.tap.guest.String(), nil
}

// GetLog returns the output of the microVM on its serial console.
func (ff *FirecrackerFactory) GetLog(id ContainerID) (string, error) {
	v, err := ff.get(id)
	if err != nil {
		return "no logs", err
	}
	content, err := os.ReadFile(v.consolePath())
	if err != nil {
		return "no logs", fmt.Errorf("can't read the logs: %v", err)
	}
	return string(content), nil
}

// GetImageArchitectures does not depend on how the image is run.
func (ff *FirecrackerFactory) GetImageArchitectures(image string) ([]string, error) {
	return (&DockerFactory{ctx: context.Background()}).GetImageArchitectures(image)
}
