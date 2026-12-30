//go:build linux

package main

import (
	"bufio"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"unsafe"

	"github.com/serverledge-faas/serverledge/internal/microvm"
	"golang.org/x/sys/unix"
)

// serveIdentity waits for the host to connect through vsock and tell the
// identity of this microVM. It happens after a restore from a snapshot, as all
// the copies start with the identity of the original.
func serveIdentity() error {
	socket, err := unix.Socket(unix.AF_VSOCK, unix.SOCK_STREAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	if err := unix.Bind(socket, &unix.SockaddrVM{CID: unix.VMADDR_CID_ANY, Port: microvm.IdentityPort}); err != nil {
		return errors.Join(err, unix.Close(socket))
	}
	if err := unix.Listen(socket, 1); err != nil {
		return errors.Join(err, unix.Close(socket))
	}
	go func() {
		for {
			conn, peer, err := unix.Accept4(socket, unix.SOCK_CLOEXEC)
			if err != nil {
				continue
			}
			f := os.NewFile(uintptr(conn), "vsock")
			if p, ok := peer.(*unix.SockaddrVM); ok && p.CID == unix.VMADDR_CID_HOST {
				answerIdentity(f, applyIdentity)
			}
			_ = f.Close()
		}
	}()
	return nil
}

// answerIdentity reads an identity from the host, applies it, and confirms.
func answerIdentity(conn io.ReadWriter, apply func(*microvm.Identity) error) {
	var id microvm.Identity
	line, err := bufio.NewReader(conn).ReadBytes('\n')
	if err == nil {
		err = json.Unmarshal(line, &id)
	}
	if err == nil {
		err = apply(&id)
	}
	if err != nil {
		fmt.Printf("microvm-init: could not change identity: %v\n", err)
		_, _ = fmt.Fprintf(conn, "%v\n", err)
		return
	}
	_, _ = fmt.Fprintln(conn, microvm.IdentityOK)
}

func applyIdentity(id *microvm.Identity) error {
	now := unix.NsecToTimeval(id.Time)
	if err := unix.Settimeofday(&now); err != nil {
		return fmt.Errorf("time: %w", err)
	}
	if err := setupNetwork(id); err != nil {
		return err
	}
	if err := unix.Sethostname([]byte(id.Hostname)); err != nil {
		return fmt.Errorf("host name: %w", err)
	}
	return setupNames(id.Hostname, id.DNS)
}

// setupNetwork changes the addresses of eth0 and the default route.
func setupNetwork(id *microvm.Identity) error {
	mac, err := net.ParseMAC(id.MAC)
	if err != nil {
		return err
	}
	socket, err := unix.Socket(unix.AF_INET, unix.SOCK_DGRAM|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(socket)
	ioctl := func(request uintptr, arg unsafe.Pointer) error {
		if _, _, errno := unix.Syscall(unix.SYS_IOCTL, uintptr(socket), request, uintptr(arg)); errno != 0 {
			return errno
		}
		return nil
	}

	// struct ifreq: the name of the interface, and a struct sockaddr
	var ifreq [40]byte
	copy(ifreq[:unix.IFNAMSIZ], "eth0")
	hwaddr := ifreq[unix.IFNAMSIZ:]
	binary.NativeEndian.PutUint16(hwaddr, unix.ARPHRD_ETHER)
	copy(hwaddr[2:], mac)
	if err := ioctl(unix.SIOCSIFHWADDR, unsafe.Pointer(&ifreq)); err != nil {
		return fmt.Errorf("MAC address: %w", err)
	}
	for _, a := range []struct {
		name    string
		request uintptr
		ip      string
	}{{"address", unix.SIOCSIFADDR, id.Address}, {"netmask", unix.SIOCSIFNETMASK, id.Netmask}} {
		clear(ifreq[unix.IFNAMSIZ:])
		if err := putSockaddr(ifreq[unix.IFNAMSIZ:], a.ip); err != nil {
			return err
		}
		if err := ioctl(a.request, unsafe.Pointer(&ifreq)); err != nil {
			return fmt.Errorf("%s: %w", a.name, err)
		}
	}

	// struct rtentry (on 64 bits): destination, gateway and netmask follow the
	// first field. The old route disappeared with the old address, unless the
	// address is the same.
	var route [120]byte
	for _, a := range []struct {
		offset int
		ip     string
	}{{8, "0.0.0.0"}, {24, id.Gateway}, {40, "0.0.0.0"}} {
		if err := putSockaddr(route[a.offset:], a.ip); err != nil {
			return err
		}
	}
	binary.NativeEndian.PutUint16(route[56:], unix.RTF_UP|unix.RTF_GATEWAY)
	if err := ioctl(unix.SIOCADDRT, unsafe.Pointer(&route)); err != nil && !errors.Is(err, unix.EEXIST) {
		return fmt.Errorf("route: %w", err)
	}
	return nil
}

// putSockaddr writes a struct sockaddr_in.
func putSockaddr(b []byte, address string) error {
	ip := net.ParseIP(address).To4()
	if ip == nil {
		return fmt.Errorf("invalid address %q", address)
	}
	binary.NativeEndian.PutUint16(b, unix.AF_INET)
	copy(b[4:8], ip)
	return nil
}
