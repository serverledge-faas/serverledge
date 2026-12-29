# Firecracker microVMs

By default, function instances are Docker containers. A node can also run them in
[Firecracker](https://firecracker-microvm.github.io/) microVMs, each with its own
kernel. The choice is made for each function, so both kinds of instances can run
on the same node:

	bin/serverledge-cli create -f myfunc --runtime python314 --handler inc.handler \
	    --src examples/inc.py --memory 128 --cpu 0.5 --sandbox firecracker

(`"Sandbox": "firecracker"` in the [API](./api.md)). Runtimes, custom images and
invocations are the same as with Docker.

> **Not hardened for untrusted code:** Firecracker runs without its `jailer`, as
> the same user as Serverledge, and microVMs can reach the services of the host,
> as containers can. See the [recommendations of the project](https://github.com/firecracker-microvm/firecracker/blob/main/docs/prod-host-setup.md).

## Setting up a node

You need Linux with KVM (read and write access to `/dev/kvm`), systemd,
`mksquashfs` (package `squashfs-tools`), and:

1. **Firecracker**: a [release](https://github.com/firecracker-microvm/firecracker/releases)
   (tested with v1.19.0).
2. **A guest kernel**, uncompressed, with these features built in (not as modules):
   squashfs with zstd, overlayfs, tmpfs, devtmpfs, virtio block and network devices
   over PCI, and `CONFIG_IP_PNP`. The kernels of the Firecracker CI, meant for tests,
   have them: see the [getting started guide](https://github.com/firecracker-microvm/firecracker/blob/main/docs/getting-started.md).
3. **`bin/microvm-init`**, built by `make`: it runs in the microVMs.
4. **Network interfaces**, one for each microVM. This is the only step that needs
   root, and it has to be repeated after a reboot:

		sudo scripts/firecracker-net.sh up 32

   This also enables IPv4 forwarding and NAT, for outbound connections, and adds the
   interfaces to the `trusted` zone of firewalld (if used).
   `sudo scripts/firecracker-net.sh down` removes everything, except that forwarding
   stays enabled.

Then, in the configuration of the node:

	firecracker.enabled: true
	firecracker.binary: /path/to/firecracker
	firecracker.kernel: /path/to/vmlinux

If something is missing, the node does not start. The other options are listed
[here](./configuration.md).

## How it works

- **Images.** The first time an image is used, it is converted to a read-only
  squashfs filesystem, shared by all its microVMs. The image comes from the local Docker
  daemon, if it has it, or from the registry. The result is kept in
  `firecracker.dir`: an image that changes later is converted again only with
  `factory.images.refresh` or `prewarm --force_pull`, which use the version in the
  registry. After rebuilding an image locally, delete `<firecracker.dir>/images/refs`.
- **Boot.** `microvm-init` mounts a writable layer in memory, extracts the code of the
  function in `/app`, and runs the command of the image.
- **CPU.** `CPUDemand` is rounded up to get the number of virtual CPUs, and a cgroup
  limits the microVM to the exact value (through `systemd-run`, as a user service if
  Serverledge is not run by root; then, if it is started at boot, its user needs
  `loginctl enable-linger`). Without a `CPUDemand`, there is one CPU and no other limit,
  while a container could use all the CPUs of the node.
- **Memory.** `MemoryMB` is the memory of the microVM, at least 128. It includes the guest
  kernel and all the files written by the function, code included, which can use up to
  half of it. The memory of the Firecracker process itself is not accounted.
  What is left caches the files of the image: functions that load large libraries (e.g.,
  with `python312ml`) start faster with more memory than they need in a container.
- **Network.** Each microVM needs a free interface, but the scheduler only knows about
  memory and CPUs: create at least `container.pool.memory` / 128 interfaces, otherwise
  requests may be dropped (the node warns about it when it starts). Nodes on the same host
  can share the interfaces, if they have the same `firecracker.dir`.
- **Offloading.** Nodes [register](./registry.md) their support for Firecracker, and functions that
  need it are only offloaded to them. They never fall back to Docker. Nodes with a version of
  Serverledge without Firecracker ignore `Sandbox`, and would use Docker: update all of them
  first.

## Tests

The tests with real microVMs are skipped unless there are interfaces and a kernel:

	SERVERLEDGE_TEST_KERNEL=/path/to/vmlinux SERVERLEDGE_TEST_FIRECRACKER=/path/to/firecracker \
	    go test ./internal/container -run MicroVM -v
