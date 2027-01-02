# Configuration #

This page provides a (partial) list of configuration options that can
be specified in Serverledge configuration files.
All the supported configuration keys are defined in `internal/config/keys.go`.

## Configuration files

You can provide a configuration file using YAML or TOML syntax. Depending on the
chosen format, the default file name will be `serverledge-conf.yaml` or
`serverledge-conf.toml`. The file can be either placed in `/etc/serverledge`,
in the user `$HOME` directory, or in the working directory where the server is
started.

Alternatively, you can indicate a specific configuration file when starting the
server:

	$ bin/serverledge <config file>


## Frequently used options

| Configuration key        | Description                                                                                                                                                    | Example value(s)        |
|--------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------|
| `etcd.address`           | Hostname and port of the Etcd server acting as the Global Registry.                                                                                            | `127.0.0.1:2379`        | 
| `api.port`               | Port number for the API server.                                                                                                                                | 1323                    | 
| `cloud.server.url`       | URL prefix for the remote Cloud node API.                                                                                                                      | `http://127.0.0.1:1326` | 
| `factory.images.refresh` | Forces function runtime container images to be pulled from the Internet the first time they are used (to update them), even if they are available on the host (default: `false`). | `true`                  | 
| `factory.images.tag`     | Tag of the images of the [runtimes](./runtimes.md#choosing-the-images) (default: `latest`).                                                                     | `"2027-01"`             | 
| `runtimes.<name>.image`  | Image of a runtime, instead of the default one.                                                                                                                | `my/python314:test`     | 
| `container.pool.memory`  | Maximum amount of memory (in MB) that the container pool can use (must be not greater than the total memory available in the host).                            | 4096                    | 
| `janitor.interval`       | Activation interval (in seconds) for the janitor thread that checks for expired containers.                                                                    | 60                      | 
| `container.expiration`   | Expiration time (in seconds) for idle containers.                                                                                                              | 600                     |
| `registry.area`          | Geographic area where this node is located.                                                                                                                    | `ROME`                  | 
| `registry.udp.port`      | UPD port used for peer-to-peer Edge monitoring.                                                                                                                |                         | 
| `registry.nearby.count` | Number of nodes of the area, the nearest ones, that requests can be offloaded to. | 2 | 
| `scheduler.policy`       | Scheduling policy to use. Possible values: `default`, `localonly`, `edgeonly`, `edgecloud`, `cloudonly`, `probabilistic` (see [here](./offloading.md)). |                         | 
| `scheduler.probabilistic.fallback` | What the `probabilistic` policy does with a request if the action chosen for it is not possible (no room on the node, or no node to offload to): `cloud` (offload it to the remote area), `drop`, or `redraw` (choose again among the other actions). | `cloud` | 
| `lb.fallback` | What the load balancer does with a request if no node has enough free memory and CPUs for it: `drop` (reply 429, as nodes do) or `forward` (send it to the node with the most free CPUs, which can put it in its queue). | `drop` | 
| `firecracker.enabled` | Allows the node to run functions in [Firecracker microVMs](./firecracker.md), besides Docker containers (default: `false`). | `true` | 
| `firecracker.binary` | Path of the Firecracker executable (default: `firecracker`, in the `PATH`). | `/opt/firecracker/firecracker` | 
| `firecracker.kernel` | Path of the uncompressed kernel of the microVMs (default: `vmlinux` in `firecracker.dir`). | `/opt/firecracker/vmlinux` | 
| `firecracker.dir` | Directory for the converted images and the state of the microVMs (default: `~/.cache/serverledge/firecracker`). | `/var/lib/serverledge` | 
| `firecracker.init` | Path of `microvm-init` (default: next to the `serverledge` executable). | `bin/microvm-init` | 
| `firecracker.tap.prefix` | Prefix of the names of the network interfaces for the microVMs (default: `sledge`). | `sledge` | 
| `firecracker.dns` | Name servers for the microVMs (default: those of the host). | `8.8.8.8,8.8.4.4` | 
| `firecracker.snapshots.enabled` | Starts the microVMs from [snapshots](./firecracker.md#snapshots), except those of the functions that exclude it (default: `false`). | `true` | 
| `firecracker.snapshots.max_size` | Disk space (in MB) for all the snapshots of the node together (default: 10240). | `10240` | 

<!-- TODO:
| `container.pool.cpus` ||| 
| `cache.size` ||| 
| `cache.cleanup` ||| 
| `cache.expiration` ||| 
| `scheduler.queue.capacity` ||| 
| `metrics.enabled` ||| 
| `metrics.prometheus.host` ||| 
| `metrics.prometheus.port` ||| 
| `registry.nearby.interval` ||| 
| `registry.monitoring.interval` |||
| `registry.ttl` ||| 
-->
