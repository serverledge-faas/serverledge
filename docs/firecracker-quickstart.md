# Quick start: Firecracker microVMs and snapshots

This guide runs the same function in a Docker container, in a microVM that boots, and in a
microVM restored from a snapshot, on one machine. How everything works is described
[here](./firecracker.md).

Run all the commands from the root of the repository, in the **same terminal**, except the node (step 4),
which needs its own.

## 1. Prerequisites

Set these paths to your Firecracker executable and guest kernel ([where to get them](./firecracker.md#setting-up-a-node)):

```sh
export FC=~/Dev/firecracker-quickstart/firecracker
export KERNEL=~/Dev/firecracker-quickstart/vmlinux
export DEMO=~/serverledge-fc-demo
mkdir -p $DEMO
```

Check that nothing is missing. This must print `ready`:

```sh
test -r /dev/kvm -a -w /dev/kvm && command -v mksquashfs docker systemd-run && $FC --version | head -1 && file -L $KERNEL && echo ready
```

## 2. Build

```sh
make
docker build -t grussorusso/serverledge-python314 -f images/python314/Dockerfile .
```

The image must be rebuilt, because snapshots need the new Python executor. With an older image everything
works, but no snapshot is taken.

## 3. Network interfaces (root)

Each microVM needs a network interface. This creates 32 of them:

```sh
sudo scripts/firecracker-net.sh up 32
```

What it changes on your machine:

- interfaces `sledge0` to `sledge31`, with addresses in `10.231.0.0/16`;
- one nftables table, `serverledge_sledge`, for NAT;
- two rules in Docker's `DOCKER-USER` chain;
- if firewalld is running, the interfaces are added to its `trusted` zone;
- IPv4 forwarding is enabled, if it is not (Docker normally does it already).

Nothing is permanent: `sudo scripts/firecracker-net.sh down` removes everything (except IPv4
forwarding), and so does a reboot.

## 4. Start the node

Start etcd (skip this if you already have one on port 2379), and write a configuration:

```sh
scripts/start-etcd.sh
```

```sh
cat > $DEMO/fc-demo.yaml <<EOF
api.port: 1323
container.pool.memory: 4096
# Instances are removed after 3 s, to see many cold starts
container.expiration: 3
janitor.interval: 1
firecracker.enabled: true
firecracker.binary: $FC
firecracker.kernel: $KERNEL
firecracker.dir: $DEMO/firecracker
firecracker.snapshots.enabled: true
EOF
echo "bin/serverledge $DEMO/fc-demo.yaml"
```

Run the printed command **in a second terminal**, from the root of the repository, and leave it running. It should print:

```
Firecracker enabled, with 32 network interfaces for microVMs
```

## 5. Create the functions

The function returns something about the instance that runs it:

```sh
cat > $DEMO/demo.py <<'EOF'
import os, platform, random, socket, time, uuid

LOADED = uuid.uuid4().hex[:8]  # computed once, when the code is loaded

def handler(params, context):
    time.sleep(float(params.get("sleep", 0)))
    return " ".join([socket.gethostname()[:8], "kernel=" + platform.release(),
                     "loaded=" + LOADED, "random=%.4f" % random.random(),
                     "uuid=" + uuid.uuid4().hex[:8], time.strftime("%H:%M:%S")])
EOF
```

Create it three times, changing only what isolates it:

```sh
create() { bin/serverledge-cli create -f "$1" --runtime python314 --handler demo.handler --src $DEMO/demo.py --memory 128 "${@:2}"; }
create demo-docker
create demo-boot --sandbox firecracker --no-snapshot
create demo-snap --sandbox firecracker
```

## 6. Compare the cold starts

```sh
call() { bin/serverledge-cli invoke -f "$1" "${@:2}" | grep -E '"(Result|ResponseTime|IsWarmStart)"' || echo "failed: see the output of the node"; }
for f in demo-docker demo-boot demo-snap; do echo "== $f (first)"; call $f; done
sleep 6
for i in 1 2 3; do
  for f in demo-docker demo-boot demo-snap; do echo "== $f"; call $f; done
  sleep 6
done
```

What to look for:

- The first round is slower: the image is converted for the microVMs, and the snapshot of `demo-snap` is taken.
- Then `ResponseTime` (in seconds) of `demo-snap` should be the lowest: on the machine used to test this guide, 0.03,
  against 0.17 of `demo-docker` and 0.22 of `demo-boot`. All the starts are cold (`"IsWarmStart": false`).
- `kernel=` is that of your machine for Docker, and that of the guest for the microVMs.
- `loaded=` changes at each cold start of `demo-docker` and `demo-boot`, but never for `demo-snap`: its code was
  loaded once, before the snapshot.

The snapshot is here:

```sh
du -sh $DEMO/firecracker/snapshots/*
```

## 7. Many copies of the same snapshot

Ten requests at the same time, so ten microVMs:

```sh
for i in $(seq 10); do call demo-snap -p sleep:1 | grep Result & done; wait
```

Hostname, `random` and `uuid` are different in each copy, and the time (UTC) is right. `loaded` is the same: this is why random
seeds, connections and temporary credentials should be created in the handler, or the function excluded
with `--no-snapshot`.

## 8. Update and delete

An update removes the old snapshot, so the old code is never restored:

```sh
sed -i 's/"kernel="/"NEW-CODE kernel="/' $DEMO/demo.py
create demo-snap --sandbox firecracker --update
call demo-snap
sleep 6
call demo-snap
```

Both answers must contain `NEW-CODE`. Deleting the function deletes its snapshot, too:

```sh
bin/serverledge-cli delete -f demo-snap
ls $DEMO/firecracker/snapshots
```

## 9. PyTorch (optional)

The advantage is larger when a function loads large libraries. The image takes about 1 GB:

```sh
docker build -t grussorusso/serverledge-python314torch -f images/python314torch/Dockerfile .
echo '{"x": [5.1, 3.5, 1.4, 0.2]}' > $DEMO/x.json
torch() { bin/serverledge-cli create -f "$1" --runtime python314torch --handler torch_inference.handler --src examples/torch_inference.py --memory 1024 "${@:2}"; }
torch torch-docker
torch torch-boot --sandbox firecracker --no-snapshot
torch torch-snap --sandbox firecracker
for round in first second third; do
  for f in torch-docker torch-boot torch-snap; do echo "== $f ($round)"; call $f -j $DEMO/x.json; done
  sleep 6
done
```

On the machine used to test this guide, after the first round: 0.04 s from the snapshot, 0.9 in Docker, 1.4 for the
microVM that boots. The first start of `torch-boot` took 16 s, because it includes the conversion of the image.

## 10. Clean up

Delete the functions, and stop the node with Ctrl-C in its terminal:

```sh
for f in demo-docker demo-boot torch-docker torch-boot torch-snap; do bin/serverledge-cli delete -f $f; done
```

Then remove everything else. `stop-etcd.sh` deletes the etcd container and its data: skip it if you were already using that etcd.

```sh
sudo scripts/firecracker-net.sh down
scripts/stop-etcd.sh
rm -r $DEMO
```

## If something goes wrong

| Problem | Solution |
|---|---|
| `Cannot enable Firecracker` when the node starts | The message says what is missing: often the interfaces, which do not survive a reboot (step 3). |
| `demo-snap` is as slow as `demo-boot` | Look for `snapshot` in the output of the node. If the image has no `/load`, rebuild it (step 2) and delete `$DEMO/firecracker/images/refs`, so that the node converts it again. |
| Requests are dropped | Not enough memory or interfaces for the instances: wait for the idle ones to expire, or create more interfaces. |
| A function has no outbound network | Another firewall may block the interfaces: check its rules for `sledge*`. |
