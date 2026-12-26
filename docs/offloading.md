# Probabilistic offloading

With `scheduler.policy: probabilistic`, a node keeps a share of the requests of
each function (and, if set, QoS class) and offloads the others to the remote area
(`registry.remote.area`) or to its peers, the nodes in its own area.
The node only applies the shares: they are set through its API, usually by an
external *controller*, which can read the recent arrivals and completions from
the same API and use any method to choose them.

For each request that can be offloaded (`CanDoOffloading: true` in the
invocation; it is `false` if missing):

1. its function's shares decide, at random, whether it stays on the node, is
   offloaded to the remote area or to a peer, or is dropped;
2. if it stays, it is served as by the `default` policy: a warm container, a new
   one, or a place in the queue (`scheduler.queue.capacity`);
3. if what was decided is not possible, because there is no room on the node or no
   suitable node to offload to, `scheduler.probabilistic.fallback` decides.

The fallback is one of:

- `cloud` (default): the request is offloaded to the remote area, or dropped if it
  has no suitable node;
- `drop`: it is dropped;
- `redraw`: the choice is repeated among the other actions, in proportion to their
  shares. With `local: 0.5, cloud: 0.1, edge: 0.3` (and 0.1 dropped), a request that
  finds the node full is offloaded to the remote area with probability 0.2 and to a
  peer with 0.6, and is dropped with 0.2. If no other action has a share, the
  request is dropped, unless it is for lack of room on the node: then it is
  offloaded to the remote area, if possible.

The peer is one of the `registry.nearby.count` nearest (default: 2), among those
that can run the function and have enough memory, drawn with probabilities
proportional to the memory that running functions do not use. Nodes ask their
peers for it every `registry.nearby.interval` seconds. A request is offloaded
once: the node that receives it executes or drops it.

A function without valid shares keeps all its requests, so the fallback applies
only to those that do not fit. This is the case of a function created after the
last update, of all the functions before the first one, and of all of them when
the shares expire because the controller has stopped.

A request that must not be offloaded, for its `CanDoOffloading` or because it
comes from a peer, stays on the node when the choice is to offload it, and is
dropped if there is no room. With `redraw`, it is executed or dropped, in
proportion to these two shares.

Some special cases:

| Shares | Fallback | Requests are |
|---|---|---|
| `local: 1` | `cloud` | offloaded only when the node is full |
| `local: 1` | `drop` | never offloaded |
| `cloud: 1` | `drop` | all executed in the remote area |
| `edge: 1` | `drop` | all executed by the peers |
| `local: 0.7` | `drop` | never offloaded; 30% are dropped anyway |

## API

These calls change how the node behaves and, as the rest of the API, are not
authenticated: the API must be reachable only from trusted networks. With another
policy they return `404`.

### `PUT /offloading/probabilities`

Replaces the shares of **all** the functions, at once.

    {
        "shares": [
            {"function": "isprime", "local": 0.7, "cloud": 0.3},
            {"function": "hello", "local": 1, "cloud": 0}
        ],
        "ttl": 180
    }

An entry may have a `class`, the `QoSClass` of the invocation (0 if missing). It is
then for the requests of that class only, and an entry of the same function
without `class` is for all its other classes:

    {"function": "isprime", "class": 1, "local": 1, "cloud": 0},
    {"function": "isprime", "local": 0.2, "cloud": 0.8}

The class counts only for this choice: the requests that stay on the node share
its containers and queue, without priorities.

`local`, `cloud` and `edge` (the peers) are 0 if missing, and their sum is 1 at
most; the rest is dropped. After `ttl` seconds (default: 180) the shares are no
longer valid; with `"ttl": -1` they are until the next update, or until the node
restarts, for static shares without a controller. If anything is wrong the answer is `400` and nothing changes.

### `GET /offloading/probabilities`

Returns the shares in use, in the same format; `ttl` is the time left, or -1.

### `GET /offloading/observations?since=N`

Returns the last events of the node, numbered in order: arrivals (before any
decision on them) and completions. Times are Unix nanoseconds.

    {
        "epoch": 1766750000000000000, "now": 1766750060000000000,
        "since": 120, "next": 123,
        "arrivals": [{"function": "isprime", "class": 0, "time": 1766750059000000000}],
        "completions": [
            {"function": "isprime", "class": 0, "outcome": "executed", "warm": true,
             "arrival": …, "acquired": …, "ready": …, "exec_start": …, "exec_end": …},
            {"function": "isprime", "class": 0, "outcome": "offloaded", "target": "cloud", "arrival": …,
             "duration": 0.12, "init_time": 0.01, "latency": 0.05}
        ]
    }

- To read everything once, pass the last `next` as `since`. If the answer has a
  higher `since`, the events between were overwritten: the node keeps the last
  `scheduler.observations.capacity` (default: 65536).
- A different `epoch` means that the node has restarted: the numbers start again
  from 0.
- The node keeps them in memory: about 200 bytes per request, 6.5 MB when the default
  capacity (some 32000 requests) is full.
- For an executed request, `acquired - arrival` is the time in the queue,
  `ready - acquired` that of the cold start, `exec_end - exec_start` that of the
  execution. (`InitTime` in the response to the client includes the queue.)
- For an offloaded request, `target` is `cloud` or `edge`; `duration` and `init_time` (seconds) come from the
  remote node, and `latency` is the rest of the time spent. They are missing for
  asynchronous requests. `failed` is true for those without a result.

### `GET /function?details=true`

Returns name, runtime, memory, CPU demand, maximum concurrency, architectures and
version of all the functions, instead of their names only.

## Example

`examples/offloading_controller.py` is a small controller: it offloads the same
share of every function when the arrivals need more CPU than a target.
