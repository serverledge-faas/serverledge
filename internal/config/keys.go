package config

// Etcd server hostname
const ETCD_ADDRESS = "etcd.address"

// Where the code of the functions is stored: "etcd" (default), which limits its
// size, or "s3" (any compatible server). All the nodes must use the same store.
const BLOBSTORE_TYPE = "blobstore.type"

// URL of the S3 server (e.g., http://127.0.0.1:9000)
const BLOBSTORE_S3_ENDPOINT = "blobstore.s3.endpoint"

// S3 bucket, which must exist
const BLOBSTORE_S3_BUCKET = "blobstore.s3.bucket"

// S3 region (default: asked to the server)
const BLOBSTORE_S3_REGION = "blobstore.s3.region"

// S3 credentials (default: AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY, in the
// environment)
const BLOBSTORE_S3_ACCESS_KEY = "blobstore.s3.access_key"
const BLOBSTORE_S3_SECRET_KEY = "blobstore.s3.secret_key"

// Directory where the node keeps the code that it has downloaded (default:
// serverledge/blobs in the cache directory of the user)
const BLOBSTORE_CACHE_DIR = "blobstore.cache.dir"

// Disk space for blobstore.cache.dir, in MB (default: 1024)
const BLOBSTORE_CACHE_MAX_SIZE = "blobstore.cache.max_size"

// exposed port for serverledge APIs
const API_PORT = "api.port"
const API_IP = "api.ip"

// Forces runtime container images to be pulled the first time they are used,
// even if they are locally available (true/false).
const FACTORY_REFRESH_IMAGES = "factory.images.refresh"

// Tag of the images of the runtimes (default: container.DefaultImagesTag)
const FACTORY_IMAGES_TAG = "factory.images.tag"

// Settings of each runtime: runtimes.<name>.image replaces its image, and
// ignores factory.images.tag
const RUNTIMES = "runtimes"

// Allows the node to run functions in Firecracker microVMs (default: false)
const FIRECRACKER_ENABLED = "firecracker.enabled"

// Path of the firecracker executable (default: found in the PATH)
const FIRECRACKER_BINARY = "firecracker.binary"

// Directory for the root filesystems and the state of the microVMs
// (default: serverledge/firecracker in the cache directory of the user)
const FIRECRACKER_DIR = "firecracker.dir"

// Path of the uncompressed Linux kernel of the microVMs (default: vmlinux in
// firecracker.dir)
const FIRECRACKER_KERNEL = "firecracker.kernel"

// Path of the microvm-init executable (default: next to the node executable)
const FIRECRACKER_INIT = "firecracker.init"

// Prefix of the names of the network interfaces for the microVMs, followed by
// a number (default: "sledge")
const FIRECRACKER_TAP_PREFIX = "firecracker.tap.prefix"

// Comma-separated addresses of the name servers for the microVMs (default:
// those of the host)
const FIRECRACKER_DNS = "firecracker.dns"

// Starts the microVMs of a function from a snapshot, taken at its first cold
// start on the node (default: false)
const FIRECRACKER_SNAPSHOTS_ENABLED = "firecracker.snapshots.enabled"

// Disk space for all the snapshots together, in MB (default: 10240)
const FIRECRACKER_SNAPSHOTS_MAX_SIZE = "firecracker.snapshots.max_size"

// Amount of memory available for the container pool (in MB)
const POOL_MEMORY_MB = "container.pool.memory"

// CPUs available for the container pool (1.0 = 1 core)
const POOL_CPUS = "container.pool.cpus"

// periodically janitor wakes up and deletes expired containers
const POOL_CLEANUP_PERIOD = "janitor.interval"

// container expiration time
const CONTAINER_EXPIRATION_TIME = "container.expiration"

// After starting a container, the node waits for its executor to accept
// connections, probing it every container.readiness.interval milliseconds
// (default: 5), for at most container.readiness.timeout seconds (default: 30).
const CONTAINER_READINESS_INTERVAL = "container.readiness.interval"
const CONTAINER_READINESS_TIMEOUT = "container.readiness.timeout"

// offloading cache validity time for EdgeOnlypolicy
const OFFLOADING_CACHE_VALIDITY = "offloading.cache.validity"

// local CPU architecture (optional; auto-detected otherwise)
const NODE_ARCHITECTURE = "node.architecture"

// cache capacity
const CACHE_SIZE = "cache.size"

// cache janitor interval (Seconds) : deletes expired items
const CACHE_CLEANUP = "cache.cleanup"

// default expiration time assigned to a cache item (Seconds)
const CACHE_ITEM_EXPIRATION = "cache.expiration"

// the area wich the server belongs to
const REGISTRY_AREA = "registry.area"

// (optional) ID of this node (must be unique in the area!)
const REGISTRY_NODE_ID = "registry.node.id"

// the area that acts as "remote cloud" for this node
const REGISTRY_REMOTE_AREA = "registry.remote.area"

// short period: retrieve information about nearby edge-servers
const REG_NEARBY_INTERVAL = "registry.nearby.interval"

// how many edge-servers of the area, the nearest ones, requests can be offloaded to (default: 2)
const REG_NEARBY_COUNT = "registry.nearby.count"

// long period for general monitoring inside the area
const REG_MONITORING_INTERVAL = "registry.monitoring.interval"

// ArchitectureAwareLb: number of replicas in the HashRing for each physical node
const REPLICAS = "lb.replicas"

// What the load balancer does with a request if no node has enough free memory and CPUs.
// Possible values: "drop" (default: reply 429, as nodes do), "forward" (send it to the node with
// the most free CPUs, which can queue it)
const LB_FALLBACK = "lb.fallback"

// LoadBalancer refresh interval (in seconds)
const LB_REFRESH_INTERVAL = "lb.refresh_interval"

// LoadBalancer working mode (i.e.: "MAB" or "RoundRobin")
const LB_MODE = "lb.mode"

// Select if the load balancer is architecture aware (useful for experiments)
const Arch_AWARENESS = "lb.arch_awareness"

// Policy for the Multi Armed Bandit (MAB) (i.e.: "LinUcb" or "UCB1")
const MAB_POLICY = "mab.policy"

// C value for the UCB1 policy
const MAB_UCB1_C = "mab.ucb1.c"

// Aplha value for the LinUCB policy
const MAB_LINUCB_ALPHA = "mab.linucb.alpha"

// Lambda value for the LinUCB policy, used for the memory penalty of reward
const MAB_LINUCB_LAMBDA = "mab.linucb.lambda"

// port for udp status listener
const LISTEN_UDP_PORT = "registry.udp.port"

// enable metrics system
const METRICS_ENABLED = "metrics.enabled"

// Port used by Prometheus server
const METRICS_PROMETHEUS_PORT = "metrics.prometheus.port"

// Prometheus IP address / hostname
const METRICS_PROMETHEUS_HOST = "metrics.prometheus.host"

// Port used by optional Prometheus Pushgateway
const METRICS_PROMETHEUS_PUSHGATEWAY_PORT = "metrics.prometheus.pushgateway.port"

// Prometheus optional Pushgateway IP address / hostname
const METRICS_PROMETHEUS_PUSHGATEWAY_HOST = "metrics.prometheus.pushgateway.host"

// Interval (in seconds) for metrics retriever
const METRICS_RETRIEVER_INTERVAL = "metrics.retriever.interval"

// Filename to dump retrieved metrics as JSON
const METRICS_DUMP_JSON_FILE = "metrics.dump.json.file"

// Filename to load metrics from JSON
const METRICS_LOAD_JSON_FILE = "metrics.load.json.file"

// Scheduling policy to use
// Possible values: "default", "edgeonly", "edgecloud", "cloudonly", "probabilistic"
const SCHEDULING_POLICY = "scheduler.policy"

// If "edgeonly" policy is set, tries to execute the offloadable functions locally in the case
// where all neighbors won't support the function's runtime architecture
const SCHEDULING_FALLBACK_LOCAL = "scheduler.fallback.local"

// With the "probabilistic" policy, what to do with a request if the action chosen for
// it is not possible: no room on the node, neither in the queue, or no node to offload to.
// Possible values: "cloud" (default: offload it to the remote area, if possible), "drop",
// "redraw" (choose again among the other actions, with the same proportions)
const SCHEDULING_PROBABILISTIC_FALLBACK = "scheduler.probabilistic.fallback"

// Capacity of the queue (possibly) used by the scheduler
const SCHEDULER_QUEUE_CAPACITY = "scheduler.queue.capacity"

// Number of recent events (arrivals and completions of requests) that an external
// controller can read through the API, with the "probabilistic" policy (default: 65536; 0: none)
const SCHEDULER_OBSERVATIONS = "scheduler.observations.capacity"

// Enables tracing
const TRACING_ENABLED = "tracing.enabled"

// Custom output file for traces
const TRACING_OUTFILE = "tracing.outfile"

// Enables the instrumentation for performance studies: timestamps of each
// request in its execution report, and the node event log (see package
// instrument)
const INSTRUMENTATION_ENABLED = "instrumentation.enabled"

// Path of the node event log (JSON lines)
const INSTRUMENTATION_LOG = "instrumentation.log"

// Records the wait and hold time of every acquisition of the node locks in the
// event log (default: true)
const INSTRUMENTATION_LOCKS = "instrumentation.locks"

const WORKFLOW_ALWAYS_SAVE_PROGRESS = "workflow.always_save_progress"

// Workflow offloading policy to use
// Possible values: "disable", "ilp"
const WORKFLOW_OFFLOADING_POLICY = "workflow.offloading.policy"

// Port used by ILP Offloading Policy for solving the ILP formulation
const WORKFLOW_OFFLOADING_POLICY_OPTIMIZER_PORT = "workflow.offloading.policy.optimizer.port"

// IP address / hostname used by ILP Offloading Policy for solving the ILP formulation
const WORKFLOW_OFFLOADING_POLICY_OPTIMIZER_HOST = "workflow.offloading.policy.optimizer.host"

// Number of times a scheduling plan can be reused before being re-computed
const WORKFLOW_OFFLOADING_POLICY_ILP_PLACEMENT_TTL = "workflow.offloading.policy.ilp.placement.ttl"

// Monetary computation cost per region (Map: string -> float)
const WORKFLOW_OFFLOADING_POLICY_REGION_COST = "workflow.offloading.policy.region.cost"

// Weight of objective terms in the ILP offloading policy
const WORKFLOW_OFFLOADING_POLICY_ILP_OBJ_WEIGHT_VIOLATIONS = "workflow.offloading.policy.ilp.obj.violations"
const WORKFLOW_OFFLOADING_POLICY_ILP_OBJ_WEIGHT_DATA_TRANSFERS = "workflow.offloading.policy.ilp.obj.data"
const WORKFLOW_OFFLOADING_POLICY_ILP_OBJ_WEIGHT_COST = "workflow.offloading.policy.ilp.obj.cost"
const WORKFLOW_OFFLOADING_POLICY_ILP_OBJ_WEIGHT_RECLAIMED_MEMORY = "workflow.offloading.policy.ilp.obj.reclaimed"

// Estimated bandwidth between the current node and the data store
const WORKFLOW_OFFLOADING_POLICY_NODE_TO_DATA_STORE_BANDWIDTH = "workflow.offloading.policy.node2datastore.bandwidth"

// Estimated bandwidth between cloud nodes and the data store
const WORKFLOW_OFFLOADING_POLICY_CLOUD_TO_DATA_STORE_BANDWIDTH = "workflow.offloading.policy.cloud2datastore.bandwidth"

const WORKFLOW_OFFLOADING_POLICY_EDGE_TO_EDGE_BANDWIDTH = "workflow.offloading.policy.edge_to_edge_bandwidth"

// Utilization threshold for the threshold-based offloading policy
const WORKFLOW_THRESHOLD_BASED_POLICY_THRESHOLD = "workflow.offloading.policy.threshold"

// Max number of tasks offloaded at once in the threshold-based offloading policy
const WORKFLOW_THRESHOLD_BASED_POLICY_MAX_OFFLOADED = "workflow.offloading.policy.threshold.offloaded.max"

// For profiling: save function input to file
const WORKFLOW_SAVE_FUNCTION_INPUT_TO_FILE = "workflow.profiling.saveinput"

const LOAD_BALANCER_POLICY = "loadbalancer.policy"
const LOAD_BALANCER_TARGET_UPDATE_INTERVAL = "loadbalancer.targets.interval"
