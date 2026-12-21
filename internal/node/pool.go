package node

import (
	"cmp"
	"errors"
	"fmt"
	"log"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/serverledge-faas/serverledge/internal/container"
	"github.com/serverledge-faas/serverledge/internal/function"
	"github.com/serverledge-faas/serverledge/internal/instrument"
)

type ContainerPool struct {
	// for better efficiently we now use slices here instead of linked lists
	busy []*container.Container
	idle []*container.Container
	// containers created from a function definition older than minVersion
	// (see function.Function.Version) are stale: they are not reused, and
	// they are removed when they become idle.
	minVersion int64
}

// isStale reports whether a container of this pool must not be reused.
func (fp *ContainerPool) isStale(c *container.Container) bool {
	return c.Discard || c.FunctionVersion < fp.minVersion
}

var NoWarmFoundErr = errors.New("no warm container is available")

// GetContainerPool retrieves (or creates) the container pool for a function.
func GetContainerPool(f *function.Function) *ContainerPool {
	if fp, ok := LocalResources.containerPools[f.Name]; ok {
		return fp
	}

	fp := newContainerPool()
	LocalResources.containerPools[f.Name] = fp
	return fp
}

func (fp *ContainerPool) popIdleContainer() (*container.Container, bool) {
	n := len(fp.idle)
	if n == 0 {
		return nil, false
	}
	// LIFO (maybe better for cache locality)
	c := fp.idle[n-1]

	fp.idle[n-1] = nil      // to favor garbage collection
	fp.idle = fp.idle[:n-1] // pop the slice

	return c, true
}

func (fp *ContainerPool) getReusableContainer(maxConcurrency int16) (*container.Container, bool) {
	for _, elem := range fp.busy {
		c := elem
		if c.RequestsCount < maxConcurrency && !fp.isStale(c) {
			return c, true
		}
	}

	return nil, false
}

func newContainerPool() *ContainerPool {
	return &ContainerPool{
		busy: make([]*container.Container, 0, 10),
		idle: make([]*container.Container, 0, 10),
	}
}

// acquireNewMemory acquires mem MB, evicting idle containers if needed, and
// returns the number of containers evicted.
func acquireNewMemory(mem int64, forWarmPool bool) (bool, int) {
	if LocalResources.AvailableMemory() < mem {
		return false, 0
	}

	evicted := 0
	if LocalResources.FreeMemory() < mem {
		n, err := dismissContainer(mem - LocalResources.FreeMemory())
		if err != nil {
			return false, 0
		}
		evicted = n
	}

	if forWarmPool {
		LocalResources.warmPoolUsedMem += mem
	} else {
		LocalResources.busyPoolUsedMem += mem
	}

	return true, evicted
}

// acquireWarmContainer acquires a warm container for a given function (if any).
// A warm container is in running/paused state and has already been initialized
// with the function code.
// The function returns an error if either:
// (i) the warm container does not exist
// (ii) there are not enough resources to start the container
func acquireWarmContainer(f *function.Function) (*container.Container, error) {
	defer instrument.Lock(&LocalResources, "resources", "acquire_warm").Unlock()

	fp := GetContainerPool(f)

	if f.MaxConcurrency > 1 {
		// 1. try to reuse a running container
		c, found := fp.getReusableContainer(f.MaxConcurrency)
		if found {
			c.RequestsCount += 1
			log.Printf("Re-Using busy %s for %s. ", c.ID, f)
			return c, nil
		}
	}

	// 2. try to pick a idle container
	n := len(fp.idle)
	if n == 0 {
		return nil, NoWarmFoundErr
	}
	// check the resources before taking the container out of the idle pool
	if LocalResources.AvailableCPUs() < fp.idle[n-1].CPUDemand {
		//log.Printf("Not enough CPU to start a warm container for %s", f)
		return nil, OutOfResourcesErr
	}
	c, _ := fp.popIdleContainer()

	// We account the resources of the container, which may differ from
	// those of f if the function has been updated meanwhile.
	LocalResources.busyPoolUsedMem += c.MemoryMB
	LocalResources.warmPoolUsedMem -= c.MemoryMB
	LocalResources.usedCPUs += c.CPUDemand

	// add container to the busy pool
	c.RequestsCount = 1
	fp.busy = append(fp.busy, c)

	log.Printf("Using warm %s for %s. Now: %v", c.ID, f, &LocalResources)
	return c, nil
}

func AcquireContainer(f *function.Function, onlyIfWarm bool) (*container.Container, bool, error) {
	c, err := acquireWarmContainer(f)
	if err == nil {
		return c, true, nil
	} else if !errors.Is(err, NoWarmFoundErr) {
		return nil, true, err
	}

	if onlyIfWarm {
		return nil, false, NoWarmFoundErr
	}

	// Cold start required
	if !AcquireResourcesForNewContainer(f, false) {
		return nil, false, OutOfResourcesErr
	}
	c, err = NewContainerWithAcquiredResources(f, false, false)
	return c, false, err
}

// HandleCompletion releases a container after an execution. If discard is
// true (e.g., the container is broken), the container is not reused, and it is
// removed once no request is running on it. The same happens to containers
// running an outdated function definition.
func HandleCompletion(cont *container.Container, f *function.Function, discard bool) {
	defer instrument.Lock(&LocalResources, "resources", "release").Unlock()

	if discard {
		cont.Discard = true
	}

	if cont.RequestsCount <= 0 {
		log.Printf("Container %s released more times than acquired (RequestsCount=%d); ignoring.", cont.ID, cont.RequestsCount)
		return
	}

	cont.RequestsCount--
	if cont.RequestsCount == 0 {
		// the container is now idle and must be moved to the warm pool
		// (or removed)
		fp := GetContainerPool(f)
		// Search the container index in the slice
		idx := -1
		for i, c := range fp.busy {
			if c == cont { // with slices, we can compare pointers
				idx = i
				break
			}
		}

		if idx == -1 {
			log.Println("Failed to release a container! Not found in busy pool.")
			return
		}

		// swap then pop from the slice. This way we don't have to
		lastIdx := len(fp.busy) - 1
		fp.busy[idx] = fp.busy[lastIdx] // swap between last element and the one we want to delete
		fp.busy[lastIdx] = nil          // nil to favor garbage collection
		fp.busy = fp.busy[:lastIdx]     // pop the slice

		if fp.isStale(cont) {
			log.Printf("Removing container %s (discarded: %v, function version %d < %d)", cont.ID, cont.Discard, cont.FunctionVersion, fp.minVersion)
			instrument.ContainerChange("stale", cont.ID, f.Name, cont.MemoryMB)
			LocalResources.usedCPUs -= cont.CPUDemand
			LocalResources.busyPoolUsedMem -= cont.MemoryMB
			destroyAsync([]*container.Container{cont})
			return
		}

		// finally, we add the container to the idle pool
		cont.ExpirationTime = newExpirationTime()
		fp.idle = append(fp.idle, cont)

		LocalResources.usedCPUs -= cont.CPUDemand
		LocalResources.busyPoolUsedMem -= cont.MemoryMB
		LocalResources.warmPoolUsedMem += cont.MemoryMB
	}
}

func AcquireResourcesForNewContainer(fun *function.Function, forWarmPool bool) bool {
	ok, _ := AcquireResourcesEvicting(fun, forWarmPool)
	return ok
}

// AcquireResourcesEvicting is AcquireResourcesForNewContainer, and also
// returns the number of idle containers evicted to free memory.
func AcquireResourcesEvicting(fun *function.Function, forWarmPool bool) (bool, int) {
	defer instrument.Lock(&LocalResources, "resources", "reserve").Unlock()

	if LocalResources.AvailableCPUs() < fun.CPUDemand {
		return false, 0
	}
	ok, evicted := acquireNewMemory(fun.MemoryMB, forWarmPool)
	if !ok {
		return false, 0
	}

	if forWarmPool {
		LocalResources.creatingWarmMem += fun.MemoryMB
	} else {
		LocalResources.usedCPUs += fun.CPUDemand
		LocalResources.creatingBusyMem += fun.MemoryMB
		LocalResources.creatingCPUs += fun.CPUDemand
	}
	return true, evicted
}

// newExpirationTime returns the expiration time of a container that becomes
// idle now.
func newExpirationTime() int64 {
	d := time.Duration(config.GetInt(config.CONTAINER_EXPIRATION_TIME, 600)) * time.Second
	return time.Now().Add(d).UnixNano()
}

// endCreation accounts for the end of the creation of a container whose
// resources were acquired with AcquireResourcesForNewContainer(fun,
// forWarmPool). If the creation failed, the resources are released.
// It must be called with LocalResources locked.
func endCreation(fun *function.Function, forWarmPool bool, failed bool) {
	if forWarmPool {
		LocalResources.creatingWarmMem -= fun.MemoryMB
		if failed {
			LocalResources.warmPoolUsedMem -= fun.MemoryMB
		}
	} else {
		LocalResources.creatingBusyMem -= fun.MemoryMB
		LocalResources.creatingCPUs -= fun.CPUDemand
		if failed {
			LocalResources.busyPoolUsedMem -= fun.MemoryMB
			LocalResources.usedCPUs -= fun.CPUDemand
		}
	}
}

// NewContainerWithAcquiredResources spawns a new container for the given
// function, assuming that the required CPU and memory resources have been
// already been acquired, with AcquireResourcesForNewContainer(fun, startAsIdle).
// If the creation fails, the resources are released.
func NewContainerWithAcquiredResources(fun *function.Function, startAsIdle bool, forceImagePull bool) (*container.Container, error) {
	cont, err := container.CreateContainer(fun, forceImagePull)

	if err != nil {
		log.Printf("Failed container creation: %v\n", err)
	}

	defer instrument.Lock(&LocalResources, "resources", "created").Unlock()
	endCreation(fun, startAsIdle, err != nil)
	if err != nil {
		return nil, err
	}

	fp := GetContainerPool(fun)
	if startAsIdle {
		if fp.isStale(cont) {
			// the function has been updated meanwhile
			LocalResources.warmPoolUsedMem -= cont.MemoryMB
			instrument.ContainerChange("stale", cont.ID, fun.Name, cont.MemoryMB)
			destroyAsync([]*container.Container{cont})
			return nil, fmt.Errorf("function %s updated during container creation", fun.Name)
		}
		cont.ExpirationTime = newExpirationTime()
		fp.idle = append(fp.idle, cont)
	} else {
		cont.RequestsCount = 1
		fp.busy = append(fp.busy, cont) // We immediately mark it as busy
	}

	return cont, nil
}

// NewContainerWithAcquiredResourcesAsync is like NewContainerWithAcquiredResources
// (for a busy container), but creates the container in the background. Then,
// it calls either okCallback or errCallback (after releasing the resources),
// without holding LocalResources.
func NewContainerWithAcquiredResourcesAsync(fun *function.Function, okCallback func(cont *container.Container), errCallback func(e error)) {
	go func() {
		cont, err := container.CreateContainer(fun, false)

		h := instrument.Lock(&LocalResources, "resources", "created_async")
		endCreation(fun, false, err != nil)
		if err == nil {
			cont.RequestsCount = 1
			fp := GetContainerPool(fun)
			fp.busy = append(fp.busy, cont) // We immediately mark it as busy
		}
		h.Unlock()

		if err != nil {
			log.Printf("Failed container creation: %v\n", err)
			errCallback(err)
			return
		}
		okCallback(cont)
	}()
}

type itemToDismiss struct {
	cont     *container.Container
	pool     *ContainerPool
	memory   int64
	function string
}

// removeContainerFromIdle removes a specific container from the idle pool,
// keeping the others in order (the last one is the most recently used).
func (fp *ContainerPool) removeContainerFromIdle(target *container.Container) bool {
	i := slices.Index(fp.idle, target)
	if i < 0 {
		return false
	}
	fp.idle = slices.Delete(fp.idle, i, i+1) // also clears the freed element
	return true
}

// pendingDestroys tracks the containers being destroyed in the background.
var pendingDestroys sync.WaitGroup

// destroyAsync removes the given containers in the background.
// The caller must have already removed them from the pools and released their
// resources: the Docker daemon may take hundreds of milliseconds to remove a
// container, and we must not hold LocalResources meanwhile.
func destroyAsync(conts []*container.Container) {
	for _, c := range conts {
		pendingDestroys.Add(1)
		go func(id container.ContainerID) {
			defer pendingDestroys.Done()
			if err := container.Destroy(id); err != nil {
				log.Printf("Error while destroying container %s: %v\n", id, err)
			}
		}(c.ID)
	}
}

// dismissContainer attempts to free memory by dismissing idle containers.
// It works in 2 phases: research (collect candidates) and cleanup (release them).
// The least recently used containers go first, whatever their function.
// Containers are actually dismissed only if they free enough memory for the new function/container.
// It must be called with LocalResources locked. Dismissed containers are
// accounted as free immediately and destroyed asynchronously. It returns the
// number of containers dismissed.
func dismissContainer(requiredMemoryMB int64) (int, error) {
	log.Printf("Trying to dismiss containers to free up at least %d MB", requiredMemoryMB)

	// Phase 1: Research
	// Collect the idle containers of all the functions and pick the ones that
	// have been idle the longest. (Taking them in the map order would favor
	// some functions: Go starts from a random slot, not from a random key.)
	var candidates []itemToDismiss
	for name, funPool := range LocalResources.containerPools {
		for _, cont := range funPool.idle {
			candidates = append(candidates,
				itemToDismiss{cont: cont, pool: funPool, memory: cont.MemoryMB, function: name})
		}
	}
	// The keep-alive is the same for all, so the first to expire is the least
	// recently used.
	slices.SortFunc(candidates, func(a, b itemToDismiss) int {
		return cmp.Compare(a.cont.ExpirationTime, b.cont.ExpirationTime)
	})

	var cleanedMB int64 = 0
	n := 0
	for n < len(candidates) && cleanedMB < requiredMemoryMB {
		cleanedMB += candidates[n].memory
		n++
	}
	if cleanedMB < requiredMemoryMB {
		// if we would not free enough memory, there's no point in dismissing anything
		log.Printf("Not enough containers to free up at least %d MB (avail to dismiss: %d)", requiredMemoryMB, cleanedMB)
		return 0, errors.New("not enough containers to free up memory")
	}

	// Phase 2: Cleanup
	dismissed := make([]*container.Container, 0, n)
	for _, item := range candidates[:n] {
		if item.pool.removeContainerFromIdle(item.cont) {
			LocalResources.warmPoolUsedMem -= item.memory
			dismissed = append(dismissed, item.cont)
			instrument.ContainerChange("evicted", item.cont.ID, item.function, item.memory)
		}
	}
	destroyAsync(dismissed)
	return len(dismissed), nil
}

// DeleteExpiredContainer is called by the container cleaner
// Deletes expired warm container. The actual container removal happens
// asynchronously.
func DeleteExpiredContainer() {
	now := time.Now().UnixNano()

	defer instrument.Lock(&LocalResources, "resources", "expire").Unlock()

	var expired []*container.Container

	for name, pool := range LocalResources.containerPools {
		// Index to track the position of kept elements
		// Basically, since we now have slices, we want to avoid modifying the slice length while we're iterating
		// over it. So, we keep track of the element (containers) we want to keep, then we move them to the front of
		// the slice, and finally we cut the slice.
		// E.g.: if we have 8 containers, but 3 of them are expired, we cycle over the 8 containers, we put the 5 we need
		// to keep from the index 0 to 4, and then we cut the slice after the fifth element.
		// Finally, we "nil-out" the last 3 elements (in this example), to favor garbage collection.
		kept := 0

		for _, warm := range pool.idle {
			if now > warm.ExpirationTime {
				// remove the expired container

				// Update resources; the container is destroyed later
				LocalResources.warmPoolUsedMem -= warm.MemoryMB
				expired = append(expired, warm)
				instrument.ContainerChange("expired", warm.ID, name, warm.MemoryMB)
			} else {
				// container is still valid: Keep it
				// Rewrite the element at the 'kept' position
				pool.idle[kept] = warm
				kept++ // position to write the (eventual) next container we need to keep
			}
		}

		// finally, we set as nil the references to the containers we deleted
		for i := kept; i < len(pool.idle); i++ {
			pool.idle[i] = nil
		}

		// Reslice to the new length
		pool.idle = pool.idle[:kept]
	}

	destroyAsync(expired)
}

// ShutdownWarmContainersFor destroys warm containers of a given function
// Actual termination happens asynchronously.
func ShutdownWarmContainersFor(f *function.Function) {
	InvalidateContainersFor(f.Name, 0)
}

// InvalidateContainersFor destroys the warm containers of the named function
// (asynchronously), and marks its containers created from a definition older
// than minVersion as stale: those currently busy are removed when they become
// idle, instead of serving later requests with outdated code.
func InvalidateContainersFor(name string, minVersion int64) {
	log.Printf("Shutting down warm containers for %s", name)
	defer instrument.Lock(&LocalResources, "resources", "invalidate").Unlock()

	fp, ok := LocalResources.containerPools[name]
	if !ok {
		if minVersion == 0 {
			return
		}
		fp = newContainerPool()
		LocalResources.containerPools[name] = fp
	}
	fp.minVersion = max(fp.minVersion, minVersion)

	containersToDelete := make([]*container.Container, 0, len(fp.idle)) // we already know how long it'll need to be, so no need for reallocation

	// Iterate over the idle slice directly
	for i, warmed := range fp.idle {
		log.Printf("Removing container with ID %s\n", warmed.ID)

		LocalResources.warmPoolUsedMem -= warmed.MemoryMB
		containersToDelete = append(containersToDelete, warmed)
		instrument.ContainerChange("invalidated", warmed.ID, name, warmed.MemoryMB)
		fp.idle[i] = nil
	}

	// clear the slice
	fp.idle = fp.idle[:0]

	destroyAsync(containersToDelete)
}

// ShutdownAllContainers destroys all container (usually on termination)
func ShutdownAllContainers() {
	log.Printf("Shutting down ALL containers")
	defer instrument.Lock(&LocalResources, "resources", "shutdown").Unlock()

	for _, pool := range LocalResources.containerPools {
		for i, warmed := range pool.idle {
			log.Printf("Removing container with ID %s\n", warmed.ID)

			err := container.Destroy(warmed.ID)
			if err != nil {
				log.Printf("Error while destroying container %s: %s", warmed.ID, err)
			}

			// nil to help garbage collection
			pool.idle[i] = nil
		}
		// Reset the idle slice
		pool.idle = pool.idle[:0]

		// now we do the same but for busy containers
		for i, busyCont := range pool.busy {
			log.Printf("Removing container with ID %s\n", busyCont.ID)

			err := container.Destroy(busyCont.ID)
			if err != nil {
				log.Printf("failed to destroy container %s: %v\n", busyCont.ID, err)
				continue
			}

			pool.busy[i] = nil
		}
		// Reset the busy slice capacity
		pool.busy = pool.busy[:0]
	}

	// NOTE: these values are not expected to be used again (we are shutting down the node)
	LocalResources.usedCPUs = 0
	LocalResources.busyPoolUsedMem = 0
	LocalResources.warmPoolUsedMem = 0

	// wait for containers being destroyed in the background (e.g., evicted)
	pendingDestroys.Wait()

}

// CheckInvariants verifies that the resource accounting matches the content
// of the container pools. It returns nil if the accounting is consistent.
func CheckInvariants() error {
	defer instrument.RLock(&LocalResources.RWMutex, "resources", "check").Unlock()

	var errs []string
	var busyMem, idleMem int64
	var busyCPUs float64
	for name, fp := range LocalResources.containerPools {
		for _, c := range fp.busy {
			busyMem += c.MemoryMB
			busyCPUs += c.CPUDemand
			if c.RequestsCount < 1 {
				errs = append(errs, fmt.Sprintf("busy container %s of %s has RequestsCount=%d", c.ID, name, c.RequestsCount))
			}
		}
		for _, c := range fp.idle {
			idleMem += c.MemoryMB
			if c.RequestsCount != 0 {
				errs = append(errs, fmt.Sprintf("idle container %s of %s has RequestsCount=%d", c.ID, name, c.RequestsCount))
			}
		}
	}

	r := &LocalResources
	if want := busyMem + r.creatingBusyMem; r.busyPoolUsedMem != want {
		errs = append(errs, fmt.Sprintf("busy memory accounted %d MB, but busy containers (+ being created) hold %d MB", r.busyPoolUsedMem, want))
	}
	if want := idleMem + r.creatingWarmMem; r.warmPoolUsedMem != want {
		errs = append(errs, fmt.Sprintf("warm memory accounted %d MB, but idle containers (+ being created) hold %d MB", r.warmPoolUsedMem, want))
	}
	if want := busyCPUs + r.creatingCPUs; math.Abs(r.usedCPUs-want) > 1e-6 {
		errs = append(errs, fmt.Sprintf("used CPUs accounted %.3f, but busy containers (+ being created) use %.3f", r.usedCPUs, want))
	}
	if r.busyPoolUsedMem+r.warmPoolUsedMem > r.totalMemory {
		errs = append(errs, fmt.Sprintf("used memory %d MB exceeds the total %d MB", r.busyPoolUsedMem+r.warmPoolUsedMem, r.totalMemory))
	}
	if r.creatingBusyMem < 0 || r.creatingWarmMem < 0 || r.creatingCPUs < -1e-6 {
		errs = append(errs, fmt.Sprintf("negative resources being created: busy %d MB, warm %d MB, %.3f CPUs", r.creatingBusyMem, r.creatingWarmMem, r.creatingCPUs))
	}

	if len(errs) > 0 {
		return errors.New(strings.Join(errs, "; "))
	}
	return nil
}

// WarmStatus foreach function returns the corresponding number of warm container available
func WarmStatus() map[string]int {
	defer instrument.RLock(&LocalResources.RWMutex, "resources", "warm_status").Unlock()
	warmPool := make(map[string]int)
	for funcName, pool := range LocalResources.containerPools {
		warmPool[funcName] = len(pool.idle)
	}

	return warmPool
}

func PrewarmInstances(f *function.Function, count int64, forcePull bool) (int64, error) {
	var spawned int64 = 0
	for spawned < count {
		if !AcquireResourcesForNewContainer(f, true) {
			//log.Printf("Not enough resources for the new container.\n")
			return spawned, OutOfResourcesErr
		}

		_, err := NewContainerWithAcquiredResources(f, true, forcePull)
		if err != nil {
			log.Printf("Prespawning failed: %v\n", err)
			return spawned, err
		}
		spawned += 1
		forcePull = false // not needed more than once
	}

	return spawned, nil
}
