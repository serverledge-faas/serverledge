package function

import (
	"encoding/json"
	"fmt"
	"log"
	"slices"

	"time"

	"github.com/serverledge-faas/serverledge/internal/cache"
	"github.com/serverledge-faas/serverledge/utils"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/net/context"
)

// Function describes a serverless function.
type Function struct {
	Name           string
	Runtime        string  // example: python314
	MemoryMB       int64   // MB
	CPUDemand      float64 // 1.0 -> 1 core
	MaxConcurrency int16   // intra-container maximum concurrency
	Handler        string  // example: "module.function_name"
	// TarFunctionCode is a tar archive, or the URL of one, encoded in base64. When
	// the function is saved, archives are moved to the blob store: see OpenCode.
	TarFunctionCode string   `json:",omitempty"`
	Code            *CodeRef `json:",omitempty"` // set by SaveToEtcd
	CustomImage     string   // used if custom runtime is chosen
	SupportedArchs  []string // list of supported architectures by the runtime
	Signature       *Signature
	// Sandbox is what isolates the instances of the function: SandboxDocker
	// (also if empty) or SandboxFirecracker.
	Sandbox string `json:",omitempty"`
	// NoSnapshot excludes the function from the snapshots of microVMs: each
	// of its instances boots and loads the code. Ignored with Docker.
	NoSnapshot bool `json:",omitempty"`
	// Version identifies the definition of the function: it is set when the
	// function is created or updated (Unix time in nanoseconds), so that
	// containers running an older definition can be recognized.
	Version int64
}

func (f *Function) getEtcdKey() string {
	return getEtcdKey(f.Name)
}

func getEtcdKey(funcName string) string {
	return fmt.Sprintf("/function/%s", funcName)
}

func (f *Function) SupportsArch(arch string) bool {
	return slices.Contains(f.SupportedArchs, arch)
}

// Values of Function.Sandbox.
const (
	SandboxDocker      = "docker"
	SandboxFirecracker = "firecracker"
)

// NeedsFirecracker reports whether the function runs in Firecracker microVMs.
func (f *Function) NeedsFirecracker() bool {
	return f.Sandbox == SandboxFirecracker
}

// CanRunOn reports whether a node with the given architecture, that may support
// Firecracker, can run the function.
func (f *Function) CanRunOn(arch string, firecracker bool) bool {
	return f.SupportsArch(arch) && (firecracker || !f.NeedsFirecracker())
}

// GetFunction retrieves a Function given its name. If it doesn't exist, returns false
func GetFunction(name string) (*Function, bool) {

	val, found := getFromCache(name)
	if !found {
		// cache miss
		f, response := getFromEtcd(name)
		if !response {
			return nil, false
		}
		//insert a new element to the cache
		cache.GetCacheInstance().Set(name, f, cache.DefaultExp)
		return f, true
	}

	return val, true

}

func (f *Function) String() string {
	return f.Name
}

func getFromCache(name string) (*Function, bool) {
	localCache := cache.GetCacheInstance()
	f, found := localCache.Get(name)
	if !found {
		return nil, false
	}
	//cache hit
	//return a safe copy of the function previously obtained
	function := *f.(*Function)
	return &function, true

}

func getFromEtcd(name string) (*Function, bool) {
	cli, err := utils.GetEtcdClient()
	if err != nil {
		return nil, false
	}
	ctx, _ := context.WithTimeout(context.Background(), 10*time.Second)
	getResponse, err := cli.Get(ctx, getEtcdKey(name))
	if err != nil {
		utils.TriggerEtcdReconnection()
		log.Printf("etcd get failed: %v", err)
		return nil, false
	} else if len(getResponse.Kvs) < 1 {
		return nil, false
	}

	var f Function
	err = json.Unmarshal(getResponse.Kvs[0].Value, &f)
	if err != nil {
		return nil, false
	}

	return &f, true
}

// SaveToEtcd registers the function to Etcd, and its code to the blob store. It
// does not modify f.
func (f *Function) SaveToEtcd() error {
	cli, err := utils.GetEtcdClient()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), codeStoreTimeout)
	defer cancel()

	// The code goes first: whoever reads the definition must find it.
	stored := *f
	if err := stored.storeCode(ctx); err != nil {
		return err
	}
	payload, err := json.Marshal(stored)
	if err != nil {
		return fmt.Errorf("Could not marshal function: %v", err)
	}
	resp, err := cli.Put(ctx, f.getEtcdKey(), string(payload), clientv3.WithPrevKV())
	if err != nil {
		utils.TriggerEtcdReconnection()
		return fmt.Errorf("Failed Put: %v", err)
	}

	// Add the function to the local cache
	cache.GetCacheInstance().Set(f.Name, &stored, cache.DefaultExp)

	// Other nodes may have the replaced definition in their cache for a while: its
	// code is kept until the next update. Versions newer than that may be
	// concurrent updates, and are kept too. The new version can be lower than the
	// replaced one, if the clocks of the nodes differ.
	if resp.PrevKv != nil {
		var replaced Function
		if err := json.Unmarshal(resp.PrevKv.Value, &replaced); err != nil {
			log.Printf("Could not read the previous definition of %s: %v", f.Name, err)
		} else {
			deleteCode(ctx, f.Name, func(version int64) bool { return version < replaced.Version && version != f.Version })
		}
	}

	return nil
}

// Delete removes a function from Etcd and the local cache, and its code.
func (f *Function) Delete() error {
	cli, err := utils.GetEtcdClient()
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), codeStoreTimeout)
	defer cancel()

	dresp, err := cli.Delete(ctx, f.getEtcdKey())
	if err != nil {
		return fmt.Errorf("Failed Delete: %v", err)
	} else if dresp.Deleted != 1 {
		fmt.Printf("no function with key '%s' exists", f.getEtcdKey())
	}

	// Remove the function from the local cache
	cache.GetCacheInstance().Delete(f.Name)

	deleteCode(ctx, f.Name, func(int64) bool { return true })

	return nil
}

func (f *Function) Equals(f2 *Function) bool {
	return (f == nil && f2 == nil) || (f.Name == f2.Name &&
		f.CustomImage == f2.CustomImage &&
		f.CPUDemand == f2.CPUDemand &&
		f.Runtime == f2.Runtime &&
		f.Handler == f2.Handler &&
		f.MemoryMB == f2.MemoryMB &&
		f.NeedsFirecracker() == f2.NeedsFirecracker() &&
		f.NoSnapshot == f2.NoSnapshot &&
		f.codeID() == f2.codeID())
}

// Exists checks if the function is already saved to Etcd
func (f *Function) Exists() bool {
	savedFunction, ok := GetFunction(f.Name)
	return ok && f.Equals(savedFunction)
}

// GetAll returns all function names
func GetAll() ([]string, error) {
	return GetAllWithPrefix("/function")
}

// GetAllWithPrefix is used to get all /function or /workflow currently registered in etcd
func GetAllWithPrefix(prefix string) ([]string, error) {
	cli, err := utils.GetEtcdClient()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.TODO(), 10*time.Second)
	defer cancel()

	resp, err := cli.Get(ctx, prefix, clientv3.WithPrefix(), clientv3.WithKeysOnly())
	if err != nil {
		return nil, err
	}

	functions := make([]string, len(resp.Kvs))
	for i, s := range resp.Kvs {
		functions[i] = string(s.Key)[len(prefix+"/"):]
	}

	return functions, ctx.Err()
}

// Description is what a client may need to know of a function, without its code.
type Description struct {
	Name           string
	Runtime        string
	MemoryMB       int64
	CPUDemand      float64
	MaxConcurrency int16
	SupportedArchs []string
	Sandbox        string `json:",omitempty"`
	Version        int64
}

// GetAllDescriptions retrieves all the functions from Etcd.
func GetAllDescriptions() ([]Description, error) {
	cli, err := utils.GetEtcdClient()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.TODO(), 10*time.Second)
	defer cancel()

	// One function at a time: the values include the code of the functions
	// registered before the blob store existed, and all of them together can
	// exceed the maximum size of a message.
	keys, err := cli.Get(ctx, "/function/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
	if err != nil {
		return nil, err
	}

	functions := make([]Description, 0, len(keys.Kvs))
	for _, key := range keys.Kvs {
		resp, err := cli.Get(ctx, string(key.Key))
		if err != nil {
			return nil, err
		}
		if len(resp.Kvs) == 0 {
			continue // deleted in the meantime
		}
		kv := resp.Kvs[0]
		var d Description
		if err := json.Unmarshal(kv.Value, &d); err != nil {
			return nil, fmt.Errorf("could not read %s: %w", kv.Key, err)
		}
		functions = append(functions, d)
	}
	return functions, nil
}
