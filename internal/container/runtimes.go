package container

import (
	"fmt"
	"log"
	"strings"

	"github.com/google/go-containerregistry/pkg/name"
	"github.com/serverledge-faas/serverledge/internal/config"
	"github.com/spf13/viper"
)

// DefaultImagesTag is the tag of the images that this version of Serverledge
// needs: push them (make release-images) before changing it.
const DefaultImagesTag = "latest"

// RuntimeInfo contains information about a supported function runtime env.
type RuntimeInfo struct {
	Image                string
	InvocationCmd        []string
	ConcurrencySupported bool
	Architectures        []string
	Snapshots            SnapshotSupport
}

// SnapshotSupport tells if, and when, a snapshot can be taken of a microVM with
// a given runtime.
type SnapshotSupport int

const (
	// NoSnapshots is for runtimes whose instances, if restored from the same
	// snapshot, may generate the same random numbers, even for cryptography
	// (e.g., OpenSSL keeps the state of its generator in the process).
	NoSnapshots SnapshotSupport = iota
	// SnapshotWhenReady is for runtimes that take the random numbers for
	// cryptography from the kernel, which are always different.
	SnapshotWhenReady
	// SnapshotAfterLoad is for runtimes whose executor can load a function
	// without running it, and then initializes the random number generators at
	// the first invocation (see docs/executor.md).
	SnapshotAfterLoad
)

const CUSTOM_RUNTIME = "custom"
const X86 = "amd64"
const ARM = "arm64"

var refreshedImages = map[string]bool{}

var RuntimeToInfo = map[string]RuntimeInfo{
	"python314":        {"grussorusso/serverledge-python314", []string{"python", "/entrypoint.py"}, true, []string{X86, ARM}, SnapshotAfterLoad},
	"nodejs17ng":       {"grussorusso/serverledge-nodejs17ng", []string{}, false, []string{X86, ARM}, NoSnapshots},
	"go125":            {"grussorusso/serverledge-go125", []string{"/entrypoint.sh"}, true, []string{X86, ARM}, SnapshotWhenReady},
	"python314sklearn": {"grussorusso/serverledge-python314sklearn", []string{"python", "/entrypoint.py"}, true, []string{X86, ARM}, SnapshotAfterLoad},
	"python314torch":   {"grussorusso/serverledge-python314torch", []string{"python", "/entrypoint.py"}, true, []string{X86, ARM}, SnapshotAfterLoad},
}

// CustomRuntimeToInfo Map to keep track of architectures compatible with each custom runtime image associated with a function registered
// by users
var CustomRuntimeToInfo = map[string]RuntimeInfo{}

// ConfigureRuntimes sets the images of the runtimes as the configuration says.
// It must be called before using the runtimes.
func ConfigureRuntimes() error {
	images, err := configuredImages()
	if err != nil {
		return err
	}
	for runtime, image := range images {
		info := RuntimeToInfo[runtime]
		if info.Image != image {
			log.Printf("Runtime %s uses image %s\n", runtime, image)
		}
		info.Image = image
		RuntimeToInfo[runtime] = info
	}
	return nil
}

// configuredImages returns the image of each runtime, or an error if the
// configuration is not valid: a typo must not be ignored, because functions
// would run with another image.
func configuredImages() (map[string]string, error) {
	tag, err := configString(config.FACTORY_IMAGES_TAG, DefaultImagesTag)
	if err != nil {
		return nil, err
	}
	if tag == "" {
		return nil, fmt.Errorf("invalid %s: it is empty", config.FACTORY_IMAGES_TAG)
	}
	images := make(map[string]string)
	for runtime, info := range RuntimeToInfo {
		images[runtime] = info.Image
		// Without a tag, it is already the latest one. Firecracker nodes keep
		// the converted images by name: do not change it if not needed.
		if tag != "latest" {
			images[runtime] += ":" + tag
			if _, err := name.NewTag(images[runtime]); err != nil {
				return nil, fmt.Errorf("invalid %s: %w", config.FACTORY_IMAGES_TAG, err)
			}
		}
	}

	// All the keys, both nested and written as runtimes.python314.image
	for _, key := range viper.AllKeys() {
		setting, ok := strings.CutPrefix(key, config.RUNTIMES+".")
		if !ok {
			if key == config.RUNTIMES && viper.Get(key) != nil {
				return nil, fmt.Errorf("%s must contain the names of the runtimes", key)
			}
			continue
		}
		runtime, field, _ := strings.Cut(setting, ".")
		if _, ok := RuntimeToInfo[runtime]; !ok {
			return nil, fmt.Errorf("%s: unknown runtime %q", key, runtime)
		}
		if field != "image" {
			return nil, fmt.Errorf("%s: only %s.%s.image can be set", key, config.RUNTIMES, runtime)
		}
		image, err := configString(key, "")
		if err != nil {
			return nil, err
		}
		if _, err := name.ParseReference(image); err != nil {
			return nil, fmt.Errorf("invalid %s: %w", key, err)
		}
		images[runtime] = image
	}
	return images, nil
}

// configString returns a configured string. Other types are not accepted: in
// YAML the tag 1.10 is a number, equal to 1.1, unless it is quoted.
func configString(key, defaultValue string) (string, error) {
	switch value := config.Get(key, defaultValue).(type) {
	case string:
		return value, nil
	default:
		return "", fmt.Errorf("%s must be a string: write it between quotes", key)
	}
}
