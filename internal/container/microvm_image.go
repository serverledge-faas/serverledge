package container

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"time"

	"github.com/docker/docker/client"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/mutate"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	"github.com/google/go-containerregistry/pkg/v1/tarball"
	"github.com/serverledge-faas/serverledge/internal/microvm"
)

// microVMImages converts container images to root filesystems for microVMs, and
// keeps them on disk:
//
//	<dir>/<id>.squashfs   root filesystem; the ID depends on the image and on init
//	<dir>/refs/<image>    ID of the root filesystem of the image with this name
type microVMImages struct {
	dir      string
	init     []byte // content of the init program
	initHash string

	pulling sync.Mutex // one conversion at a time
}

func newMicroVMImages(dir, initPath string) (*microVMImages, error) {
	init, err := os.ReadFile(initPath)
	if err != nil {
		return nil, fmt.Errorf("could not read the init program of the microVMs: %w", err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "refs"), 0755); err != nil {
		return nil, err
	}
	h, _, err := v1.SHA256(bytes.NewReader(init))
	if err != nil {
		return nil, err
	}
	return &microVMImages{dir: dir, init: init, initHash: h.Hex[:12]}, nil
}

func (m *microVMImages) refPath(image string) string {
	return filepath.Join(m.dir, "refs", url.QueryEscape(image)+"@"+m.initHash)
}

// find returns the root filesystem of an image, if it is on disk.
func (m *microVMImages) find(image string) (string, bool) {
	id, err := os.ReadFile(m.refPath(image))
	if err != nil {
		return "", false
	}
	rootfs := filepath.Join(m.dir, string(id)+".squashfs")
	_, err = os.Stat(rootfs)
	return rootfs, err == nil
}

// findOrPull returns the root filesystem of an image, creating it if needed.
func (m *microVMImages) findOrPull(image string) (string, error) {
	if rootfs, ok := m.find(image); ok {
		return rootfs, nil
	}
	m.pulling.Lock()
	defer m.pulling.Unlock()
	if rootfs, ok := m.find(image); ok { // created while we were waiting
		return rootfs, nil
	}
	return m.convert(image, fromDocker, fromRegistry)
}

// pull creates the root filesystem of the image that is in the registry now.
func (m *microVMImages) pull(image string) error {
	m.pulling.Lock()
	defer m.pulling.Unlock()
	_, err := m.convert(image, fromRegistry, fromDocker)
	return err
}

// An imageSource returns an image, and may use a temporary directory for it.
type imageSource func(ref name.Reference, tmpDir string) (v1.Image, error)

func fromRegistry(ref name.Reference, _ string) (v1.Image, error) {
	return remote.Image(ref, remote.WithPlatform(v1.Platform{OS: "linux", Architecture: runtime.GOARCH}))
}

// fromDocker returns an image that the local Docker daemon has, if it is running.
func fromDocker(ref name.Reference, tmpDir string) (v1.Image, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, err
	}
	defer cli.Close()
	// Name() always has a tag: without it, Docker would also save the untagged
	// images of the same repository, such as those replaced by a local build.
	content, err := cli.ImageSave(context.Background(), []string{ref.Name()})
	if err != nil {
		return nil, err
	}
	defer content.Close()
	archive, err := os.Create(filepath.Join(tmpDir, "image.tar"))
	if err != nil {
		return nil, err
	}
	_, err = io.Copy(archive, content)
	if err := errors.Join(err, archive.Close()); err != nil {
		return nil, err
	}
	img, err := tarball.ImageFromPath(archive.Name(), nil)
	if err != nil {
		return nil, err
	}
	conf, err := img.ConfigFile()
	if err != nil {
		return nil, err
	}
	if conf.Architecture != runtime.GOARCH {
		return nil, fmt.Errorf("the image in Docker is for %s", conf.Architecture)
	}
	return img, nil
}

// convert creates the root filesystem of an image, taken from the first of the
// sources that has it.
func (m *microVMImages) convert(image string, sources ...imageSource) (string, error) {
	start := time.Now()
	ref, err := name.ParseReference(image)
	if err != nil {
		return "", err
	}
	tmpDir, err := os.MkdirTemp(m.dir, "tmp-")
	if err != nil {
		return "", err
	}
	defer os.RemoveAll(tmpDir)

	var img v1.Image
	var errs []error
	for _, source := range sources {
		img, err = source(ref, tmpDir)
		if err == nil {
			break
		}
		errs = append(errs, err)
	}
	if err != nil {
		return "", fmt.Errorf("could not get image %s: %w", image, errors.Join(errs...))
	}

	// the digest of the configuration, unlike the one of the manifest, does
	// not depend on where the image comes from
	digest, err := img.ConfigName()
	if err != nil {
		return "", err
	}
	id := digest.Hex + "-" + m.initHash
	rootfs := filepath.Join(m.dir, id+".squashfs")
	if _, err := os.Stat(rootfs); err != nil {
		if err := m.writeRootfs(img, rootfs, tmpDir); err != nil {
			return "", fmt.Errorf("could not convert image %s: %w", image, err)
		}
		log.Printf("Created the microVM root filesystem of %s in %v\n", image, time.Since(start).Round(time.Millisecond))
	}

	tmpRef := filepath.Join(tmpDir, "ref")
	if err := os.WriteFile(tmpRef, []byte(id), 0644); err != nil {
		return "", err
	}
	return rootfs, os.Rename(tmpRef, m.refPath(image))
}

// writeRootfs writes the files of the image, and those of the init program, to
// a squashfs filesystem.
func (m *microVMImages) writeRootfs(img v1.Image, rootfs, tmpDir string) error {
	conf, err := img.ConfigFile()
	if err != nil {
		return err
	}
	guest, err := json.Marshal(microvm.GuestConfig{
		Cmd:        append(append([]string{}, conf.Config.Entrypoint...), conf.Config.Cmd...),
		Env:        conf.Config.Env,
		WorkingDir: conf.Config.WorkingDir,
		User:       conf.Config.User,
	})
	if err != nil {
		return err
	}

	tmp := filepath.Join(tmpDir, "rootfs")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	// mksquashfs reads a tar archive, so we do not need to be root to keep the
	// owners of the files.
	var output bytes.Buffer
	cmd := exec.CommandContext(ctx, "mksquashfs", "-", tmp, "-tar", "-noappend", "-quiet", "-no-progress", "-comp", "zstd")
	cmd.Stdout, cmd.Stderr = &output, &output
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return err
	}
	if err := cmd.Start(); err != nil {
		return err
	}

	files := mutate.Extract(img)
	err = m.writeFiles(stdin, files, guest)
	_ = files.Close()
	if err != nil {
		cancel() // otherwise it would complete the archive read so far
	}
	_ = stdin.Close()
	if errCmd := cmd.Wait(); errCmd != nil {
		return errors.Join(err, fmt.Errorf("mksquashfs: %w: %s", errCmd, bytes.TrimSpace(output.Bytes())))
	} else if err != nil {
		return err
	}
	return os.Rename(tmp, rootfs)
}

// writeFiles writes to w, as a tar archive, the files of an image and those
// that the microVMs need.
func (m *microVMImages) writeFiles(w io.Writer, image io.Reader, guestConfig []byte) error {
	in, out := tar.NewReader(image), tar.NewWriter(w)
	hasDev := false
	for {
		h, err := in.Next()
		if err == io.EOF {
			break
		} else if err != nil {
			return err
		}
		clean := path.Clean("/" + h.Name)
		if clean == microvm.GuestDir || strings.HasPrefix(clean, microvm.GuestDir+"/") {
			continue
		}
		hasDev = hasDev || clean == "/dev"
		if clean == "/" {
			continue
		}
		// mksquashfs does not accept names like ./bin
		h.Name = clean[1:]
		if h.Typeflag == tar.TypeDir {
			h.Name += "/"
		} else if h.Typeflag == tar.TypeLink {
			h.Linkname = path.Clean("/" + h.Linkname)[1:]
		}
		if err := out.WriteHeader(h); err != nil {
			return err
		}
		if _, err := io.Copy(out, in); err != nil {
			return err
		}
	}

	dirs := []string{microvm.GuestDir, microvm.RWDir}
	if !hasDev {
		dirs = append(dirs, "/dev") // the kernel mounts devtmpfs here
	}
	for _, d := range dirs {
		if err := out.WriteHeader(&tar.Header{Typeflag: tar.TypeDir, Name: d[1:] + "/", Mode: 0755}); err != nil {
			return err
		}
	}
	for _, f := range []struct {
		path    string
		mode    int64
		content []byte
	}{{microvm.InitPath, 0755, m.init}, {microvm.ConfigPath, 0644, guestConfig}} {
		if err := out.WriteHeader(&tar.Header{Typeflag: tar.TypeReg, Name: f.path[1:], Mode: f.mode, Size: int64(len(f.content))}); err != nil {
			return err
		}
		if _, err := out.Write(f.content); err != nil {
			return err
		}
	}
	return out.Close()
}
