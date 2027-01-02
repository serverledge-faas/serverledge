# Function runtimes

| Runtime | Content |
|---|---|
| `python314` | Python 3.14, standard library only |
| `python314sklearn` | Python 3.14 with scikit-learn, NumPy and SciPy ([example](../examples/sklearn_inference.py)) |
| `python314torch` | Python 3.14 with PyTorch (CPU only) and NumPy ([example](../examples/torch_inference.py)) |
| `nodejs17ng` | Node.js 17 |
| `go125` | Go ([how to build functions](../examples/go-example/compiling-examples.md)) |
| `custom` | Your own image: see [custom runtimes](./custom_runtime.md) |

For machine learning functions:

- Load the model outside of the handler, so that it is done once for each container.
- The library is loaded when the container starts: `prewarm` makes the first request faster.
- With `python314sklearn` and `python314torch`, the libraries use as many threads as the CPUs
  assigned to the function (`CPUDemand`, rounded up), or all those of the node without a limit.
  Set `OMP_NUM_THREADS` in the image to choose another number.
- The versions of the libraries are fixed in the `Dockerfile` of each runtime (in `images/`).
  Use the same version of scikit-learn to save a model.

## Choosing the images

Each version of Serverledge uses the images with the tag that it was tested with. To use others, set their tag in the
[configuration](./configuration.md) of the node. The image of a single runtime can be replaced, too:
`factory.images.tag` is ignored for it, so an image without its own tag is the `latest` one.

	factory.images.tag: "2027-01"
	runtimes:
	  python314:
	    image: registry.example.com/my-python314:test

Write the tag between quotes: otherwise, YAML reads `1.10` as the number 1.1. The node has to be restarted, and
it does not start if these settings are not valid. An image with a new tag is pulled the first time it is used.

An image that replaces another one must have the same [executor](./executor.md) protocol, and, for `python314*`, support
[snapshots](./firecracker.md#snapshots) in the same way: start from those in `images/`.

## Building and publishing the images

This section is for the maintainers of Serverledge. The images are built from the directories in `images/`,
and nodes get them from Docker Hub (`DOCKERHUB_USER` in the `Makefile`).

**To try a change locally**, build the images with `make local-images`, or only some of them (e.g., `make local-images IMAGES=python314`),
and start a node with `factory.images.tag: latest`. Nodes with Firecracker keep a converted copy of each image:
delete `<firecracker.dir>/images/refs` after building one again.

**To publish**, log in with `docker login` and:

1. Choose a new tag, build the images for amd64 and arm64, and push them. Nodes do not use them yet:

		make release-images TAG=2027-06

   Publish all the images, even if only some have changed, because nodes use the same tag for all of them. Do not use a
   tag again: nodes that have an image do not look for a new one with the same name. One of the architectures is
   emulated, which needs QEMU (`docker buildx ls` shows the available platforms).

2. Test them: start a node with `factory.images.tag: "2027-06"`. To check that the libraries can be loaded on the other
   architecture (then, pull the image again for yours, because this replaces it):

		docker run --rm --platform linux/arm64 grussorusso/serverledge-python314torch:2027-06 \
		    python3 -c "import torch; print(torch.__version__)"

3. Set `DefaultImagesTag` in `internal/container/runtimes.go` to the new tag: the nodes with this version of Serverledge, or a
   later one, will use these images. To go back, restore the old tag. Update the tag of `serverledge-base` in
   [custom runtimes](./custom_runtime.md) and in the `Dockerfile` of the examples, too.

The tag `latest` on Docker Hub is only for the versions of Serverledge that do not choose a tag, and it is not updated anymore.
