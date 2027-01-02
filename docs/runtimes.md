# Function runtimes

| Runtime | Content |
|---|---|
| `python314` | Python 3.14, standard library only |
| `python314sklearn` | Python 3.14 with scikit-learn, NumPy and SciPy ([example](../examples/sklearn_inference.py)) |
| `python314torch` | Python 3.14 with PyTorch (CPU only) and NumPy ([example](../examples/torch_inference.py)) |
| `python312ml` | Python 3.12 with TensorFlow, scikit-learn, pandas, NumPy and SciPy ([example](../examples/ml.py)) |
| `nodejs17ng` | Node.js 17 |
| `go125` | Go ([how to build functions](../examples/go-example/compiling-examples.md)) |
| `custom` | Your own image: see [custom runtimes](./custom_runtime.md) |

`python312ml` is much larger and slower to start: prefer the other two for functions that do
not need TensorFlow. For machine learning functions:

- Load the model outside of the handler, so that it is done once for each container.
- The library is loaded when the container starts: `prewarm` makes the first request faster.
- With `python314sklearn` and `python314torch`, the libraries use as many threads as the CPUs
  assigned to the function (`CPUDemand`, rounded up), or all those of the node without a limit.
  Set `OMP_NUM_THREADS` in the image to choose another number.
- The versions of the libraries are fixed in the `Dockerfile` of each runtime (in `images/`).
  Use the same version of scikit-learn to save a model.

## Building and publishing the images

This section is for the maintainers of Serverledge. The images are built from the directories in `images/`,
and nodes get them from Docker Hub (`DOCKERHUB_USER` in the `Makefile`).

**To try a change locally**, build the images with `make images`, or only some of them (e.g., `make image-python`).
Nodes use the images in the local Docker daemon, if there are any. Nodes with Firecracker keep a converted copy:
delete `<firecracker.dir>/images/refs` after building an image again.

**To publish**, choose a tag for the new version, and log in with `docker login`:

1. Build the images for amd64 and arm64, and push them with that tag only. Nodes do not use them yet:

		make release-images TAG=2027-01

   One of the architectures is emulated, which needs QEMU (`docker buildx ls` shows the available platforms).

2. Test them on both architectures. At least, check that the libraries can be loaded:

		docker run --rm --platform linux/arm64 grussorusso/serverledge-python314torch:2027-01 \
		    python3 -c "import torch; print(torch.__version__)"

3. Make them the `latest` ones, which nodes use:

		make promote-images TAG=2027-01

Both commands work on the `python314*` images, unless you choose others, e.g., `RELEASE_IMAGES="python314 go125"`.
`make push-images`, instead, replaces `latest` immediately with the local images, for one architecture only.

**To go back** to a previous version, promote its tag again. If `latest` was published without another tag, add one before
replacing it:

	docker buildx imagetools create -t grussorusso/serverledge-python314:old grussorusso/serverledge-python314:latest

**To update the nodes** that already have an image, which they would otherwise keep using:

- set `factory.images.refresh: true` in their [configuration](./configuration.md) and restart them: each image is pulled the
  first time it is used; or
- run `bin/serverledge-cli prewarm -f <function> --force_pull`, for a function that uses the image. Docker and Firecracker
  keep separate copies: only the one for the sandbox of the function is updated.
