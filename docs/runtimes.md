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
