# Python with PyTorch (CPU only) and NumPy
FROM python:3.14-slim

# The default index would install the CUDA libraries, too. The tests and the C++
# headers of torch are not needed to run functions.
RUN pip install --no-cache-dir numpy==2.6.0 && \
    pip install --no-cache-dir --index-url https://download.pytorch.org/whl/cpu torch==2.16.0 && \
    rm -r /usr/local/lib/python3.14/site-packages/torch/test \
          /usr/local/lib/python3.14/site-packages/torch/include

COPY images/python314/executor.py /executor.py
RUN mkdir -p /app
WORKDIR /app

# The base image has no bytecode for the standard library: without this step,
# each new container would compile the modules it needs.
RUN python3 -m compileall -q -j 0 -x site-packages /usr/local/lib/python3.14

# The executor loads torch when it starts
CMD ["python3", "/executor.py", "torch"]
