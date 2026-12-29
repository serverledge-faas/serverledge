# Python with scikit-learn (and NumPy, SciPy, joblib, which it needs)
FROM python:3.14-slim

# Models saved with a version of scikit-learn should be loaded with the same one
RUN pip install --no-cache-dir scikit-learn==1.10.0

COPY images/python314/executor.py /executor.py
RUN mkdir -p /app
WORKDIR /app

# The base image has no bytecode for the standard library: without this step,
# each new container would compile the modules it needs.
RUN python3 -m compileall -q -j 0 -x site-packages /usr/local/lib/python3.14

# The executor loads sklearn when it starts (this module needs most of the others)
CMD ["python3", "/executor.py", "sklearn.ensemble"]
