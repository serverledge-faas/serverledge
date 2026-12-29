FROM python:3.14-alpine3.22

WORKDIR /

COPY images/python314/executor.py /
RUN mkdir -p /app

# The base image has no bytecode for the standard library: without this step,
# each new container would compile the modules it needs.
RUN python3 -m compileall -q -j 0 -x site-packages /usr/local/lib/python3.14

CMD ["python3", "/executor.py"]
