# Python 3 server example
from socketserver import ThreadingMixIn
from http.server import BaseHTTPRequestHandler, HTTPServer
import time
import os
import sys
import importlib
import json
import random

hostName = "0.0.0.0"
serverPort = 8080

#executed_modules = {}
added_dirs = {}

from io import StringIO
import sys

class CaptureOutput:
    def __enter__(self):
        self._stdout_output = ''
        self._stderr_output = ''

        self._stdout = sys.stdout
        sys.stdout = StringIO()

        self._stderr = sys.stderr
        sys.stderr = StringIO()

        return self

    def __exit__(self, *args):
        self._stdout_output = sys.stdout.getvalue()
        sys.stdout = self._stdout

        self._stderr_output = sys.stderr.getvalue()
        sys.stderr = self._stderr

    def get_stdout(self):
        return self._stdout_output

    def get_stderr(self):
        return self._stderr_output


must_reseed = False

def reseed():
    """All the microVMs restored from a snapshot start with the same state: give
    each of them different random numbers.
    """
    random.seed()
    if "numpy.random" in sys.modules:
        sys.modules["numpy.random"].seed()
    if "ssl" in sys.modules:
        sys.modules["ssl"].RAND_add(os.urandom(32), 32.0)


class ThreadingSimpleServer(ThreadingMixIn, HTTPServer):
    pass

class Executor(BaseHTTPRequestHandler):
    def load(self, request):
        """Loads the function without running it. Serverledge asks for it before
        taking a snapshot of a microVM.
        """
        global must_reseed
        handler_dir = request["HandlerDir"]
        if not handler_dir in added_dirs:
            sys.path.insert(1, handler_dir)
            added_dirs[handler_dir] = True
        try:
            importlib.import_module(os.path.splitext(request["Handler"])[0])
        except Exception as e:
            print(e, file=sys.stderr)
            self.send_error(500)
            return
        must_reseed = True
        self.send_response(200)
        self.end_headers()

    def do_POST(self):
        content_length = int(self.headers['Content-Length'])
        post_data = self.rfile.read(content_length)
        request = json.loads(post_data.decode('utf-8'))

        if self.path == "/load":
            self.load(request)
            return

        if not "invoke" in self.path:
            self.send_response(404)
            self.end_headers()
            return

        handler = request["Handler"]
        handler_dir = request["HandlerDir"]

        global must_reseed
        if must_reseed:
            reseed()
            must_reseed = False

        try:
            params = request["Params"]
        except:
            params = {}

        if "context" in os.environ:
            context = json.loads(os.environ["CONTEXT"])
        else:
            context = {}

        if not handler_dir in added_dirs:
            sys.path.insert(1, handler_dir)
            added_dirs[handler_dir] = True

        # Get module name
        module,func_name = os.path.splitext(handler)
        func_name = func_name[1:] # strip initial dot
        loaded_mod = None

        return_output = bool(request["ReturnOutput"])

        response = {}

        try:
            # Call function
            if loaded_mod is None:
                loaded_mod = importlib.import_module(module)

            if not return_output:
                result = getattr(loaded_mod, func_name)(params, context)
                response["Output"] = ""
            else:
                with CaptureOutput() as capturer:
                    result = getattr(loaded_mod, func_name)(params, context)
                response["Output"] = str(capturer.get_stdout()) + "\n" + str(capturer.get_stderr())

            response["Result"] = json.dumps(result)
            response["Success"] = True
        except Exception as e:
            print(e, file=sys.stderr)
            response["Success"] = False

        self.send_response(200)
        self.send_header("Content-type", "application/json")
        self.end_headers()
        self.wfile.write(bytes(json.dumps(response), "utf-8"))



def limit_threads():
    """Numerical libraries (e.g., NumPy, PyTorch) start a thread for each CPU of
    the host, even if the container can use only some of them: they would slow
    down each other. Must be called before loading the libraries.
    """
    try:
        with open("/sys/fs/cgroup/cpu.max") as f:
            quota, period = f.read().split()
        threads = -(-int(quota) // int(period)) # rounded up
    except (OSError, ValueError):
        return # no limit
    os.environ.setdefault("OMP_NUM_THREADS", str(threads))


if __name__ == "__main__":
    limit_threads()
    webServer = ThreadingSimpleServer((hostName, serverPort), Executor)
    print("Server started http://%s:%s" % (hostName, serverPort))

    # Modules given as arguments are loaded before any request arrives. The
    # server is already listening: requests received meanwhile will wait.
    for module in sys.argv[1:]:
        importlib.import_module(module)

    try:
        webServer.serve_forever()
    except KeyboardInterrupt:
        pass

    webServer.server_close()
    print("Server stopped.")

