# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## What is UCXX

UCXX is an object-oriented C++ interface for UCX (Unified Communication X) with native Python bindings. It provides:
- A C++ library (`libucxx`) wrapping UCX primitives (Context, Worker, Endpoint, Listener, Requests)
- Cython-based Python bindings (`ucxx._lib`) for synchronous use
- An async Python API (`ucxx._lib_async`) built on top of the bindings
- A Dask Distributed integration (`distributed-ucxx`)

## Build

### Using build.sh (recommended)
```bash
./build.sh                        # Build C++ and Python
./build.sh libucxx                # C++ library only
./build.sh libucxx_python         # C++ Python bindings only
./build.sh --help                 # Full options
```

### Manual C++ build
```bash
mkdir cpp/build && cd cpp/build
cmake .. -DCMAKE_INSTALL_PREFIX=${CONDA_PREFIX} \
  -DBUILD_TESTS=ON -DBUILD_BENCHMARKS=ON \
  -DCMAKE_BUILD_TYPE=Release \
  -DUCXX_ENABLE_PYTHON=ON -DUCXX_ENABLE_RMM=ON
make -j install
```

Key CMake options: `BUILD_TESTS` (default ON), `BUILD_BENCHMARKS` (default OFF), `BUILD_EXAMPLES` (default OFF), `UCXX_ENABLE_RMM` (CUDA multi-buffer support), `UCXX_BENCHMARKS_ENABLE_CUDA`.

### Python build
```bash
cd python && python setup.py install
```

## Testing

### C++ tests
```bash
./ci/run_cpp.sh
# or directly:
${CONDA_PREFIX}/bin/gtests/UCXX_TEST
```

### Python synchronous tests (_lib)
```bash
python -m pytest --import-mode=append -vs python/ucxx/ucxx/_lib/tests/
# With Cython coverage:
python -m pytest --import-mode=append -vs python/ucxx/ucxx/_lib/tests/ --run-cython
```

### Python asynchronous tests (_lib_async)
```bash
# Different progress modes (threading, blocking, polling):
UCXPY_PROGRESS_MODE=polling python -m pytest --import-mode=append -vs \
  python/ucxx/ucxx/_lib_async/tests/ --runslow

# Key environment variables:
# UCXPY_PROGRESS_MODE=threading|blocking|polling
# UCXPY_ENABLE_DELAYED_SUBMISSION=0|1
# UCXPY_ENABLE_PYTHON_FUTURE=0|1
```

### Distributed tests (Dask)
```bash
./ci/run_python_distributed.sh
```

## Linting & Formatting

Pre-commit hooks cover all languages:
```bash
pre-commit run --all-files
```

- **C++**: `clang-format` (v20) + `cpplint` — style in `.clang-format`, `CPPLINT.cfg` (line length 100)
- **Python/Cython**: `ruff` (v0.14) — line length 88, rules E/F/W
- **CMake**: `cmakelang`
- **Shell**: `shellcheck`
- **Copyright**: BSD-3-Clause SPDX headers required on all source files

Check style only:
```bash
./ci/check_style.sh
```

## Architecture

### C++ Layer (`cpp/`)

The C++ API follows a strict ownership hierarchy:

```
Context → Worker → Endpoint / Listener
                      └── Requests (RequestTag, RequestAm, RequestStream, RequestMem, RequestFlush, RequestEndpointClose)
```

- **Context** (`cpp/include/ucxx/context.h`): Wraps `ucp_context_t`. Manages UCX feature flags (TAG, WAKEUP, STREAM, AM, RMA) and configuration.
- **Worker** (`cpp/include/ucxx/worker.h`): Wraps `ucp_worker_t`. Manages progress (thread/blocking/polling), delayed submission, and inflight request tracking.
- **Endpoint** (`cpp/include/ucxx/endpoint.h`): Wraps `ucp_ep_t`. Connection to a remote peer. Tracks its own inflight requests.
- **Listener** (`cpp/include/ucxx/listener.h`): Wraps `ucp_listener_t`. Accepts connections via callbacks.
- **Requests**: All operations return request objects. The base is `Request`; concrete types are in `cpp/include/ucxx/request_*.h`. Requests are created via factory functions in `constructors.h`.
- **Buffer** / **MemoryHandle** / **RemoteKey**: Memory management primitives for host and CUDA memory.

### Python Layer (`python/ucxx/ucxx/`)

- **`_lib/`**: Low-level Cython bindings (synchronous). Thin wrappers over the C++ API.
- **`_lib_async/`**: High-level async Python API. Uses a `notifier_thread.py` to bridge C++ callbacks to Python asyncio futures. Progress is driven by `UCXPY_PROGRESS_MODE`.
- **`core.py`**: Synchronous Python interface.
- **`__init__.py`**: Sets up environment, checks UCX/CUDA versions, configures logging.

### Python Bindings (`python/libucxx/`)

A separate Python package that wraps the compiled C++ shared library for distribution.

### Dask Integration (`python/distributed-ucxx/`)

Implements the Dask Distributed `Comm` API using UCXX as the transport. Entry point: `distributed_ucxx/ucxx.py`.

### Progress Modes

Worker progress is a central concept. The `UCXPY_PROGRESS_MODE` environment variable (or C++ equivalent) controls how the UCX worker is progressed:
- `threading`: Background thread calls `ucp_worker_progress()` continuously
- `blocking`: Uses UCX wakeup/epoll mechanism
- `polling`: Application polls manually

Delayed submission (`UCXPY_ENABLE_DELAYED_SUBMISSION`) batches requests before submitting to reduce locking overhead.

## Benchmarks

```bash
# C++ benchmark
./benchmarks/ucxx_perftest -s 1000000000 -n 10 -P polling

# Python benchmark (async)
python -m ucxx.benchmarks.send_recv --backend ucxx-async --progress-mode polling \
  -n 10 -s 10000000 --rmm-init-pool-size 10000000

# Python benchmark (sync)
python -m ucxx.benchmarks.send_recv --backend ucxx --n-iter 10 -s 10000000
```

## Logging

```bash
# C++ logging (UCX levels: FATAL, ERROR, WARN, INFO, DEBUG, TRACE)
UCX_LOG_LEVEL=DEBUG ./your_program

# Python logging
UCXPY_LOG_LEVEL=DEBUG python your_script.py
```
