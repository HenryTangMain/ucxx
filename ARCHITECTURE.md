# UCXX Software Architecture

## Overview

```
┌─────────────────────────────────────────────────────────────────────┐
│                        User Application                             │
│              (Python async/await or synchronous code)               │
└────────────────────────────┬────────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────────┐
│                   Dask Distributed Layer                            │
│               distributed-ucxx  (distributed_ucxx/)                │
│   Implements Dask Comm/Listener interface over ucxx async API       │
└────────────────────────────┬────────────────────────────────────────┘
                             │
┌────────────────────────────▼────────────────────────────────────────┐
│                  Python Async API  (_lib_async/)                    │
│                                                                     │
│   ApplicationContext ──creates──► Endpoint / Listener               │
│         │                              │                            │
│   UCXWorker progress              async send() / recv()             │
│   (thread | polling | blocking)   send_obj() / recv_obj()           │
│         │                         send_multi() / recv_multi()       │
│   NotifierThread                       │                            │
│   (bridges C++ futures → asyncio)      │                            │
└──────────────────────────────────┬─────┘────────────────────────────┘
                                   │
┌──────────────────────────────────▼──────────────────────────────────┐
│               Cython Bindings  (_lib/ — libucxx.pyx)                │
│                                                                     │
│   UCXContext   UCXWorker   UCXEndpoint   UCXListener                │
│   UCXAddress   UCXRequest  UCXBufferRequest(s)                      │
│                                                                     │
│   Array wrapper  ─── Python buffer protocol / __cuda_array_interface│
│   (host: NumPy) (device: CuPy / RMM)                               │
└──────────────────────────────────┬──────────────────────────────────┘
                                   │   C++ shared_ptr<T>
┌──────────────────────────────────▼──────────────────────────────────┐
│                  C++ Library  (libucxx  /  cpp/)                    │
│                                                                     │
│   Context ──creates──► Worker ──creates──► Endpoint / Listener      │
│                            │                    │                   │
│                     InflightRequests      Request subtypes          │
│                     DelayedSubmission     (Tag, AM, Stream,         │
│                     ProgressThread         Mem, Flush, Close)       │
│                     FuturePool                  │                   │
│                                          Buffer / MemoryHandle      │
│                                          RemoteKey / Address        │
└──────────────────────────────────┬──────────────────────────────────┘
                                   │   ucp_*_h handles
┌──────────────────────────────────▼──────────────────────────────────┐
│                      UCX (libucx / libucp)                          │
│                                                                     │
│   ucp_context_h   ucp_worker_h   ucp_ep_h   ucp_listener_h         │
│   ucp_request_h   ucp_address_t  ucp_mem_h                         │
└─────────────────────────────────────────────────────────────────────┘
```

---

## C++ Class Hierarchy

```
Component  (base: shared parent reference)
├── Context          wraps ucp_context_h; owns feature flags & config
├── Worker           wraps ucp_worker_h; drives progress & submissions
├── Endpoint         wraps ucp_ep_h; per-peer connection
├── Listener         wraps ucp_listener_h; accepts incoming connections
├── Address          wraps ucp_address_t*; serializable worker address
├── Request  (abstract)
│   ├── RequestTag            ucp_tag_send/recv_nbx
│   ├── RequestAm             ucp_am_send/recv_nbx
│   ├── RequestStream         ucp_stream_send/recv_nbx
│   ├── RequestMem            RMA put/get
│   ├── RequestFlush          worker/endpoint flush
│   └── RequestEndpointClose  graceful ep teardown
├── Buffer  (abstract)
│   ├── HostBuffer            malloc'd host memory
│   └── RmmBuffer             RMM device memory
├── MemoryHandle     CUDA memory registration (ucp_mem_h)
└── RemoteKey        RMA remote key (ucp_rkey_h)
```

---

## Request Data Types  (`request_data.h`)

```
namespace data {
  TagSend / TagReceive       ─── tag + buffer pointer + length
  AmSend / AmReceive         ─── AM id + header + buffer + flags + policies
  Stream                     ─── stream buffer + length
  Mem                        ─── RMA remote key + remote addr + local buffer
  Flush                      ─── no payload (worker or endpoint scope)
  EndpointClose              ─── force flag
}
```

All request types share the `Request` base lifecycle:
```
create ──► process ──► ucp_*_nbx() ──► [worker progress] ──► callback/future ──► destroy
               │
          (if delayed submission: enqueue → flush on next progress tick)
```

---

## Python Async Object Model

```
ApplicationContext
 ├── _context  : UCXContext   (Cython → C++ Context)
 ├── _worker   : UCXWorker    (Cython → C++ Worker)
 ├── progress_mode            (ThreadMode | PollingMode | BlockingMode)
 ├── _notifier_thread         (delivers C++ futures to asyncio event loop)
 └── methods:
      create_endpoint(host, port) ──────────────────────► Endpoint
      create_endpoint_from_worker_address(addr) ────────► Endpoint
      create_listener(callback, port) ──────────────────► Listener

Endpoint
 ├── _ep  : UCXEndpoint       (Cython → C++ Endpoint)
 └── methods:
      send(buffer, tag)         async  ─► UCXRequest.wait()
      recv(buffer, tag)         async  ─► UCXRequest.wait()
      send_multi(buffers, tag)  async  ─► UCXBufferRequests.wait()
      recv_multi(tag)           async  ─► UCXBufferRequests.wait()
      send_obj(obj)             async  (serializes then send_multi)
      recv_obj()                async  (recv_multi then deserializes)
      am_send(buffer)           async
      am_recv()                 async
      close()                   async

Listener
 ├── _listener : UCXListener  (Cython → C++ Listener)
 └── on_connection_callback    creates Endpoint per accepted connection
```

---

## Send / Recv Data Flow

```
                    ┌─────────────────────────────────┐
await ep.send(buf)  │  _lib_async / Endpoint.send()   │
                    │  1. Array(buf) → raw ptr + len   │
                    │  2. tag = hash(internal, user)   │
                    │  3. ep._ep.tag_send(arr, tag)    │
                    └──────────────┬──────────────────┘
                                   │ Cython call
                    ┌──────────────▼──────────────────┐
                    │  _lib / UCXEndpoint.tag_send()  │
                    │  Releases GIL, calls C++         │
                    └──────────────┬──────────────────┘
                                   │ C++ method
                    ┌──────────────▼──────────────────┐
                    │  C++ Endpoint::tagSend()        │
                    │  1. Build data::TagSend          │
                    │  2. createRequestTag()           │
                    │  3. Request::process()           │
                    │  4. ucp_tag_send_nbx()           │
                    │  5. Register in inflightRequests │
                    │  6. Create Python future         │
                    └──────────────┬──────────────────┘
                                   │ returns UCXRequest
                    ┌──────────────▼──────────────────┐
                    │  Worker Progress Loop           │
                    │  ucp_worker_progress()           │
                    │  → UCP completes transfer        │
                    │  → completion callback fires     │
                    │  → future.set_result()           │
                    └──────────────┬──────────────────┘
                                   │ asyncio future resolved
                    ┌──────────────▼──────────────────┐
                    │  await request.wait() returns   │
                    └─────────────────────────────────┘
```

---

## Worker Progress Modes

```
UCXPY_PROGRESS_MODE
        │
        ├─ threading ──► WorkerProgressThread (background thread)
        │                continuously calls ucp_worker_progress()
        │                application awaits futures with zero blocking
        │
        ├─ polling ───► Application event loop calls worker.progress()
        │                at each asyncio await point
        │
        └─ blocking ──► Explicit worker.progress() calls
                         synchronous semantics
```

---

## Memory Buffer Types

```
Python object
     │
     ▼
Array wrapper (_lib/arr.pyx)
     ├── has __cuda_array_interface__  ──► CUDA device memory (CuPy / RMM)
     ├── has __array_interface__       ──► Host memory (NumPy)
     └── supports buffer protocol      ──► Host memory (bytes / bytearray)
          │
          ▼
     (ptr, length, memory_type)  passed to C++ Request
          │
          ▼
     C++ Buffer subclass
          ├── HostBuffer   (malloc)
          └── RmmBuffer    (RMM pool — requires UCXX_ENABLE_RMM)
```

---

## Dask Distributed Integration

```
Dask Scheduler / Workers
        │
        │  distributed.comm API
        ▼
distributed_ucxx.ucxx
        ├── UCXConnector   implements connect(addr) → Comm
        ├── UCXListener    implements listen(addr)  → Listener
        └── UCXComm        implements send(msg) / recv() → Comm
                │
                │  wraps
                ▼
        _lib_async.Endpoint / Listener
                │
                │  wraps
                ▼
        C++ libucxx (Context / Worker / Endpoint)
                │
                ▼
              UCX
```

---

## Concurrency & Thread Safety

```
C++ Thread Safety
  ├── Worker::_inflightRequestsMutex   guards request pool add/remove
  ├── Endpoint::_mutex                 guards close sequencing
  └── Request::_mutex                  guards status transitions

Python Async Safety
  ├── Single asyncio event loop (application thread)
  ├── NotifierThread delivers completed futures cross-thread
  │     └── calls loop.call_soon_threadsafe(future.set_result, ...)
  └── GIL released during ucp_*_nbx() calls (Cython nogil blocks)
```

---

## Package Layout

```
ucxx/
├── cpp/
│   ├── include/ucxx/     C++ public headers
│   ├── src/              C++ implementations
│   ├── tests/            GoogleTest C++ tests
│   ├── benchmarks/       ucxx_perftest binary
│   └── examples/
├── python/
│   ├── ucxx/             Main Python package
│   │   └── ucxx/
│   │       ├── _lib/     Cython synchronous bindings
│   │       ├── _lib_async/ Async high-level API
│   │       ├── benchmarks/
│   │       └── examples/
│   ├── libucxx/          Python wrapper for C++ shared library
│   └── distributed-ucxx/ Dask Distributed backend
├── cmake/                RAPIDS CMake utilities
├── conda/                Conda build recipes
└── ci/                   CI scripts
```
