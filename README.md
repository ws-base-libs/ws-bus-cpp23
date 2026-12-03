# ws-bus-cpp23

Domain-free C++23 event bus, directed command dispatch, typed blocking request/response, ambient `MessageContext` propagation, and bounded ring-buffer base library.

## Why

Direct cross-module method calls tightly couple subsystems: adding a listener or changing a consumer forces edits across producers, and synchronous callbacks invite re-entrancy bugs and call-stack recursion.

`ws-bus-cpp23` separates producers from consumers behind explicit bounded `Endpoint` queues:

- **Events** (`subscribe` / `publish`) fan out past-tense facts to any number of subscribers without ever synchronously invoking handlers on the publisher's stack.
- **Directed commands** (`register_command_handler` / `send_command`) enforce a unique handler per `(CommandType, target)` and return a `CorrelationId` for async correlation.
- **Blocking request/response** (`register_request_handler` / `send_request`) dispatches onto the target endpoint's bounded queue and waits for a typed `Reply` (with optional timeout, reply-type checking, deadlock protection, and clean shutdown wakeup).
- **Ambient `MessageContext`** (`correlation_id` + `source` sender name) is scoped to every handler dispatch and automatically inherited across chained `publish`, `send_command`, and `send_request` calls — and attached to `BusError.context` on failures.

## Public Headers & CMake Targets

- **Headers:**
  - `#include <ws/bus/bus_error.h>` — `BusErrorCode`, `BusError`, `BusResult<T>`, `to_string(BusErrorCode)`, `format_bus_error()`
  - `#include <ws/bus/ring_buffer.h>` — `RingBuffer<T>`, `OverflowPolicy`, `PushStatus`, `RingBufferStats`, `to_string(OverflowPolicy)`, `to_string(PushStatus)`
  - `#include <ws/bus/bus.h>` — `Bus`, `Endpoint`, `EndpointConfig`, `EndpointStats`, `SubscriptionHandle`, `RegistrationHandle`, `CorrelationId`, `kNoCorrelationId`, `next_correlation_id()`, `MessageContext`, `current_context()`, `current_correlation_id()`, `current_source()`, `describe_context()`, `EnvelopeMeta`, `EventEnvelope<T>`, `CommandEnvelope<T>`, `CommandOptions`, `EventHandlerFor`, `CommandHandlerFor`, `RequestHandlerFor`, `FatalHandler`
- **Namespaces:** Defined in `namespace ws::core::bus` and re-exported in `namespace ws`.
- **CMake Targets:** `ws-bus-cpp23` (`STATIC`) and alias `ws::bus`.
- **C++ Standard:** C++23 (`cxx_std_23`).
- **Dependencies:** `ws-error-cpp23` (`ws::error`, v0.2.0+) and `Threads::Threads`. Catch2 v3 is used only for standalone unit tests.

> [!IMPORTANT]
> **RAII Handle Lifetime (`SubscriptionHandle` / `RegistrationHandle`):**
> `subscribe()`, `register_command_handler()`, and `register_request_handler()` all return a `[[nodiscard]]` RAII handle (`SubscriptionHandle` / `RegistrationHandle`). **Destroying the handle immediately unsubscribes or unregisters the handler.**
>
> Never discard the return value (e.g. `(void)bus.subscribe<...>(...)`), or the registration is removed before the next statement executes. Store handles as member variables or in a `std::vector<ws::SubscriptionHandle>` for the lifetime of the component, or call `handle.release()` explicitly when you want the registration to live until `Bus` destruction.

## Quickstart

### 1. Typed Events (Non-Recursive Pub/Sub)

```cpp
#include <ws/bus/bus.h>

#include <string>

struct AssetLoaded {
  std::string name;
};

ws::Bus bus;
auto ep = bus.create_endpoint({
    .name = "ui-endpoint",
    .queue_capacity = 64,
    .overflow_policy = ws::OverflowPolicy::DropOldest,
});

// Keep the handle alive for as long as the subscription should remain active.
auto sub = bus.subscribe<AssetLoaded>(*ep, [](const AssetLoaded& ev) {
  // Runs serially when the endpoint drains (or on its worker thread).
  (void)ev.name;
});

auto pub = bus.publish(AssetLoaded{.name = "mesh-01"});
auto drained = (*ep)->drain();  // Or call (*ep)->start_worker() for a background thread.
```

### 2. Async Directed Commands

```cpp
struct SaveDocument {
  std::string path;
};
struct DocumentSaved {
  std::string path;
};

auto storage_ep = bus.create_endpoint({.name = "storage", .queue_capacity = 32});
auto client_ep = bus.create_endpoint({.name = "client", .queue_capacity = 32});

auto cmd_reg = bus.register_command_handler<SaveDocument>(
    *storage_ep, [&](const SaveDocument& cmd, ws::CorrelationId cid) {
      // Publishing inside a handler automatically inherits ambient correlation_id & source.
      (void)bus.publish(DocumentSaved{.path = cmd.path}, cid);
    });

auto reply_sub = bus.subscribe<DocumentSaved>(
    *client_ep, [](const ws::EventEnvelope<DocumentSaved>& env) {
      (void)env.meta.correlation_id;
      (void)env.payload.path;
    });

auto corr = bus.send_command(SaveDocument{.path = "/tmp/doc.json"},
                             ws::CommandOptions{.source = "editor"});
(void)bus.drain_all();
```

### 3. Typed Blocking Request / Response (with Timeout)

```cpp
#include <chrono>

struct ComputeSquare {
  int value = 0;
};

auto worker_ep = bus.create_endpoint({
    .name = "compute-worker",
    .queue_capacity = 32,
    .overflow_policy = ws::OverflowPolicy::Block,
});
(void)(*worker_ep)->start_worker();

// Handler may take (const Request&), (const Request&, const EnvelopeMeta&),
// (const Request&, CorrelationId), or (const CommandEnvelope<Request>&),
// and return Reply or BusResult<Reply>.
auto req_reg = bus.register_request_handler<ComputeSquare>(
    *worker_ep, [](const ComputeSquare& req) -> int { return req.value * req.value; });

auto reply = bus.send_request<int>(
    ComputeSquare{.value = 9},
    ws::CommandOptions{.source = "api-gateway"},
    std::chrono::milliseconds{100});

if (reply) {
  // *reply == 81
} else {
  // Possible errors: NoCommandHandler, Timeout, HandlerThrew, BusStopped,
  // InvalidArgument (e.g. reply type mismatch or same-endpoint deadlock), QueueFull.
  const std::string formatted = ws::format_bus_error(reply.error());
  (void)formatted;
}

(void)bus.stop_and_drain();
```

### 4. Ambient `MessageContext` Inheritance

Every dispatched message binds a thread-local `MessageContext{correlation_id, source}` for the duration of the handler and restores the previous context on exit (even if the handler throws).

```cpp
auto sub_a = bus.subscribe<EventA>(*ep_a, [&](const EventA&) {
  // Inspect who triggered this work:
  auto cid = ws::current_correlation_id();  // std::optional<CorrelationId>
  auto src = ws::current_source();          // std::optional<std::string>
  (void)cid;
  (void)src;

  // Chained publish/send_command/send_request automatically inherits both
  // correlation_id and source unless explicitly overridden.
  (void)bus.publish(EventB{});
});

// Seed the root context explicitly at an ingress boundary:
(void)bus.publish(EventA{}, ws::MessageContext{
                                .correlation_id = ws::next_correlation_id(),
                                .source = "http-ingress",
                            });
```

Failures produced by the bus attach `describe_context(ctx)` entries (`correlation_id=<id>`, `source=<name>`) to `BusError.context`, which `ws::format_bus_error()` renders automatically.

## Overflow Policies & Backpressure

Each `Endpoint` owns a fixed-capacity `RingBuffer` configured with one of four `OverflowPolicy` modes:

| Policy | Behavior when endpoint queue is full | Typical use |
|---|---|---|
| `OverflowPolicy::Reject` (default) | Returns `BusErrorCode::QueueFull` immediately without blocking. | Strict capacity limits where callers handle failure explicitly. |
| `OverflowPolicy::Block` | Publisher blocks until the endpoint consumes an item, or wakes with `BusErrorCode::BusStopped` on `stop_and_drain()`. Self-enqueue on a full endpoint dispatch thread returns `BusErrorCode::QueueFull` instead of deadlocking. | Lossless delivery with backpressure to producers. |
| `OverflowPolicy::DropOldest` | Evicts the oldest queued entry to enqueue the incoming item (`PushStatus::DroppedOldest`). | State snapshots / telemetry where freshest data wins. |
| `OverflowPolicy::DropNewest` | Discards the incoming item and preserves queued entries (`PushStatus::DroppedNewest`). | Rate-limited sampling without stalling publishers. |

Note: When `RingBuffer<T>` is instantiated directly outside an `Endpoint`, it remains strictly non-blocking; pushing to a full `RingBuffer<T>` configured with `OverflowPolicy::Block` returns `BusErrorCode::QueueFull` so external synchronization (such as `Endpoint`) controls waiting.

Enum string helpers are available in both `ws::core::bus` and `ws`:
- `ws::to_string(ws::BusErrorCode)` — `"QueueFull"`, `"NoCommandHandler"`, `"DuplicateCommandHandler"`, `"BusStopped"`, `"InvalidArgument"`, `"HandlerThrew"`, `"Timeout"`
- `ws::to_string(ws::OverflowPolicy)` — `"DropOldest"`, `"DropNewest"`, `"Reject"`, `"Block"`
- `ws::to_string(ws::PushStatus)` — `"Enqueued"`, `"DroppedOldest"`, `"DroppedNewest"`

## Consuming via CMake

`WS_BUS_BUILD_TESTS` defaults to `ON` when `ws-bus-cpp23` is configured as the top-level project and `OFF` when consumed as a subproject.

`ws-bus-cpp23` requires the `ws-error-cpp23` target. If `ws-error-cpp23` is not already defined in the parent CMake build, `ws-bus-cpp23` resolves it in this order:

1. `-DWS_ERROR_SOURCE_DIR=/path/to/ws-error-cpp23`
2. `$ENV{WS_ROOT}/ws-libs/ws-error-cpp23`
3. Sibling directory `${CMAKE_CURRENT_SOURCE_DIR}/../ws-error-cpp23`

### `add_subdirectory`

```cmake
add_subdirectory(external/ws-error-cpp23)
add_subdirectory(external/ws-bus-cpp23)

target_link_libraries(your_target PRIVATE ws::bus)
```

### `FetchContent`

```cmake
include(FetchContent)

FetchContent_Declare(
  ws_error_cpp23
  GIT_REPOSITORY https://github.com/ws-base-libs/ws-error-cpp23.git
  GIT_TAG v0.2.0
)
FetchContent_MakeAvailable(ws_error_cpp23)

FetchContent_Declare(
  ws_bus_cpp23
  GIT_REPOSITORY https://github.com/ws-base-libs/ws-bus-cpp23.git
  GIT_TAG v0.2.0
)
FetchContent_MakeAvailable(ws_bus_cpp23)

target_link_libraries(your_target PRIVATE ws::bus)
```

## API Reference Summary

### Error Types (`<ws/bus/bus_error.h>`)
- `enum class BusErrorCode : std::uint8_t { QueueFull, NoCommandHandler, DuplicateCommandHandler, BusStopped, InvalidArgument, HandlerThrew, Timeout }`
- `using BusError = ws::Error<BusErrorCode>`
- `template <typename T> using BusResult = ws::Result<T, BusErrorCode>`
- `to_string(BusErrorCode)` / `format_bus_error(const BusError&)`

### Ring Buffer (`<ws/bus/ring_buffer.h>`)
- `enum class OverflowPolicy : std::uint8_t { DropOldest, DropNewest, Reject, Block }`
- `enum class PushStatus : std::uint8_t { Enqueued, DroppedOldest, DroppedNewest }`
- `RingBufferStats` (`pushed_count`, `popped_count`, `dropped_oldest_count`, `dropped_newest_count`, `rejected_count`, `overflow_count()`)
- `RingBuffer<T>`: `create()`, `emplace()`, `push()`, `pop()`, `front()`, `clear()`, `capacity()`, `size()`, `empty()`, `full()`, `overflow_policy()`, `stats()`, `overflow_count()`, `reset_stats()`

### Bus & Endpoints (`<ws/bus/bus.h>`)
- **Correlation & context:** `CorrelationId`, `kNoCorrelationId`, `next_correlation_id()`, `MessageContext`, `current_context()`, `current_correlation_id()`, `current_source()`, `describe_context()`
- **Handles:** `SubscriptionHandle` / `RegistrationHandle` (move-only RAII: `unsubscribe()`, `release()`, `active()`)
- **Endpoint:** `name()`, `capacity()`, `overflow_policy()`, `pending_count()`, `stats()`, `worker_running()`, `stopped()`, `poll_one()`, `drain(max_messages = 0)`, `start_worker()`, `stop_and_drain()`
- **Bus:** `create_endpoint()`, `set_fatal_handler()`, `is_stopped()`, `fatal_handler_exception_count()`, `subscribe<Event>()`, `publish(event, correlation_id)` / `publish(event, MessageContext)`, `register_command_handler<Command>()`, `send_command()`, `register_request_handler<Request>()`, `send_request<Reply>(request, options = {}, timeout = std::nullopt)`, `drain_all()`, `stop_and_drain()`

## Design Notes

- **Non-recursive delivery:** `publish()`, `send_command()`, and `send_request()` enqueue into target endpoint ring buffers and never invoke handlers on the caller's stack.
- **Serial per-endpoint execution:** Each endpoint dispatches one message at a time in FIFO arrival order. Re-entrant `poll_one()`/`drain()` or self-targeting `send_request()` on the currently executing endpoint returns `BusErrorCode::InvalidArgument` immediately rather than deadlocking.
- **Exception firewall:** Exceptions thrown by event, command, or request handlers never escape bus boundaries; they are converted into `BusErrorCode::HandlerThrew` with endpoint `source` and `describe_context(ctx)`, forwarded to `FatalHandler`, and returned via `BusResult`.
- **Safe request lifecycle:** Reply types are validated via `std::type_index` before dispatch. Timed-out requests safely drop late replies; evicted, dropped, or unregistered requests immediately wake waiting callers with `QueueFull` or `NoCommandHandler`; `stop_and_drain()` wakes blocked callers with `BusStopped`.

## Standalone Build & Test

```bash
cmake --preset debug
cmake --build --preset debug
ctest --preset debug --output-on-failure
```

Available presets: `debug`, `release`, `asan`, `tsan`, `clang-debug`.
