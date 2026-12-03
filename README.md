# ws-bus-cpp23

Domain-free C++23 event bus, directed command dispatch, correlation ID, and bounded ring-buffer base library.

## Public Headers & Targets

- **Headers:**
  - `#include <ws/bus/bus_error.h>` — `BusErrorCode`, `BusError`, `BusResult<T>`, `to_string()`, `format_bus_error()`
  - `#include <ws/bus/ring_buffer.h>` — `RingBuffer<T>`, `OverflowPolicy`, `PushStatus`, `RingBufferStats`
  - `#include <ws/bus/bus.h>` — `Bus`, `Endpoint`, `EndpointConfig`, `EndpointStats`, `SubscriptionHandle`, `RegistrationHandle`, `CorrelationId`, `next_correlation_id()`, `EventEnvelope<T>`, `CommandEnvelope<T>`, `CommandOptions`, `FatalHandler`
- **CMake Targets:** `ws-bus-cpp23` (`STATIC`) and alias `ws::bus`
- **C++ Standard:** C++23 (`cxx_std_23`)
- **Dependencies:** `ws-error-cpp23` (`ws::error`) and `Threads::Threads`. Catch2 v3 is used only for standalone unit tests.

## Design Highlights

- **Non-recursive event broadcast:** `Bus::publish()` enqueues into each matching subscriber's bounded `Endpoint` inbox and never synchronously invokes handlers.
- **Single-handler directed commands:** `Bus::register_command_handler()` enforces a unique handler per `(CommandType, target)` (`DuplicateCommandHandler`), and `Bus::send_command()` returns `NoCommandHandler` when absent. Every command carries a `CorrelationId` (auto-generated if omitted) so response events correlate cleanly with requests.
- **Bounded ring buffer:** Fixed-capacity `RingBuffer<T>` supports `OverflowPolicy::DropOldest`, `OverflowPolicy::DropNewest`, and `OverflowPolicy::Reject`, with full push/pop/overflow counters.
- **Serial per-endpoint dispatch & clean drain:** Each `Endpoint` executes handlers serially in arrival order via `poll_one()`, `drain()`, or a dedicated worker thread (`start_worker()` + `stop_and_drain()`).
- **Exception firewall:** Exceptions thrown by handlers never cross public bus boundaries; they are caught, recorded as `BusErrorCode::HandlerThrew`, routed to the registered `FatalHandler`, and surfaced via `BusResult`.

## Standalone Build & Test

`WS_BUS_BUILD_TESTS` defaults to `ON` when configured as the top-level CMake project and `OFF` when consumed via `add_subdirectory` or `FetchContent`.

```bash
cmake --preset debug
cmake --build --preset debug
ctest --preset debug
```

Available presets: `debug`, `release`, `asan`, `tsan`, `clang-debug`.
