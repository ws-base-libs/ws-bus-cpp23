#ifndef WS_BUS_BUS_H_
#define WS_BUS_BUS_H_

#include <ws/bus/bus_error.h>
#include <ws/bus/ring_buffer.h>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <string_view>
#include <type_traits>
#include <typeindex>
#include <utility>

namespace ws::core::bus {

using CorrelationId = std::uint64_t;
inline constexpr CorrelationId kNoCorrelationId = 0;

[[nodiscard]] CorrelationId next_correlation_id() noexcept;

struct EnvelopeMeta {
  CorrelationId correlation_id = kNoCorrelationId;
  std::uint64_t sequence = 0;
  std::string target;
};

template <typename T>
struct EventEnvelope {
  T payload;
  EnvelopeMeta meta{};
};

template <typename T>
struct CommandEnvelope {
  T payload;
  EnvelopeMeta meta{};
};

struct CommandOptions {
  std::string target;
  CorrelationId correlation_id = kNoCorrelationId;
};

struct EndpointConfig {
  std::string name;
  std::size_t queue_capacity = 64;
  OverflowPolicy overflow_policy = OverflowPolicy::Reject;
};

struct EndpointStats {
  RingBufferStats queue{};
  std::size_t dispatched_count = 0;
  std::size_t skipped_inactive_count = 0;
  std::size_t handler_error_count = 0;
};

using FatalHandler = std::function<void(const BusError&)>;

namespace detail {

struct BusState;
using ErasedHandler = std::function<BusResult<void>(const void*)>;

template <typename R>
concept HandlerReturnType = std::same_as<R, void> || std::same_as<R, BusResult<void>>;

}  // namespace detail

template <typename Handler, typename Event>
concept EventHandlerFor =
    (std::invocable<Handler&, const EventEnvelope<Event>&> &&
     detail::HandlerReturnType<std::invoke_result_t<Handler&, const EventEnvelope<Event>&>>) ||
    (std::invocable<Handler&, const Event&> &&
     detail::HandlerReturnType<std::invoke_result_t<Handler&, const Event&>>);

template <typename Handler, typename Command>
concept CommandHandlerFor =
    (std::invocable<Handler&, const CommandEnvelope<Command>&> &&
     detail::HandlerReturnType<std::invoke_result_t<Handler&, const CommandEnvelope<Command>&>>) ||
    (std::invocable<Handler&, const Command&, CorrelationId> &&
     detail::HandlerReturnType<std::invoke_result_t<Handler&, const Command&, CorrelationId>>) ||
    (std::invocable<Handler&, const Command&> &&
     detail::HandlerReturnType<std::invoke_result_t<Handler&, const Command&>>);

class SubscriptionHandle {
 public:
  SubscriptionHandle() noexcept = default;
  SubscriptionHandle(std::weak_ptr<detail::BusState> state, std::uint64_t registration_id) noexcept;

  SubscriptionHandle(const SubscriptionHandle&) = delete;
  SubscriptionHandle& operator=(const SubscriptionHandle&) = delete;

  SubscriptionHandle(SubscriptionHandle&& other) noexcept;
  SubscriptionHandle& operator=(SubscriptionHandle&& other) noexcept;

  ~SubscriptionHandle();

  void unsubscribe() noexcept;
  void release() noexcept;
  [[nodiscard]] bool active() const noexcept;

 private:
  std::weak_ptr<detail::BusState> state_;
  std::uint64_t registration_id_ = 0;
};

using RegistrationHandle = SubscriptionHandle;

class Endpoint {
 public:
  struct Impl;

  explicit Endpoint(std::unique_ptr<Impl> impl);
  ~Endpoint();

  Endpoint(const Endpoint&) = delete;
  Endpoint& operator=(const Endpoint&) = delete;
  Endpoint(Endpoint&&) = delete;
  Endpoint& operator=(Endpoint&&) = delete;

  [[nodiscard]] std::string_view name() const noexcept;
  [[nodiscard]] std::size_t capacity() const noexcept;
  [[nodiscard]] OverflowPolicy overflow_policy() const noexcept;
  [[nodiscard]] std::size_t pending_count() const noexcept;
  [[nodiscard]] EndpointStats stats() const noexcept;
  [[nodiscard]] bool worker_running() const noexcept;
  [[nodiscard]] bool stopped() const noexcept;

  // Dispatches at most one active queued item serially on the calling thread.
  // Returns true if a message was dispatched, false if the inbox was empty.
  [[nodiscard]] BusResult<bool> poll_one();

  // Drains up to max_messages items (0 = drain until empty) serially on the calling thread.
  // Returns the number of dispatched messages, or the first handler error encountered.
  [[nodiscard]] BusResult<std::size_t> drain(std::size_t max_messages = 0);

  // Starts a dedicated worker thread that serially dispatches messages in arrival order.
  [[nodiscard]] BusResult<void> start_worker();

  // Stops accepting new messages on this endpoint, drains all remaining queued messages
  // cleanly, and joins the worker thread if running.
  [[nodiscard]] BusResult<std::size_t> stop_and_drain();

 private:
  friend class Bus;
  friend struct detail::BusState;

  std::unique_ptr<Impl> impl_;
};

class Bus {
 public:
  Bus();
  ~Bus();

  Bus(const Bus&) = delete;
  Bus& operator=(const Bus&) = delete;
  Bus(Bus&&) = delete;
  Bus& operator=(Bus&&) = delete;

  [[nodiscard]] BusResult<std::shared_ptr<Endpoint>> create_endpoint(EndpointConfig config);

  void set_fatal_handler(FatalHandler handler);

  [[nodiscard]] bool is_stopped() const noexcept;
  [[nodiscard]] std::size_t fatal_handler_exception_count() const noexcept;

  template <typename Event, typename Handler>
    requires EventHandlerFor<std::decay_t<Handler>, std::decay_t<Event>>
  [[nodiscard]] BusResult<SubscriptionHandle> subscribe(const std::shared_ptr<Endpoint>& endpoint,
                                                        Handler&& handler) {
    using EventT = std::decay_t<Event>;
    using HandlerT = std::decay_t<Handler>;

    auto wrapped = std::make_shared<detail::ErasedHandler>([fn = HandlerT(std::forward<Handler>(
                                                                handler))](const void* raw) mutable
                                                               -> BusResult<void> {
      const auto& envelope = *static_cast<const EventEnvelope<EventT>*>(raw);
      if constexpr (std::invocable<HandlerT&, const EventEnvelope<EventT>&>) {
        if constexpr (std::same_as<std::invoke_result_t<HandlerT&, const EventEnvelope<EventT>&>,
                                   BusResult<void>>) {
          return fn(envelope);
        } else {
          fn(envelope);
          return {};
        }
      } else {
        if constexpr (std::same_as<std::invoke_result_t<HandlerT&, const EventT&>,
                                   BusResult<void>>) {
          return fn(envelope.payload);
        } else {
          fn(envelope.payload);
          return {};
        }
      }
    });

    return subscribe_erased(endpoint, std::type_index(typeid(EventT)), std::move(wrapped));
  }

  template <typename Event>
  [[nodiscard]] BusResult<void> publish(Event event,
                                        CorrelationId correlation_id = kNoCorrelationId) {
    using EventT = std::decay_t<Event>;
    const std::uint64_t seq = allocate_sequence();
    auto envelope = std::make_shared<const EventEnvelope<EventT>>(
        EventEnvelope<EventT>{.payload = std::move(event),
                              .meta = EnvelopeMeta{
                                  .correlation_id = correlation_id,
                                  .sequence = seq,
                                  .target = {},
                              }});
    return publish_erased(std::type_index(typeid(EventT)), envelope);
  }

  template <typename Command, typename Handler>
    requires CommandHandlerFor<std::decay_t<Handler>, std::decay_t<Command>>
  [[nodiscard]] BusResult<RegistrationHandle> register_command_handler(
      const std::shared_ptr<Endpoint>& endpoint, Handler&& handler, std::string target = {}) {
    using CommandT = std::decay_t<Command>;
    using HandlerT = std::decay_t<Handler>;

    auto wrapped = std::make_shared<detail::ErasedHandler>([fn = HandlerT(std::forward<Handler>(
                                                                handler))](const void* raw) mutable
                                                               -> BusResult<void> {
      const auto& envelope = *static_cast<const CommandEnvelope<CommandT>*>(raw);
      if constexpr (std::invocable<HandlerT&, const CommandEnvelope<CommandT>&>) {
        if constexpr (std::same_as<
                          std::invoke_result_t<HandlerT&, const CommandEnvelope<CommandT>&>,
                          BusResult<void>>) {
          return fn(envelope);
        } else {
          fn(envelope);
          return {};
        }
      } else if constexpr (std::invocable<HandlerT&, const CommandT&, CorrelationId>) {
        if constexpr (std::same_as<std::invoke_result_t<HandlerT&, const CommandT&, CorrelationId>,
                                   BusResult<void>>) {
          return fn(envelope.payload, envelope.meta.correlation_id);
        } else {
          fn(envelope.payload, envelope.meta.correlation_id);
          return {};
        }
      } else {
        if constexpr (std::same_as<std::invoke_result_t<HandlerT&, const CommandT&>,
                                   BusResult<void>>) {
          return fn(envelope.payload);
        } else {
          fn(envelope.payload);
          return {};
        }
      }
    });

    return register_command_erased(endpoint, std::type_index(typeid(CommandT)), std::move(target),
                                   std::move(wrapped));
  }

  template <typename Command>
  [[nodiscard]] BusResult<CorrelationId> send_command(Command command,
                                                      CommandOptions options = {}) {
    using CommandT = std::decay_t<Command>;
    const CorrelationId effective_id =
        options.correlation_id == kNoCorrelationId ? next_correlation_id() : options.correlation_id;
    const std::uint64_t seq = allocate_sequence();
    auto target_copy = options.target;
    auto envelope = std::make_shared<const CommandEnvelope<CommandT>>(
        CommandEnvelope<CommandT>{.payload = std::move(command),
                                  .meta = EnvelopeMeta{
                                      .correlation_id = effective_id,
                                      .sequence = seq,
                                      .target = std::move(options.target),
                                  }});
    return send_command_erased(std::type_index(typeid(CommandT)), target_copy, effective_id,
                               std::move(envelope));
  }

  template <typename Command>
  [[nodiscard]] BusResult<CorrelationId> send_command(Command command, CorrelationId correlation_id,
                                                      std::string target = {}) {
    return send_command(std::move(command), CommandOptions{
                                                .target = std::move(target),
                                                .correlation_id = correlation_id,
                                            });
  }

  // Drains all non-worker endpoints until quiescent (up to max_rounds passes).
  [[nodiscard]] BusResult<std::size_t> drain_all(std::size_t max_rounds = 1024);

  // Stops accepting new messages/registrations across the bus, drains every endpoint
  // cleanly, and joins all endpoint worker threads.
  [[nodiscard]] BusResult<std::size_t> stop_and_drain();

 private:
  [[nodiscard]] std::uint64_t allocate_sequence() noexcept;

  [[nodiscard]] BusResult<SubscriptionHandle> subscribe_erased(
      const std::shared_ptr<Endpoint>& endpoint, std::type_index event_type,
      std::shared_ptr<detail::ErasedHandler> handler);

  [[nodiscard]] BusResult<void> publish_erased(std::type_index event_type,
                                               const std::shared_ptr<const void>& envelope);

  [[nodiscard]] BusResult<RegistrationHandle> register_command_erased(
      const std::shared_ptr<Endpoint>& endpoint, std::type_index command_type, std::string target,
      std::shared_ptr<detail::ErasedHandler> handler);

  [[nodiscard]] BusResult<CorrelationId> send_command_erased(std::type_index command_type,
                                                             std::string_view target,
                                                             CorrelationId correlation_id,
                                                             std::shared_ptr<const void> envelope);

  std::shared_ptr<detail::BusState> state_;
};

}  // namespace ws::core::bus

namespace ws {

using core::bus::Bus;
using core::bus::CommandEnvelope;
using core::bus::CommandHandlerFor;
using core::bus::CommandOptions;
using core::bus::CorrelationId;
using core::bus::Endpoint;
using core::bus::EndpointConfig;
using core::bus::EndpointStats;
using core::bus::EnvelopeMeta;
using core::bus::EventEnvelope;
using core::bus::EventHandlerFor;
using core::bus::FatalHandler;
using core::bus::kNoCorrelationId;
using core::bus::next_correlation_id;
using core::bus::RegistrationHandle;
using core::bus::SubscriptionHandle;

}  // namespace ws

#endif  // WS_BUS_BUS_H_
