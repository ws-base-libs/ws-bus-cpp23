#include <ws/bus/bus.h>

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <typeindex>
#include <unordered_map>
#include <utility>
#include <vector>

namespace ws::core::bus {

CorrelationId next_correlation_id() noexcept {
  static std::atomic<std::uint64_t> counter{1};
  return counter.fetch_add(1, std::memory_order_relaxed);
}

namespace {

struct DeliveryItem {
  std::shared_ptr<const void> envelope;
  std::shared_ptr<detail::ErasedHandler> handler;
  std::shared_ptr<std::atomic<bool>> active;
};

struct CommandKey {
  std::type_index type;
  std::string target;
};

struct CommandKeyRef {
  std::type_index type;
  std::string_view target;
};

struct CommandKeyHash {
  using is_transparent = void;

  [[nodiscard]] std::size_t operator()(const CommandKey& key) const noexcept {
    return combine(key.type, key.target);
  }

  [[nodiscard]] std::size_t operator()(const CommandKeyRef& key) const noexcept {
    return combine(key.type, key.target);
  }

 private:
  [[nodiscard]] static std::size_t combine(std::type_index type, std::string_view target) noexcept {
    const std::size_t h1 = std::hash<std::type_index>{}(type);
    const std::size_t h2 = std::hash<std::string_view>{}(target);
    return h1 ^ (h2 + 0x9e3779b97f4a7c15ULL + (h1 << 6U) + (h1 >> 2U));
  }
};

struct CommandKeyEqual {
  using is_transparent = void;

  [[nodiscard]] bool operator()(const CommandKey& lhs, const CommandKey& rhs) const noexcept {
    return lhs.type == rhs.type && lhs.target == rhs.target;
  }

  [[nodiscard]] bool operator()(const CommandKey& lhs, const CommandKeyRef& rhs) const noexcept {
    return lhs.type == rhs.type && lhs.target == rhs.target;
  }

  [[nodiscard]] bool operator()(const CommandKeyRef& lhs, const CommandKey& rhs) const noexcept {
    return lhs.type == rhs.type && lhs.target == rhs.target;
  }
};

struct SubscriberEntry {
  std::uint64_t registration_id = 0;
  std::weak_ptr<Endpoint> endpoint;
  std::shared_ptr<detail::ErasedHandler> handler;
  std::shared_ptr<std::atomic<bool>> active;
};

enum class RegistrationKind : std::uint8_t {
  Event,
  Command,
};

struct RegistrationRecord {
  RegistrationKind kind = RegistrationKind::Event;
  std::type_index type{typeid(void)};
  std::string target;
  std::shared_ptr<std::atomic<bool>> active;
};

thread_local const Endpoint::Impl* g_active_dispatch_endpoint = nullptr;

class DispatchScopeGuard {
 public:
  explicit DispatchScopeGuard(const Endpoint::Impl* current) noexcept
      : previous_(g_active_dispatch_endpoint) {
    g_active_dispatch_endpoint = current;
  }

  ~DispatchScopeGuard() { g_active_dispatch_endpoint = previous_; }

  DispatchScopeGuard(const DispatchScopeGuard&) = delete;
  DispatchScopeGuard& operator=(const DispatchScopeGuard&) = delete;

 private:
  const Endpoint::Impl* previous_;
};

}  // namespace

namespace detail {

struct BusState {
  std::atomic<bool> stopped{false};
  std::atomic<std::uint64_t> next_sequence{1};
  std::atomic<std::size_t> fatal_handler_exception_count{0};

  mutable std::mutex registry_mutex;
  std::uint64_t next_registration_id = 1;
  std::vector<std::shared_ptr<Endpoint>> endpoints;
  std::unordered_map<std::type_index, std::vector<SubscriberEntry>> event_subscribers;
  std::unordered_map<CommandKey, SubscriberEntry, CommandKeyHash, CommandKeyEqual> command_handlers;
  std::unordered_map<std::uint64_t, RegistrationRecord> registrations;

  mutable std::mutex fatal_handler_mutex;
  FatalHandler fatal_handler;

  void notify_fatal(const BusError& error) noexcept {
    FatalHandler handler_copy;
    {
      std::scoped_lock lock(fatal_handler_mutex);
      handler_copy = fatal_handler;
    }
    if (!handler_copy) {
      return;
    }
    try {
      handler_copy(error);
    } catch (...) {
      fatal_handler_exception_count.fetch_add(1, std::memory_order_relaxed);
    }
  }

  [[nodiscard]] bool is_registration_active(std::uint64_t registration_id) const noexcept {
    if (registration_id == 0) {
      return false;
    }
    std::scoped_lock lock(registry_mutex);
    const auto it = registrations.find(registration_id);
    if (it == registrations.end()) {
      return false;
    }
    return it->second.active && it->second.active->load(std::memory_order_acquire);
  }

  void unsubscribe(std::uint64_t registration_id) noexcept {
    if (registration_id == 0) {
      return;
    }
    std::vector<SubscriberEntry> removed_entries;
    {
      std::scoped_lock lock(registry_mutex);
      const auto reg_it = registrations.find(registration_id);
      if (reg_it == registrations.end()) {
        return;
      }

      const RegistrationRecord record = std::move(reg_it->second);
      registrations.erase(reg_it);

      if (record.active) {
        record.active->store(false, std::memory_order_release);
      }

      if (record.kind == RegistrationKind::Event) {
        const auto sub_it = event_subscribers.find(record.type);
        if (sub_it != event_subscribers.end()) {
          auto& entries = sub_it->second;
          for (auto it = entries.begin(); it != entries.end();) {
            if (it->registration_id == registration_id) {
              removed_entries.push_back(std::move(*it));
              it = entries.erase(it);
            } else {
              ++it;
            }
          }
          if (entries.empty()) {
            event_subscribers.erase(sub_it);
          }
        }
      } else {
        const auto cmd_it =
            command_handlers.find(CommandKeyRef{.type = record.type, .target = record.target});
        if (cmd_it != command_handlers.end() && cmd_it->second.registration_id == registration_id) {
          removed_entries.push_back(std::move(cmd_it->second));
          command_handlers.erase(cmd_it);
        }
      }
    }
    // Destroy removed handler closures outside registry_mutex.
    removed_entries.clear();
  }
};

}  // namespace detail

struct Endpoint::Impl {
  std::string name;
  std::weak_ptr<detail::BusState> owner_state;

  // Strict lock hierarchy: lifecycle_mutex -> dispatch_mutex -> queue_mutex.
  std::mutex lifecycle_mutex;
  std::mutex dispatch_mutex;
  mutable std::mutex queue_mutex;
  std::condition_variable queue_cv;

  RingBuffer<DeliveryItem> queue;
  bool stop_requested = false;
  std::atomic<bool> worker_running_flag{false};
  std::atomic<std::size_t> dispatched_count{0};
  std::atomic<std::size_t> skipped_inactive_count{0};
  std::atomic<std::size_t> handler_error_count{0};
  std::atomic<std::size_t> worker_dispatched_count{0};
  std::thread worker;

  Impl(EndpointConfig config, std::weak_ptr<detail::BusState> owner)
      : name(std::move(config.name)),
        owner_state(std::move(owner)),
        queue(config.queue_capacity, config.overflow_policy) {}

  ~Impl() { shutdown_noexcept(); }

  [[nodiscard]] bool belongs_to(const std::shared_ptr<detail::BusState>& state) const noexcept {
    const auto locked = owner_state.lock();
    return locked != nullptr && locked == state;
  }

  [[nodiscard]] BusResult<PushStatus> enqueue(DeliveryItem item) {
    BusResult<PushStatus> result = PushStatus::Enqueued;
    {
      std::scoped_lock lock(queue_mutex);
      if (stop_requested) {
        return ws::unexpected_error(BusErrorCode::BusStopped, "endpoint is stopped", name);
      }
      result = queue.push(std::move(item));
      if (!result.has_value()) {
        return ws::unexpected_error(result.error().code, result.error().message, name);
      }
    }
    queue_cv.notify_one();
    return result;
  }

  [[nodiscard]] BusResult<bool> poll_one() {
    if (g_active_dispatch_endpoint == this) {
      return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                  "re-entrant dispatch on the same endpoint is not allowed", name);
    }

    std::scoped_lock dispatch_lock(dispatch_mutex);
    for (;;) {
      std::optional<DeliveryItem> maybe_item;
      {
        std::scoped_lock queue_lock(queue_mutex);
        maybe_item = queue.pop();
      }
      if (!maybe_item.has_value()) {
        return false;
      }

      DeliveryItem item = std::move(*maybe_item);
      if (!item.active || !item.active->load(std::memory_order_acquire)) {
        skipped_inactive_count.fetch_add(1, std::memory_order_relaxed);
        continue;
      }

      DispatchScopeGuard scope_guard(this);
      BusResult<void> handler_result{};
      try {
        handler_result = (*item.handler)(item.envelope.get());
      } catch (const std::exception& ex) {
        handler_result = ws::unexpected_error(BusErrorCode::HandlerThrew, ex.what(), name);
      } catch (...) {
        handler_result = ws::unexpected_error(BusErrorCode::HandlerThrew,
                                              "unknown exception thrown by handler", name);
      }

      dispatched_count.fetch_add(1, std::memory_order_relaxed);
      if (!handler_result.has_value()) {
        handler_error_count.fetch_add(1, std::memory_order_relaxed);
        if (const auto state = owner_state.lock()) {
          state->notify_fatal(handler_result.error());
        }
        return ws::unexpected_error(std::move(handler_result.error()));
      }

      return true;
    }
  }

  [[nodiscard]] BusResult<std::size_t> drain(std::size_t max_messages) {
    if (g_active_dispatch_endpoint == this) {
      return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                  "re-entrant drain on the same endpoint is not allowed", name);
    }

    std::size_t drained = 0;
    std::optional<BusError> first_error;

    while (max_messages == 0 || drained < max_messages) {
      auto step = poll_one();
      if (!step.has_value()) {
        if (!first_error.has_value()) {
          first_error = std::move(step.error());
        }
        ++drained;
        continue;
      }
      if (!*step) {
        break;
      }
      ++drained;
    }

    if (first_error.has_value()) {
      return ws::unexpected_error(std::move(*first_error));
    }
    return drained;
  }

  void worker_loop() {
    for (;;) {
      {
        std::unique_lock lock(queue_mutex);
        queue_cv.wait(lock, [this] { return !queue.empty() || stop_requested; });
        if (queue.empty() && stop_requested) {
          break;
        }
      }

      auto step = poll_one();
      if (!step.has_value() || *step) {
        worker_dispatched_count.fetch_add(1, std::memory_order_relaxed);
      }
    }
  }

  [[nodiscard]] BusResult<void> start_worker() {
    std::scoped_lock lifecycle_lock(lifecycle_mutex);
    if (worker.joinable()) {
      return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                  "endpoint worker thread is already running", name);
    }
    {
      std::scoped_lock queue_lock(queue_mutex);
      if (stop_requested) {
        return ws::unexpected_error(BusErrorCode::BusStopped,
                                    "cannot start worker on a stopped endpoint", name);
      }
    }
    worker_running_flag.store(true, std::memory_order_release);
    worker = std::thread([this] { worker_loop(); });
    return {};
  }

  BusResult<std::size_t> stop_and_drain_internal() {
    std::scoped_lock lifecycle_lock(lifecycle_mutex);
    if (worker.joinable() && worker.get_id() == std::this_thread::get_id()) {
      return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                  "cannot call stop_and_drain from endpoint worker thread", name);
    }

    const std::size_t before = worker_dispatched_count.load(std::memory_order_acquire);
    {
      std::scoped_lock queue_lock(queue_mutex);
      stop_requested = true;
    }
    queue_cv.notify_all();

    if (worker.joinable()) {
      worker.join();
      worker_running_flag.store(false, std::memory_order_release);
      const std::size_t worker_drained =
          worker_dispatched_count.load(std::memory_order_acquire) - before;
      auto remaining = drain(0);
      if (!remaining.has_value()) {
        return remaining;
      }
      return worker_drained + *remaining;
    }

    return drain(0);
  }

  void shutdown_noexcept() noexcept {
    if (const auto res = stop_and_drain_internal(); !res.has_value()) {
      // Handler errors during destructor drain were already forwarded to FatalHandler.
      handler_error_count.load(std::memory_order_relaxed);
    }
  }

  [[nodiscard]] BusResult<std::size_t> stop_and_drain() { return stop_and_drain_internal(); }
};

SubscriptionHandle::SubscriptionHandle(std::weak_ptr<detail::BusState> state,
                                       std::uint64_t registration_id) noexcept
    : state_(std::move(state)), registration_id_(registration_id) {}

SubscriptionHandle::SubscriptionHandle(SubscriptionHandle&& other) noexcept
    : state_(std::move(other.state_)), registration_id_(other.registration_id_) {
  other.registration_id_ = 0;
}

SubscriptionHandle& SubscriptionHandle::operator=(SubscriptionHandle&& other) noexcept {
  if (this != &other) {
    unsubscribe();
    state_ = std::move(other.state_);
    registration_id_ = other.registration_id_;
    other.registration_id_ = 0;
  }
  return *this;
}

SubscriptionHandle::~SubscriptionHandle() { unsubscribe(); }

void SubscriptionHandle::unsubscribe() noexcept {
  if (registration_id_ == 0) {
    return;
  }
  if (const auto locked = state_.lock()) {
    locked->unsubscribe(registration_id_);
  }
  registration_id_ = 0;
  state_.reset();
}

void SubscriptionHandle::release() noexcept {
  registration_id_ = 0;
  state_.reset();
}

bool SubscriptionHandle::active() const noexcept {
  if (registration_id_ == 0) {
    return false;
  }
  const auto locked = state_.lock();
  if (!locked) {
    return false;
  }
  return locked->is_registration_active(registration_id_);
}

Endpoint::Endpoint(std::unique_ptr<Impl> impl) : impl_(std::move(impl)) {}

Endpoint::~Endpoint() = default;

std::string_view Endpoint::name() const noexcept { return impl_->name; }

std::size_t Endpoint::capacity() const noexcept {
  std::scoped_lock lock(impl_->queue_mutex);
  return impl_->queue.capacity();
}

OverflowPolicy Endpoint::overflow_policy() const noexcept {
  std::scoped_lock lock(impl_->queue_mutex);
  return impl_->queue.overflow_policy();
}

std::size_t Endpoint::pending_count() const noexcept {
  std::scoped_lock lock(impl_->queue_mutex);
  return impl_->queue.size();
}

EndpointStats Endpoint::stats() const noexcept {
  EndpointStats snapshot{};
  {
    std::scoped_lock lock(impl_->queue_mutex);
    snapshot.queue = impl_->queue.stats();
  }
  snapshot.dispatched_count = impl_->dispatched_count.load(std::memory_order_acquire);
  snapshot.skipped_inactive_count = impl_->skipped_inactive_count.load(std::memory_order_acquire);
  snapshot.handler_error_count = impl_->handler_error_count.load(std::memory_order_acquire);
  return snapshot;
}

bool Endpoint::worker_running() const noexcept {
  return impl_->worker_running_flag.load(std::memory_order_acquire);
}

bool Endpoint::stopped() const noexcept {
  std::scoped_lock lock(impl_->queue_mutex);
  return impl_->stop_requested;
}

BusResult<bool> Endpoint::poll_one() { return impl_->poll_one(); }

BusResult<std::size_t> Endpoint::drain(std::size_t max_messages) {
  return impl_->drain(max_messages);
}

BusResult<void> Endpoint::start_worker() { return impl_->start_worker(); }

BusResult<std::size_t> Endpoint::stop_and_drain() { return impl_->stop_and_drain(); }

Bus::Bus() : state_(std::make_shared<detail::BusState>()) {}

Bus::~Bus() {
  std::vector<std::shared_ptr<Endpoint>> endpoints_to_drop;
  std::unordered_map<std::type_index, std::vector<SubscriberEntry>> subs_to_drop;
  std::unordered_map<CommandKey, SubscriberEntry, CommandKeyHash, CommandKeyEqual> cmds_to_drop;
  std::unordered_map<std::uint64_t, RegistrationRecord> regs_to_drop;
  FatalHandler fatal_to_drop;
  {
    std::scoped_lock lock(state_->registry_mutex);
    state_->stopped.store(true, std::memory_order_release);
    endpoints_to_drop = state_->endpoints;
  }
  for (const auto& endpoint : endpoints_to_drop) {
    endpoint->impl_->shutdown_noexcept();
  }
  {
    std::scoped_lock lock(state_->registry_mutex);
    subs_to_drop.swap(state_->event_subscribers);
    cmds_to_drop.swap(state_->command_handlers);
    regs_to_drop.swap(state_->registrations);
    state_->endpoints.clear();
  }
  {
    std::scoped_lock lock(state_->fatal_handler_mutex);
    fatal_to_drop = std::move(state_->fatal_handler);
  }
}

BusResult<std::shared_ptr<Endpoint>> Bus::create_endpoint(EndpointConfig config) {
  if (config.name.empty()) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument, "endpoint name must not be empty");
  }
  if (config.queue_capacity == 0) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                "endpoint queue_capacity must be greater than zero", config.name);
  }

  std::scoped_lock lock(state_->registry_mutex);
  if (state_->stopped.load(std::memory_order_acquire)) {
    return ws::unexpected_error(BusErrorCode::BusStopped, "bus is stopped", config.name);
  }

  auto impl = std::make_unique<Endpoint::Impl>(std::move(config), state_);
  auto endpoint = std::make_shared<Endpoint>(std::move(impl));
  state_->endpoints.push_back(endpoint);
  return endpoint;
}

void Bus::set_fatal_handler(FatalHandler handler) {
  {
    std::scoped_lock lock(state_->fatal_handler_mutex);
    std::swap(state_->fatal_handler, handler);
  }
  // Previous handler destroyed outside fatal_handler_mutex.
}

bool Bus::is_stopped() const noexcept { return state_->stopped.load(std::memory_order_acquire); }

std::size_t Bus::fatal_handler_exception_count() const noexcept {
  return state_->fatal_handler_exception_count.load(std::memory_order_acquire);
}

std::uint64_t Bus::allocate_sequence() noexcept {
  return state_->next_sequence.fetch_add(1, std::memory_order_relaxed);
}

BusResult<SubscriptionHandle> Bus::subscribe_erased(
    const std::shared_ptr<Endpoint>& endpoint, std::type_index event_type,
    std::shared_ptr<detail::ErasedHandler> handler) {
  if (!endpoint || !endpoint->impl_->belongs_to(state_)) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                "endpoint is null or does not belong to this bus");
  }
  if (!handler) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument, "event handler must not be null",
                                endpoint->impl_->name);
  }

  std::scoped_lock lock(state_->registry_mutex);
  if (state_->stopped.load(std::memory_order_acquire)) {
    return ws::unexpected_error(BusErrorCode::BusStopped, "bus is stopped", endpoint->impl_->name);
  }

  const std::uint64_t registration_id = state_->next_registration_id++;
  auto active_flag = std::make_shared<std::atomic<bool>>(true);

  state_->event_subscribers[event_type].push_back(SubscriberEntry{
      .registration_id = registration_id,
      .endpoint = endpoint,
      .handler = std::move(handler),
      .active = active_flag,
  });
  state_->registrations.emplace(registration_id, RegistrationRecord{
                                                     .kind = RegistrationKind::Event,
                                                     .type = event_type,
                                                     .target = {},
                                                     .active = std::move(active_flag),
                                                 });

  return SubscriptionHandle(state_, registration_id);
}

BusResult<void> Bus::publish_erased(std::type_index event_type,
                                    const std::shared_ptr<const void>& envelope) {
  std::vector<SubscriberEntry> snapshot;
  {
    std::scoped_lock lock(state_->registry_mutex);
    if (state_->stopped.load(std::memory_order_acquire)) {
      return ws::unexpected_error(BusErrorCode::BusStopped, "bus is stopped");
    }
    const auto it = state_->event_subscribers.find(event_type);
    if (it == state_->event_subscribers.end()) {
      return {};
    }
    snapshot = it->second;
  }

  std::optional<BusError> first_error;
  for (const auto& entry : snapshot) {
    if (!entry.active || !entry.active->load(std::memory_order_acquire)) {
      continue;
    }
    const auto endpoint = entry.endpoint.lock();
    if (!endpoint) {
      continue;
    }
    auto enqueue_result = endpoint->impl_->enqueue(DeliveryItem{
        .envelope = envelope,
        .handler = entry.handler,
        .active = entry.active,
    });
    if (!enqueue_result.has_value() && !first_error.has_value()) {
      first_error = std::move(enqueue_result.error());
    }
  }

  if (first_error.has_value()) {
    return ws::unexpected_error(std::move(*first_error));
  }
  return {};
}

BusResult<RegistrationHandle> Bus::register_command_erased(
    const std::shared_ptr<Endpoint>& endpoint, std::type_index command_type, std::string target,
    std::shared_ptr<detail::ErasedHandler> handler) {
  if (!endpoint || !endpoint->impl_->belongs_to(state_)) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                "endpoint is null or does not belong to this bus");
  }
  if (!handler) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument, "command handler must not be null",
                                endpoint->impl_->name);
  }

  std::scoped_lock lock(state_->registry_mutex);
  if (state_->stopped.load(std::memory_order_acquire)) {
    return ws::unexpected_error(BusErrorCode::BusStopped, "bus is stopped", endpoint->impl_->name);
  }

  const CommandKeyRef lookup_key{.type = command_type, .target = target};
  if (state_->command_handlers.contains(lookup_key)) {
    std::string message = "duplicate command handler for target '";
    message.append(target);
    message.push_back('\'');
    return ws::unexpected_error(BusErrorCode::DuplicateCommandHandler, std::move(message),
                                endpoint->impl_->name);
  }

  const std::uint64_t registration_id = state_->next_registration_id++;
  auto active_flag = std::make_shared<std::atomic<bool>>(true);

  CommandKey key{.type = command_type, .target = target};
  state_->command_handlers.emplace(std::move(key), SubscriberEntry{
                                                       .registration_id = registration_id,
                                                       .endpoint = endpoint,
                                                       .handler = std::move(handler),
                                                       .active = active_flag,
                                                   });
  state_->registrations.emplace(registration_id, RegistrationRecord{
                                                     .kind = RegistrationKind::Command,
                                                     .type = command_type,
                                                     .target = std::move(target),
                                                     .active = std::move(active_flag),
                                                 });

  return RegistrationHandle(state_, registration_id);
}

BusResult<CorrelationId> Bus::send_command_erased(std::type_index command_type,
                                                  std::string_view target,
                                                  CorrelationId correlation_id,
                                                  std::shared_ptr<const void> envelope) {
  SubscriberEntry target_entry;
  {
    std::scoped_lock lock(state_->registry_mutex);
    if (state_->stopped.load(std::memory_order_acquire)) {
      return ws::unexpected_error(BusErrorCode::BusStopped, "bus is stopped");
    }
    const auto it =
        state_->command_handlers.find(CommandKeyRef{.type = command_type, .target = target});
    if (it == state_->command_handlers.end()) {
      std::string message = "no command handler registered for target '";
      message.append(target);
      message.push_back('\'');
      return ws::unexpected_error(BusErrorCode::NoCommandHandler, std::move(message));
    }
    target_entry = it->second;
  }

  if (!target_entry.active || !target_entry.active->load(std::memory_order_acquire)) {
    return ws::unexpected_error(BusErrorCode::NoCommandHandler, "command handler is inactive");
  }
  const auto endpoint = target_entry.endpoint.lock();
  if (!endpoint) {
    return ws::unexpected_error(BusErrorCode::NoCommandHandler,
                                "command endpoint no longer exists");
  }

  auto enqueue_result = endpoint->impl_->enqueue(DeliveryItem{
      .envelope = std::move(envelope),
      .handler = std::move(target_entry.handler),
      .active = std::move(target_entry.active),
  });
  if (!enqueue_result.has_value()) {
    return ws::unexpected_error(std::move(enqueue_result.error()));
  }

  return correlation_id;
}

BusResult<std::size_t> Bus::drain_all(std::size_t max_rounds) {
  if (max_rounds == 0) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                "max_rounds must be greater than zero");
  }

  std::vector<std::shared_ptr<Endpoint>> snapshot;
  {
    std::scoped_lock lock(state_->registry_mutex);
    snapshot = state_->endpoints;
  }

  std::size_t total_drained = 0;
  std::optional<BusError> first_error;

  for (std::size_t round = 0; round < max_rounds; ++round) {
    std::size_t round_drained = 0;
    for (const auto& endpoint : snapshot) {
      if (endpoint->worker_running()) {
        continue;
      }
      auto res = endpoint->drain(0);
      if (!res.has_value()) {
        if (!first_error.has_value()) {
          first_error = std::move(res.error());
        }
        // Keep draining remaining endpoints.
        ++round_drained;
        continue;
      }
      round_drained += *res;
    }
    total_drained += round_drained;
    if (round_drained == 0) {
      break;
    }
  }

  if (first_error.has_value()) {
    return ws::unexpected_error(std::move(*first_error));
  }
  return total_drained;
}

BusResult<std::size_t> Bus::stop_and_drain() {
  std::vector<std::shared_ptr<Endpoint>> snapshot;
  {
    std::scoped_lock lock(state_->registry_mutex);
    state_->stopped.store(true, std::memory_order_release);
    snapshot = state_->endpoints;
  }

  std::size_t total_drained = 0;
  std::optional<BusError> first_error;

  for (const auto& endpoint : snapshot) {
    auto res = endpoint->stop_and_drain();
    if (!res.has_value()) {
      if (!first_error.has_value()) {
        first_error = std::move(res.error());
      }
      continue;
    }
    total_drained += *res;
  }

  if (first_error.has_value()) {
    return ws::unexpected_error(std::move(*first_error));
  }
  return total_drained;
}

}  // namespace ws::core::bus
