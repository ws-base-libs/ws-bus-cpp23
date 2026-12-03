#include <ws/bus/bus.h>

#include <algorithm>
#include <atomic>
#include <chrono>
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

namespace {

thread_local const Endpoint::Impl* g_active_dispatch_endpoint = nullptr;
thread_local std::optional<MessageContext> g_current_context;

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

class ContextScopeGuard {
 public:
  explicit ContextScopeGuard(MessageContext current) noexcept
      : previous_(std::move(g_current_context)) {
    g_current_context = std::move(current);
  }

  ~ContextScopeGuard() noexcept { g_current_context = std::move(previous_); }

  ContextScopeGuard(const ContextScopeGuard&) = delete;
  ContextScopeGuard& operator=(const ContextScopeGuard&) = delete;

 private:
  std::optional<MessageContext> previous_;
};

void enrich_handler_error(BusError& error, std::string_view default_source,
                          const MessageContext& context) {
  if (!error.source.has_value() || error.source->empty()) {
    error.source = std::string(default_source);
  }
  for (auto& entry : describe_context(context)) {
    if (std::ranges::find(error.context, entry) == error.context.end()) {
      ws::append_context(error, std::move(entry));
    }
  }
}

struct RequestSlot {
  std::mutex mutex;
  std::condition_variable cv;
  std::optional<BusResult<std::shared_ptr<void>>> result;
  bool cancelled = false;

  void complete(BusResult<std::shared_ptr<void>> value) noexcept {
    {
      std::scoped_lock lock(mutex);
      if (result.has_value() || cancelled) {
        return;
      }
      result = std::move(value);
    }
    cv.notify_one();
  }

  void cancel_if_pending(BusError error) noexcept {
    complete(ws::unexpected_error(std::move(error)));
  }

  [[nodiscard]] BusResult<std::shared_ptr<void>> wait(
      std::optional<std::chrono::milliseconds> timeout, const MessageContext& context) {
    std::unique_lock lock(mutex);
    if (timeout.has_value()) {
      const bool ready = cv.wait_for(lock, *timeout, [this] { return result.has_value(); });
      if (!ready) {
        cancelled = true;
        return ws::unexpected_error(BusErrorCode::Timeout, "request timed out waiting for reply",
                                    "ws::core::bus::Bus::send_request", describe_context(context));
      }
    } else {
      cv.wait(lock, [this] { return result.has_value(); });
    }
    if (!result.has_value()) {
      return ws::unexpected_error(BusErrorCode::BusStopped, "request completed without result",
                                  "ws::core::bus::Bus::send_request", describe_context(context));
    }
    return std::move(*result);
  }
};

struct RequestCompletionGuard {
  std::shared_ptr<RequestSlot> slot;
  std::string endpoint_name;
  MessageContext context{};
  BusErrorCode default_cancel_code = BusErrorCode::QueueFull;
  std::string default_cancel_message;

  RequestCompletionGuard() = default;

  RequestCompletionGuard(RequestCompletionGuard&& other) noexcept
      : slot(std::move(other.slot)),
        endpoint_name(std::move(other.endpoint_name)),
        context(std::move(other.context)),
        default_cancel_code(other.default_cancel_code),
        default_cancel_message(std::move(other.default_cancel_message)) {
    other.slot.reset();
  }

  RequestCompletionGuard& operator=(RequestCompletionGuard&& other) noexcept {
    if (this != &other) {
      fire_default_cancel();
      slot = std::move(other.slot);
      endpoint_name = std::move(other.endpoint_name);
      context = std::move(other.context);
      default_cancel_code = other.default_cancel_code;
      default_cancel_message = std::move(other.default_cancel_message);
      other.slot.reset();
    }
    return *this;
  }

  RequestCompletionGuard(const RequestCompletionGuard&) = delete;
  RequestCompletionGuard& operator=(const RequestCompletionGuard&) = delete;

  ~RequestCompletionGuard() { fire_default_cancel(); }

  void complete(BusResult<std::shared_ptr<void>> result) noexcept {
    if (slot) {
      slot->complete(std::move(result));
      slot.reset();
    }
  }

  void cancel(BusError error) noexcept {
    if (slot) {
      slot->cancel_if_pending(std::move(error));
      slot.reset();
    }
  }

  void disarm() noexcept { slot.reset(); }

 private:
  void fire_default_cancel() noexcept {
    if (slot) {
      try {
        slot->cancel_if_pending(ws::make_error(default_cancel_code,
                                               default_cancel_message.empty()
                                                   ? "request was dropped before dispatch"
                                                   : default_cancel_message,
                                               endpoint_name, describe_context(context)));
      } catch (...) {
        slot->cancel_if_pending(ws::make_error(default_cancel_code));
      }
      slot.reset();
    }
  }
};

struct DeliveryItem {
  std::shared_ptr<const void> envelope;
  std::shared_ptr<detail::ErasedHandler> handler;
  std::shared_ptr<detail::ErasedRequestHandler> request_handler;
  std::shared_ptr<std::atomic<bool>> active;
  MessageContext context{};
  RequestCompletionGuard request_guard;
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

struct RequestHandlerEntry {
  std::uint64_t registration_id = 0;
  std::weak_ptr<Endpoint> endpoint;
  std::type_index reply_type{typeid(void)};
  std::shared_ptr<detail::ErasedRequestHandler> handler;
  std::shared_ptr<std::atomic<bool>> active;
};

enum class RegistrationKind : std::uint8_t {
  Event,
  Command,
  Request,
};

struct RegistrationRecord {
  RegistrationKind kind = RegistrationKind::Event;
  std::type_index type{typeid(void)};
  std::string target;
  std::shared_ptr<std::atomic<bool>> active;
};

}  // namespace

CorrelationId next_correlation_id() noexcept {
  static std::atomic<std::uint64_t> counter{1};
  return counter.fetch_add(1, std::memory_order_relaxed);
}

const std::optional<MessageContext>& current_context() noexcept { return g_current_context; }

std::optional<CorrelationId> current_correlation_id() noexcept {
  if (g_current_context.has_value() && g_current_context->correlation_id != kNoCorrelationId) {
    return g_current_context->correlation_id;
  }
  return std::nullopt;
}

std::optional<std::string> current_source() {
  if (g_current_context.has_value() && !g_current_context->source.empty()) {
    return g_current_context->source;
  }
  return std::nullopt;
}

std::vector<std::string> describe_context(const MessageContext& context) {
  std::vector<std::string> out;
  if (context.correlation_id != kNoCorrelationId) {
    out.push_back("correlation_id=" + std::to_string(context.correlation_id));
  }
  if (!context.source.empty()) {
    out.push_back("source=" + context.source);
  }
  return out;
}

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
  std::unordered_map<CommandKey, RequestHandlerEntry, CommandKeyHash, CommandKeyEqual>
      request_handlers;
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
    std::vector<RequestHandlerEntry> removed_request_entries;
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
      } else if (record.kind == RegistrationKind::Command) {
        const auto cmd_it =
            command_handlers.find(CommandKeyRef{.type = record.type, .target = record.target});
        if (cmd_it != command_handlers.end() && cmd_it->second.registration_id == registration_id) {
          removed_entries.push_back(std::move(cmd_it->second));
          command_handlers.erase(cmd_it);
        }
      } else {
        const auto req_it =
            request_handlers.find(CommandKeyRef{.type = record.type, .target = record.target});
        if (req_it != request_handlers.end() && req_it->second.registration_id == registration_id) {
          removed_request_entries.push_back(std::move(req_it->second));
          request_handlers.erase(req_it);
        }
      }
    }
    // Destroy removed handler closures outside registry_mutex.
    removed_entries.clear();
    removed_request_entries.clear();
  }
};

}  // namespace detail

struct Endpoint::Impl {
  std::string name;
  std::weak_ptr<detail::BusState> owner_state;

  // Strict lock hierarchy: lifecycle_mutex -> dispatch_mutex -> queue_mutex -> RequestSlot::mutex.
  std::mutex lifecycle_mutex;
  std::mutex dispatch_mutex;
  mutable std::mutex queue_mutex;
  std::condition_variable queue_cv;
  std::condition_variable space_cv;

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
    const MessageContext item_context = item.context;
    BusResult<PushStatus> result = PushStatus::Enqueued;
    {
      std::unique_lock lock(queue_mutex);
      if (queue.overflow_policy() == OverflowPolicy::Block) {
        if (g_active_dispatch_endpoint == this && queue.full() && !stop_requested) {
          item.request_guard.disarm();
          return ws::unexpected_error(
              BusErrorCode::QueueFull,
              "cannot block enqueue on the current endpoint dispatch thread while queue is full",
              name, describe_context(item_context));
        }
        space_cv.wait(lock, [this] { return stop_requested || !queue.full(); });
      }
      if (stop_requested) {
        item.request_guard.disarm();
        return ws::unexpected_error(BusErrorCode::BusStopped, "endpoint is stopped", name,
                                    describe_context(item_context));
      }
      result = queue.push(std::move(item));
      if (!result.has_value()) {
        return ws::unexpected_error(result.error().code, result.error().message, name,
                                    describe_context(item_context));
      }
    }
    queue_cv.notify_one();
    return result;
  }

  [[nodiscard]] BusResult<bool> poll_one() {
    if (g_active_dispatch_endpoint == this) {
      std::vector<std::string> ctx_entries;
      if (const auto& ambient = current_context(); ambient.has_value()) {
        ctx_entries = describe_context(*ambient);
      }
      return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                  "re-entrant dispatch on the same endpoint is not allowed", name,
                                  std::move(ctx_entries));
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
      space_cv.notify_one();

      DeliveryItem item = std::move(*maybe_item);
      if (!item.active || !item.active->load(std::memory_order_acquire)) {
        skipped_inactive_count.fetch_add(1, std::memory_order_relaxed);
        item.request_guard.cancel(ws::make_error(BusErrorCode::NoCommandHandler,
                                                 "request handler was unregistered before dispatch",
                                                 name, describe_context(item.context)));
        continue;
      }

      DispatchScopeGuard scope_guard(this);
      ContextScopeGuard context_guard(item.context);
      BusResult<void> handler_result{};
      try {
        if (item.request_handler) {
          auto req_result = (*item.request_handler)(item.envelope.get());
          if (req_result.has_value()) {
            item.request_guard.complete(std::move(req_result));
          } else {
            handler_result = ws::unexpected_error(std::move(req_result.error()));
          }
        } else {
          handler_result = (*item.handler)(item.envelope.get());
        }
      } catch (const std::exception& ex) {
        handler_result = ws::unexpected_error(BusErrorCode::HandlerThrew, ex.what(), name,
                                              describe_context(item.context));
      } catch (...) {
        handler_result =
            ws::unexpected_error(BusErrorCode::HandlerThrew, "unknown exception thrown by handler",
                                 name, describe_context(item.context));
      }

      dispatched_count.fetch_add(1, std::memory_order_relaxed);
      if (!handler_result.has_value()) {
        enrich_handler_error(handler_result.error(), name, item.context);
        item.request_guard.cancel(handler_result.error());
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
      std::vector<std::string> ctx_entries;
      if (const auto& ambient = current_context(); ambient.has_value()) {
        ctx_entries = describe_context(*ambient);
      }
      return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                  "re-entrant drain on the same endpoint is not allowed", name,
                                  std::move(ctx_entries));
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
    space_cv.notify_all();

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
  std::unordered_map<CommandKey, RequestHandlerEntry, CommandKeyHash, CommandKeyEqual> reqs_to_drop;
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
    reqs_to_drop.swap(state_->request_handlers);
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
    return ws::unexpected_error(BusErrorCode::InvalidArgument, "endpoint name must not be empty",
                                "ws::core::bus::Bus::create_endpoint");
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
                                "endpoint is null or does not belong to this bus",
                                "ws::core::bus::Bus::subscribe");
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
                                    const std::shared_ptr<const void>& envelope,
                                    const MessageContext& context) {
  std::vector<SubscriberEntry> snapshot;
  {
    std::scoped_lock lock(state_->registry_mutex);
    if (state_->stopped.load(std::memory_order_acquire)) {
      return ws::unexpected_error(BusErrorCode::BusStopped, "bus is stopped",
                                  "ws::core::bus::Bus::publish", describe_context(context));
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
        .request_handler = {},
        .active = entry.active,
        .context = context,
        .request_guard = {},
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
                                "endpoint is null or does not belong to this bus",
                                "ws::core::bus::Bus::register_command_handler");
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
  if (state_->command_handlers.contains(lookup_key) ||
      state_->request_handlers.contains(lookup_key)) {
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
                                                  const MessageContext& context,
                                                  std::shared_ptr<const void> envelope) {
  SubscriberEntry target_entry;
  {
    std::scoped_lock lock(state_->registry_mutex);
    if (state_->stopped.load(std::memory_order_acquire)) {
      return ws::unexpected_error(BusErrorCode::BusStopped, "bus is stopped",
                                  "ws::core::bus::Bus::send_command", describe_context(context));
    }
    const auto it =
        state_->command_handlers.find(CommandKeyRef{.type = command_type, .target = target});
    if (it == state_->command_handlers.end()) {
      std::string message = "no command handler registered for target '";
      message.append(target);
      message.push_back('\'');
      return ws::unexpected_error(BusErrorCode::NoCommandHandler, std::move(message),
                                  "ws::core::bus::Bus::send_command", describe_context(context));
    }
    target_entry = it->second;
  }

  if (!target_entry.active || !target_entry.active->load(std::memory_order_acquire)) {
    return ws::unexpected_error(BusErrorCode::NoCommandHandler, "command handler is inactive",
                                "ws::core::bus::Bus::send_command", describe_context(context));
  }
  const auto endpoint = target_entry.endpoint.lock();
  if (!endpoint) {
    return ws::unexpected_error(BusErrorCode::NoCommandHandler, "command endpoint no longer exists",
                                "ws::core::bus::Bus::send_command", describe_context(context));
  }

  auto enqueue_result = endpoint->impl_->enqueue(DeliveryItem{
      .envelope = std::move(envelope),
      .handler = std::move(target_entry.handler),
      .request_handler = {},
      .active = std::move(target_entry.active),
      .context = context,
      .request_guard = {},
  });
  if (!enqueue_result.has_value()) {
    return ws::unexpected_error(std::move(enqueue_result.error()));
  }

  return context.correlation_id;
}

BusResult<RegistrationHandle> Bus::register_request_erased(
    const std::shared_ptr<Endpoint>& endpoint, std::type_index request_type,
    std::type_index reply_type, std::string target,
    std::shared_ptr<detail::ErasedRequestHandler> handler) {
  if (!endpoint || !endpoint->impl_->belongs_to(state_)) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                "endpoint is null or does not belong to this bus",
                                "ws::core::bus::Bus::register_request_handler");
  }
  if (!handler) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument, "request handler must not be null",
                                endpoint->impl_->name);
  }

  std::scoped_lock lock(state_->registry_mutex);
  if (state_->stopped.load(std::memory_order_acquire)) {
    return ws::unexpected_error(BusErrorCode::BusStopped, "bus is stopped", endpoint->impl_->name);
  }

  const CommandKeyRef lookup_key{.type = request_type, .target = target};
  if (state_->request_handlers.contains(lookup_key) ||
      state_->command_handlers.contains(lookup_key)) {
    std::string message = "duplicate request handler for target '";
    message.append(target);
    message.push_back('\'');
    return ws::unexpected_error(BusErrorCode::DuplicateCommandHandler, std::move(message),
                                endpoint->impl_->name);
  }

  const std::uint64_t registration_id = state_->next_registration_id++;
  auto active_flag = std::make_shared<std::atomic<bool>>(true);

  CommandKey key{.type = request_type, .target = target};
  state_->request_handlers.emplace(std::move(key), RequestHandlerEntry{
                                                       .registration_id = registration_id,
                                                       .endpoint = endpoint,
                                                       .reply_type = reply_type,
                                                       .handler = std::move(handler),
                                                       .active = active_flag,
                                                   });
  state_->registrations.emplace(registration_id, RegistrationRecord{
                                                     .kind = RegistrationKind::Request,
                                                     .type = request_type,
                                                     .target = std::move(target),
                                                     .active = std::move(active_flag),
                                                 });

  return RegistrationHandle(state_, registration_id);
}

BusResult<std::shared_ptr<void>> Bus::send_request_erased(
    std::type_index request_type, std::type_index reply_type, std::string_view target,
    const MessageContext& context, std::shared_ptr<const void> envelope,
    std::optional<std::chrono::milliseconds> timeout) {
  if (timeout.has_value() && timeout->count() < 0) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                "request timeout must be non-negative",
                                "ws::core::bus::Bus::send_request", describe_context(context));
  }

  RequestHandlerEntry target_entry;
  {
    std::scoped_lock lock(state_->registry_mutex);
    if (state_->stopped.load(std::memory_order_acquire)) {
      return ws::unexpected_error(BusErrorCode::BusStopped, "bus is stopped",
                                  "ws::core::bus::Bus::send_request", describe_context(context));
    }
    const auto it =
        state_->request_handlers.find(CommandKeyRef{.type = request_type, .target = target});
    if (it == state_->request_handlers.end()) {
      std::string message = "no request handler registered for target '";
      message.append(target);
      message.push_back('\'');
      return ws::unexpected_error(BusErrorCode::NoCommandHandler, std::move(message),
                                  "ws::core::bus::Bus::send_request", describe_context(context));
    }
    target_entry = it->second;
  }

  if (!target_entry.active || !target_entry.active->load(std::memory_order_acquire)) {
    return ws::unexpected_error(BusErrorCode::NoCommandHandler, "request handler is inactive",
                                "ws::core::bus::Bus::send_request", describe_context(context));
  }
  if (target_entry.reply_type != reply_type) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                "reply type mismatch for registered request handler",
                                "ws::core::bus::Bus::send_request", describe_context(context));
  }
  const auto endpoint = target_entry.endpoint.lock();
  if (!endpoint) {
    return ws::unexpected_error(BusErrorCode::NoCommandHandler, "request endpoint no longer exists",
                                "ws::core::bus::Bus::send_request", describe_context(context));
  }
  if (g_active_dispatch_endpoint == endpoint->impl_.get()) {
    return ws::unexpected_error(
        BusErrorCode::InvalidArgument,
        "cannot block on send_request targeting the current endpoint thread",
        "ws::core::bus::Bus::send_request", describe_context(context));
  }

  auto slot = std::make_shared<RequestSlot>();
  RequestCompletionGuard guard;
  guard.slot = slot;
  guard.endpoint_name = endpoint->impl_->name;
  guard.context = context;
  guard.default_cancel_code = BusErrorCode::QueueFull;
  guard.default_cancel_message = "request was evicted from endpoint queue before dispatch";

  auto enqueue_result = endpoint->impl_->enqueue(DeliveryItem{
      .envelope = std::move(envelope),
      .handler = {},
      .request_handler = std::move(target_entry.handler),
      .active = std::move(target_entry.active),
      .context = context,
      .request_guard = std::move(guard),
  });
  if (!enqueue_result.has_value()) {
    return ws::unexpected_error(std::move(enqueue_result.error()));
  }
  if (*enqueue_result == PushStatus::DroppedNewest) {
    return ws::unexpected_error(BusErrorCode::QueueFull,
                                "request was dropped because endpoint queue is full",
                                endpoint->impl_->name, describe_context(context));
  }

  return slot->wait(timeout, context);
}

BusResult<std::size_t> Bus::drain_all(std::size_t max_rounds) {
  if (max_rounds == 0) {
    return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                "max_rounds must be greater than zero",
                                "ws::core::bus::Bus::drain_all");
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
