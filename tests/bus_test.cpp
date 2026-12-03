#include <ws/bus/bus.h>
#include <ws/bus/bus_error.h>
#include <ws/bus/ring_buffer.h>

#include <algorithm>
#include <atomic>
#include <catch2/catch_test_macros.hpp>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <latch>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

namespace {

struct TelemetryEvent {
  int producer_id = 0;
  int seq = 0;
};

struct ChainEventA {
  int value = 0;
};

struct ChainEventB {
  int value = 0;
};

struct ComputeCommand {
  int operand = 0;
};

struct ComputeReplyEvent {
  int result = 0;
};

struct LookupRequest {
  int key = 0;
};

struct LookupReply {
  std::string label;
  ws::CorrelationId correlation_id = ws::kNoCorrelationId;
  std::string source;
};

struct MoveOnlyReply {
  std::unique_ptr<int> value;
};

class OrderedTrace {
 public:
  void record(std::string entry) {
    std::scoped_lock lock(mutex_);
    entries_.push_back(std::move(entry));
  }

  [[nodiscard]] int index_of(const std::string& entry) const {
    std::scoped_lock lock(mutex_);
    for (std::size_t i = 0; i < entries_.size(); ++i) {
      if (entries_[i] == entry) {
        return static_cast<int>(i);
      }
    }
    return -1;
  }

 private:
  mutable std::mutex mutex_;
  std::vector<std::string> entries_;
};

void check_true(bool condition) { CHECK(condition); }

void require_true(bool condition) { REQUIRE(condition); }

template <typename T, typename U>
void check_eq(const T& lhs, const U& rhs) {
  CHECK(lhs == rhs);
}

template <typename T>
void check_error_code(const ws::BusResult<T>& result, ws::BusErrorCode expected) {
  REQUIRE(!result.has_value());
  CHECK(result.error().code == expected);
}

void verify_ring_buffer_cycle(ws::RingBuffer<std::unique_ptr<int>>& buf, int cycle) {
  const int base = cycle * 10;
  require_true(buf.push(std::make_unique<int>(base + 1)).has_value());
  require_true(buf.push(std::make_unique<int>(base + 2)).has_value());
  require_true(buf.push(std::make_unique<int>(base + 3)).has_value());
  check_true(buf.full());
  require_true(buf.front() != nullptr);
  check_eq(**buf.front(), base + 1);

  auto first = buf.pop();
  require_true(first.has_value());
  if (first.has_value()) {
    check_eq(**first, base + 1);
  }

  auto second = buf.pop();
  require_true(second.has_value());
  if (second.has_value()) {
    check_eq(**second, base + 2);
  }

  auto third = buf.pop();
  require_true(third.has_value());
  if (third.has_value()) {
    check_eq(**third, base + 3);
  }
  check_true(buf.empty());
}

struct SerialTelemetryTracker {
  std::atomic<int> in_handler{0};
  std::atomic<int> violations{0};
  std::vector<int> last_seq;
  std::size_t total = 0;

  explicit SerialTelemetryTracker(int num_producers) : last_seq(num_producers, -1) {}

  void on_event(const TelemetryEvent& ev) {
    if (in_handler.fetch_add(1, std::memory_order_acq_rel) != 0) {
      violations.fetch_add(1, std::memory_order_relaxed);
    }
    const auto idx = static_cast<std::size_t>(ev.producer_id);
    if (ev.seq != last_seq[idx] + 1) {
      violations.fetch_add(1, std::memory_order_relaxed);
    }
    last_seq[idx] = ev.seq;
    ++total;
    in_handler.fetch_sub(1, std::memory_order_acq_rel);
  }
};

void run_polled_drainer(const std::shared_ptr<ws::Endpoint>& endpoint,
                        const std::atomic<bool>& producers_done, std::atomic<int>& drain_errors) {
  while (!producers_done.load(std::memory_order_acquire) || endpoint->pending_count() > 0) {
    auto step = endpoint->drain(16);
    if (!step.has_value()) {
      drain_errors.fetch_add(1, std::memory_order_relaxed);
      break;
    }
    if (*step == 0) {
      std::this_thread::yield();
    }
  }
}

void run_telemetry_producer(ws::Bus& bus, int producer_id, int count,
                            std::atomic<int>& producer_errors) {
  for (int seq = 0; seq < count; ++seq) {
    if (!bus.publish(TelemetryEvent{.producer_id = producer_id, .seq = seq}).has_value()) {
      producer_errors.fetch_add(1, std::memory_order_relaxed);
    }
    if (!bus.send_command(ComputeCommand{.operand = seq}).has_value()) {
      producer_errors.fetch_add(1, std::memory_order_relaxed);
    }
  }
}

}  // namespace

TEST_CASE("BusErrorCode formatting and ws-error interop", "[bus][error]") {
  check_eq(ws::to_string(ws::BusErrorCode::QueueFull), "QueueFull");
  check_eq(ws::to_string(ws::BusErrorCode::NoCommandHandler), "NoCommandHandler");
  check_eq(ws::to_string(ws::BusErrorCode::DuplicateCommandHandler), "DuplicateCommandHandler");
  check_eq(ws::to_string(ws::BusErrorCode::BusStopped), "BusStopped");
  check_eq(ws::to_string(ws::BusErrorCode::InvalidArgument), "InvalidArgument");
  check_eq(ws::to_string(ws::BusErrorCode::HandlerThrew), "HandlerThrew");

  const ws::BusError err =
      ws::make_error(ws::BusErrorCode::QueueFull, "inbox capacity reached", "telemetry-ep");
  check_eq(ws::format_bus_error(err), "QueueFull: inbox capacity reached [telemetry-ep]");
}

TEST_CASE("RingBuffer enforces FIFO order, wrap-around, and move-only types",
          "[bus][ring_buffer]") {
  auto created = ws::RingBuffer<std::unique_ptr<int>>::create(3, ws::OverflowPolicy::Reject);
  require_true(created.has_value());
  auto& buf = *created;

  check_eq(buf.capacity(), std::size_t{3});
  check_true(buf.empty());
  check_true(!buf.full());
  check_true(buf.front() == nullptr);
  check_true(!buf.pop().has_value());

  for (int cycle = 0; cycle < 4; ++cycle) {
    verify_ring_buffer_cycle(buf, cycle);
  }

  check_eq(buf.stats().pushed_count, std::size_t{12});
  check_eq(buf.stats().popped_count, std::size_t{12});
  check_eq(buf.overflow_count(), std::size_t{0});

  auto invalid = ws::RingBuffer<int>::create(0);
  check_error_code(invalid, ws::BusErrorCode::InvalidArgument);
}

TEST_CASE("RingBuffer Reject overflow policy returns QueueFull", "[bus][ring_buffer]") {
  ws::RingBuffer<int> buf(3, ws::OverflowPolicy::Reject);
  check_eq(buf.push(1).value(), ws::PushStatus::Enqueued);
  check_eq(buf.push(2).value(), ws::PushStatus::Enqueued);
  check_eq(buf.push(3).value(), ws::PushStatus::Enqueued);

  auto rejected = buf.push(4);
  check_error_code(rejected, ws::BusErrorCode::QueueFull);
  check_eq(buf.stats().rejected_count, std::size_t{1});
  check_eq(buf.overflow_count(), std::size_t{1});

  check_eq(buf.pop(), std::optional<int>{1});
  check_eq(buf.pop(), std::optional<int>{2});
  check_eq(buf.pop(), std::optional<int>{3});
  check_true(!buf.pop().has_value());
}

TEST_CASE("RingBuffer DropOldest overflow policy evicts oldest entries", "[bus][ring_buffer]") {
  ws::RingBuffer<int> buf(3, ws::OverflowPolicy::DropOldest);
  check_eq(buf.push(10).value(), ws::PushStatus::Enqueued);
  check_eq(buf.push(20).value(), ws::PushStatus::Enqueued);
  check_eq(buf.push(30).value(), ws::PushStatus::Enqueued);
  check_eq(buf.push(40).value(), ws::PushStatus::DroppedOldest);
  check_eq(buf.push(50).value(), ws::PushStatus::DroppedOldest);

  check_eq(buf.size(), std::size_t{3});
  check_eq(buf.stats().dropped_oldest_count, std::size_t{2});
  check_eq(buf.overflow_count(), std::size_t{2});

  check_eq(buf.pop(), std::optional<int>{30});
  check_eq(buf.pop(), std::optional<int>{40});
  check_eq(buf.pop(), std::optional<int>{50});
  check_true(!buf.pop().has_value());
}

TEST_CASE("RingBuffer DropNewest overflow policy discards incoming entries", "[bus][ring_buffer]") {
  ws::RingBuffer<int> buf(2, ws::OverflowPolicy::DropNewest);
  check_eq(buf.push(100).value(), ws::PushStatus::Enqueued);
  check_eq(buf.push(200).value(), ws::PushStatus::Enqueued);
  check_eq(buf.push(300).value(), ws::PushStatus::DroppedNewest);
  check_eq(buf.push(400).value(), ws::PushStatus::DroppedNewest);

  check_eq(buf.size(), std::size_t{2});
  check_eq(buf.stats().dropped_newest_count, std::size_t{2});
  check_eq(buf.overflow_count(), std::size_t{2});

  check_eq(buf.pop(), std::optional<int>{100});
  check_eq(buf.pop(), std::optional<int>{200});
  check_true(!buf.pop().has_value());

  buf.reset_stats();
  check_eq(buf.overflow_count(), std::size_t{0});
  check_eq(buf.stats().pushed_count, std::size_t{0});
}

TEST_CASE("Bus broadcasts typed events to multiple subscribers and honors unsubscription",
          "[bus]") {
  ws::Bus bus;
  auto ep_a = bus.create_endpoint({.name = "sub-a", .queue_capacity = 16});
  auto ep_b = bus.create_endpoint({.name = "sub-b", .queue_capacity = 16});
  require_true(ep_a.has_value());
  require_true(ep_b.has_value());

  std::vector<int> received_a1;
  std::vector<int> received_a2;
  std::vector<int> received_b;
  std::vector<ws::CorrelationId> corr_b;

  auto sub_a1 = bus.subscribe<TelemetryEvent>(
      *ep_a, [&](const TelemetryEvent& ev) { received_a1.push_back(ev.seq); });
  auto sub_a2 = bus.subscribe<TelemetryEvent>(
      *ep_a, [&](const TelemetryEvent& ev) { received_a2.push_back(ev.seq * 10); });
  auto sub_b =
      bus.subscribe<TelemetryEvent>(*ep_b, [&](const ws::EventEnvelope<TelemetryEvent>& env) {
        received_b.push_back(env.payload.seq);
        corr_b.push_back(env.meta.correlation_id);
      });
  require_true(sub_a1.has_value());
  require_true(sub_a2.has_value());
  require_true(sub_b.has_value());
  check_true(sub_a1->active());

  const ws::CorrelationId cid = ws::next_correlation_id();
  require_true(bus.publish(TelemetryEvent{.producer_id = 1, .seq = 7}, cid).has_value());

  // Publishing must enqueue without synchronous dispatch.
  check_true(received_a1.empty());
  check_true(received_a2.empty());
  check_true(received_b.empty());
  check_eq((*ep_a)->pending_count(), std::size_t{2});
  check_eq((*ep_b)->pending_count(), std::size_t{1});

  // Unsubscribe sub_a2 before draining; its already-queued entry must be skipped.
  sub_a2->unsubscribe();
  check_true(!sub_a2->active());

  auto drained_a = (*ep_a)->drain();
  require_true(drained_a.has_value());
  check_eq(*drained_a, std::size_t{1});
  check_eq((*ep_a)->stats().skipped_inactive_count, std::size_t{1});
  check_eq(received_a1, std::vector<int>{7});
  check_true(received_a2.empty());

  auto drained_b = (*ep_b)->drain();
  require_true(drained_b.has_value());
  check_eq(*drained_b, std::size_t{1});
  check_eq(received_b, std::vector<int>{7});
  check_eq(corr_b, std::vector<ws::CorrelationId>{cid});
}

TEST_CASE("Bus publish is strictly non-recursive when handlers publish follow-up events", "[bus]") {
  ws::Bus bus;
  auto ep = bus.create_endpoint({.name = "chain-ep", .queue_capacity = 16});
  require_true(ep.has_value());

  int active_depth = 0;
  int max_depth = 0;
  std::vector<std::string> trace;

  auto sub_a = bus.subscribe<ChainEventA>(*ep, [&](const ChainEventA& ev) {
    ++active_depth;
    max_depth = std::max(max_depth, active_depth);
    trace.push_back("enter-A:" + std::to_string(ev.value));

    // Re-entrant poll on the same endpoint must fail cleanly instead of deadlocking.
    auto reentrant = (*ep)->poll_one();
    check_error_code(reentrant, ws::BusErrorCode::InvalidArgument);

    require_true(bus.publish(ChainEventB{.value = ev.value * 2}).has_value());
    trace.push_back("exit-A:" + std::to_string(ev.value));
    --active_depth;
  });

  auto sub_b = bus.subscribe<ChainEventB>(*ep, [&](const ChainEventB& ev) {
    ++active_depth;
    max_depth = std::max(max_depth, active_depth);
    trace.push_back("handle-B:" + std::to_string(ev.value));
    --active_depth;
  });
  require_true(sub_a.has_value());
  require_true(sub_b.has_value());

  require_true(bus.publish(ChainEventA{.value = 5}).has_value());
  check_eq((*ep)->pending_count(), std::size_t{1});

  // First poll_one processes only ChainEventA and leaves ChainEventB queued.
  auto step1 = (*ep)->poll_one();
  require_true(step1.has_value());
  check_true(*step1);
  check_eq((*ep)->pending_count(), std::size_t{1});
  check_eq(trace, std::vector<std::string>{"enter-A:5", "exit-A:5"});

  // Second poll_one processes ChainEventB.
  auto step2 = (*ep)->poll_one();
  require_true(step2.has_value());
  check_true(*step2);
  check_eq((*ep)->pending_count(), std::size_t{0});
  check_eq(max_depth, 1);
  check_eq(trace, std::vector<std::string>{"enter-A:5", "exit-A:5", "handle-B:10"});
}

TEST_CASE("Bus enforces single command handler per (CommandType, target) and rejects missing",
          "[bus][command]") {
  ws::Bus bus;
  auto ep1 = bus.create_endpoint({.name = "cmd-1", .queue_capacity = 8});
  auto ep2 = bus.create_endpoint({.name = "cmd-2", .queue_capacity = 8});
  require_true(ep1.has_value());
  require_true(ep2.has_value());

  check_error_code(bus.send_command(ComputeCommand{.operand = 3}),
                   ws::BusErrorCode::NoCommandHandler);

  int default_sum = 0;
  auto reg_default = bus.register_command_handler<ComputeCommand>(
      *ep1, [&](const ComputeCommand& cmd) { default_sum += cmd.operand; });
  require_true(reg_default.has_value());

  check_error_code(bus.register_command_handler<ComputeCommand>(*ep2, [](const ComputeCommand&) {}),
                   ws::BusErrorCode::DuplicateCommandHandler);

  int secondary_sum = 0;
  auto reg_secondary = bus.register_command_handler<ComputeCommand>(
      *ep2, [&](const ComputeCommand& cmd) { secondary_sum += cmd.operand; }, "secondary");
  require_true(reg_secondary.has_value());

  check_error_code(bus.register_command_handler<ComputeCommand>(
                       *ep1, [](const ComputeCommand&) {}, "secondary"),
                   ws::BusErrorCode::DuplicateCommandHandler);

  check_error_code(
      bus.send_command(ComputeCommand{.operand = 9}, ws::CommandOptions{.target = "unknown"}),
      ws::BusErrorCode::NoCommandHandler);

  require_true(bus.send_command(ComputeCommand{.operand = 10}).has_value());
  require_true(
      bus.send_command(ComputeCommand{.operand = 25}, ws::CommandOptions{.target = "secondary"})
          .has_value());

  auto drained = bus.drain_all();
  require_true(drained.has_value());
  check_eq(*drained, std::size_t{2});
  check_eq(default_sum, 10);
  check_eq(secondary_sum, 25);

  // Unregistering frees the slot for re-registration.
  reg_default->unsubscribe();
  check_error_code(bus.send_command(ComputeCommand{.operand = 1}),
                   ws::BusErrorCode::NoCommandHandler);

  auto rereg = bus.register_command_handler<ComputeCommand>(
      *ep2, [&](const ComputeCommand& cmd) { default_sum += cmd.operand * 2; });
  require_true(rereg.has_value());
  require_true(bus.send_command(ComputeCommand{.operand = 4}).has_value());
  require_true(bus.drain_all().has_value());
  check_eq(default_sum, 18);
}

TEST_CASE("Bus correlates directed command requests with response events via CorrelationId",
          "[bus][command][correlation]") {
  ws::Bus bus;
  auto service_ep = bus.create_endpoint({.name = "service", .queue_capacity = 16});
  auto client_ep = bus.create_endpoint({.name = "client", .queue_capacity = 16});
  require_true(service_ep.has_value());
  require_true(client_ep.has_value());

  auto cmd_reg = bus.register_command_handler<ComputeCommand>(
      *service_ep, [&](const ComputeCommand& cmd, ws::CorrelationId corr_id) {
        require_true(bus.publish(ComputeReplyEvent{.result = cmd.operand * cmd.operand}, corr_id)
                         .has_value());
      });
  require_true(cmd_reg.has_value());

  std::unordered_map<ws::CorrelationId, int> replies;
  auto reply_sub = bus.subscribe<ComputeReplyEvent>(
      *client_ep, [&](const ws::EventEnvelope<ComputeReplyEvent>& env) {
        replies.emplace(env.meta.correlation_id, env.payload.result);
      });
  require_true(reply_sub.has_value());

  auto corr1 = bus.send_command(ComputeCommand{.operand = 6});
  require_true(corr1.has_value());
  check_true(*corr1 != ws::kNoCorrelationId);

  const ws::CorrelationId explicit_corr = ws::next_correlation_id();
  auto corr2 = bus.send_command(ComputeCommand{.operand = 9}, explicit_corr);
  require_true(corr2.has_value());
  check_eq(*corr2, explicit_corr);
  check_true(*corr1 != *corr2);

  auto drained = bus.drain_all();
  require_true(drained.has_value());
  check_eq(*drained, std::size_t{4});

  require_true(replies.size() == 2);
  check_eq(replies.at(*corr1), 36);
  check_eq(replies.at(*corr2), 81);
}

TEST_CASE("Bus endpoint overflow policies isolate backpressure across subscribers", "[bus]") {
  ws::Bus bus;
  auto reject_ep = bus.create_endpoint(
      {.name = "reject-ep", .queue_capacity = 2, .overflow_policy = ws::OverflowPolicy::Reject});
  auto drop_oldest_ep = bus.create_endpoint({.name = "oldest-ep",
                                             .queue_capacity = 2,
                                             .overflow_policy = ws::OverflowPolicy::DropOldest});
  auto drop_newest_ep = bus.create_endpoint({.name = "newest-ep",
                                             .queue_capacity = 2,
                                             .overflow_policy = ws::OverflowPolicy::DropNewest});
  require_true(reject_ep.has_value());
  require_true(drop_oldest_ep.has_value());
  require_true(drop_newest_ep.has_value());

  std::vector<int> reject_seen;
  std::vector<int> oldest_seen;
  std::vector<int> newest_seen;

  auto s1 = bus.subscribe<TelemetryEvent>(
      *reject_ep, [&](const TelemetryEvent& ev) { reject_seen.push_back(ev.seq); });
  auto s2 = bus.subscribe<TelemetryEvent>(
      *drop_oldest_ep, [&](const TelemetryEvent& ev) { oldest_seen.push_back(ev.seq); });
  auto s3 = bus.subscribe<TelemetryEvent>(
      *drop_newest_ep, [&](const TelemetryEvent& ev) { newest_seen.push_back(ev.seq); });
  require_true(s1.has_value());
  require_true(s2.has_value());
  require_true(s3.has_value());

  require_true(bus.publish(TelemetryEvent{.producer_id = 0, .seq = 1}).has_value());
  require_true(bus.publish(TelemetryEvent{.producer_id = 0, .seq = 2}).has_value());

  auto overflow_res = bus.publish(TelemetryEvent{.producer_id = 0, .seq = 3});
  check_error_code(overflow_res, ws::BusErrorCode::QueueFull);
  check_eq(overflow_res.error().source, std::optional<std::string>{"reject-ep"});

  require_true(bus.drain_all().has_value());
  check_eq(reject_seen, std::vector<int>{1, 2});
  check_eq(oldest_seen, std::vector<int>{2, 3});
  check_eq(newest_seen, std::vector<int>{1, 2});

  check_eq((*reject_ep)->stats().queue.rejected_count, std::size_t{1});
  check_eq((*drop_oldest_ep)->stats().queue.dropped_oldest_count, std::size_t{1});
  check_eq((*drop_newest_ep)->stats().queue.dropped_newest_count, std::size_t{1});
}

TEST_CASE("Bus handler exception firewall catches throws and invokes fatal handler",
          "[bus][exception]") {
  ws::Bus bus;
  auto ep = bus.create_endpoint({.name = "guarded-ep", .queue_capacity = 16});
  require_true(ep.has_value());

  std::mutex fatal_mutex;
  std::vector<ws::BusError> fatal_errors;
  bus.set_fatal_handler([&](const ws::BusError& err) {
    std::scoped_lock lock(fatal_mutex);
    fatal_errors.push_back(err);
  });

  std::vector<int> processed;
  auto sub = bus.subscribe<TelemetryEvent>(*ep, [&](const TelemetryEvent& ev) {
    if (ev.seq == 1) {
      throw std::runtime_error("simulated handler failure");
    }
    if (ev.seq == 2) {
      throw 42;
    }
    processed.push_back(ev.seq);
  });
  require_true(sub.has_value());

  require_true(bus.publish(TelemetryEvent{.producer_id = 0, .seq = 1}).has_value());
  require_true(bus.publish(TelemetryEvent{.producer_id = 0, .seq = 2}).has_value());
  require_true(bus.publish(TelemetryEvent{.producer_id = 0, .seq = 3}).has_value());

  auto r1 = (*ep)->poll_one();
  check_error_code(r1, ws::BusErrorCode::HandlerThrew);
  check_eq(r1.error().message, std::optional<std::string>{"simulated handler failure"});
  check_eq(r1.error().source, std::optional<std::string>{"guarded-ep"});

  auto r_drain = (*ep)->drain();
  check_error_code(r_drain, ws::BusErrorCode::HandlerThrew);
  check_eq(processed, std::vector<int>{3});

  {
    std::scoped_lock lock(fatal_mutex);
    require_true(fatal_errors.size() == 2);
    check_eq(fatal_errors[0].code, ws::BusErrorCode::HandlerThrew);
    check_eq(fatal_errors[1].code, ws::BusErrorCode::HandlerThrew);
  }
  check_eq((*ep)->stats().handler_error_count, std::size_t{2});
  check_eq((*ep)->stats().dispatched_count, std::size_t{3});

  // Even a throwing fatal handler must never escape the bus boundary.
  bus.set_fatal_handler([](const ws::BusError&) { throw std::logic_error("fatal handler boom"); });
  require_true(bus.publish(TelemetryEvent{.producer_id = 0, .seq = 1}).has_value());
  check_error_code((*ep)->poll_one(), ws::BusErrorCode::HandlerThrew);
  check_eq(bus.fatal_handler_exception_count(), std::size_t{1});
}

TEST_CASE("Bus worker-thread exception firewall keeps processing subsequent messages",
          "[bus][exception]") {
  ws::Bus bus;
  auto worker_ep = bus.create_endpoint({.name = "guarded-worker", .queue_capacity = 16});
  require_true(worker_ep.has_value());

  std::atomic<int> worker_fatal_count{0};
  bus.set_fatal_handler([&](const ws::BusError& err) {
    if (err.code == ws::BusErrorCode::HandlerThrew &&
        err.source == std::optional<std::string>{"guarded-worker"}) {
      worker_fatal_count.fetch_add(1, std::memory_order_relaxed);
    }
  });

  std::atomic<int> worker_ok_count{0};
  auto wsub = bus.subscribe<ChainEventA>(*worker_ep, [&](const ChainEventA& ev) {
    if (ev.value < 0) {
      throw std::runtime_error("worker handler failure");
    }
    worker_ok_count.fetch_add(1, std::memory_order_relaxed);
  });
  require_true(wsub.has_value());
  require_true((*worker_ep)->start_worker().has_value());

  require_true(bus.publish(ChainEventA{.value = -1}).has_value());
  require_true(bus.publish(ChainEventA{.value = 7}).has_value());
  require_true((*worker_ep)->stop_and_drain().has_value());

  check_eq(worker_fatal_count.load(), 1);
  check_eq(worker_ok_count.load(), 1);
  check_eq((*worker_ep)->stats().handler_error_count, std::size_t{1});
  check_eq((*worker_ep)->stats().dispatched_count, std::size_t{2});
}

TEST_CASE("Bus stop_and_drain finishes all queued work cleanly and rejects post-stop operations",
          "[bus][lifecycle]") {
  ws::Bus bus;
  auto worker_ep = bus.create_endpoint({.name = "worker-ep", .queue_capacity = 256});
  auto manual_ep = bus.create_endpoint({.name = "manual-ep", .queue_capacity = 256});
  require_true(worker_ep.has_value());
  require_true(manual_ep.has_value());

  std::atomic<int> worker_count{0};
  std::atomic<int> manual_count{0};

  auto s1 = bus.subscribe<TelemetryEvent>(*worker_ep, [&](const TelemetryEvent&) {
    worker_count.fetch_add(1, std::memory_order_relaxed);
  });
  auto s2 = bus.subscribe<TelemetryEvent>(*manual_ep, [&](const TelemetryEvent&) {
    manual_count.fetch_add(1, std::memory_order_relaxed);
  });
  require_true(s1.has_value());
  require_true(s2.has_value());

  require_true((*worker_ep)->start_worker().has_value());
  check_true((*worker_ep)->worker_running());
  check_error_code((*worker_ep)->start_worker(), ws::BusErrorCode::InvalidArgument);

  constexpr int kCount = 100;
  for (int i = 0; i < kCount; ++i) {
    require_true(bus.publish(TelemetryEvent{.producer_id = 0, .seq = i}).has_value());
  }

  require_true(bus.stop_and_drain().has_value());
  check_true(bus.is_stopped());
  check_true(!(*worker_ep)->worker_running());
  check_eq((*worker_ep)->pending_count(), std::size_t{0});
  check_eq((*manual_ep)->pending_count(), std::size_t{0});
  check_eq(worker_count.load(), kCount);
  check_eq(manual_count.load(), kCount);

  auto drained_again = bus.stop_and_drain();
  require_true(drained_again.has_value());
  check_eq(*drained_again, std::size_t{0});

  check_error_code(bus.publish(TelemetryEvent{}), ws::BusErrorCode::BusStopped);
  check_error_code(bus.send_command(ComputeCommand{}), ws::BusErrorCode::BusStopped);
  check_error_code(bus.create_endpoint({.name = "late", .queue_capacity = 4}),
                   ws::BusErrorCode::BusStopped);
  check_error_code(bus.subscribe<TelemetryEvent>(*manual_ep, [](const TelemetryEvent&) {}),
                   ws::BusErrorCode::BusStopped);
  check_error_code(
      bus.register_command_handler<ComputeCommand>(*manual_ep, [](const ComputeCommand&) {}),
      ws::BusErrorCode::BusStopped);
}

TEST_CASE("Bus handles multi-threaded concurrent publishing, commands, and serial draining safely",
          "[bus][concurrency][tsan]") {
  constexpr int kNumProducers = 4;
  constexpr int kMessagesPerProducer = 250;
  constexpr auto kTotalMessages =
      static_cast<std::size_t>(kNumProducers) * static_cast<std::size_t>(kMessagesPerProducer);

  ws::Bus bus;
  auto worker_ep = bus.create_endpoint({.name = "tsan-worker",
                                        .queue_capacity = kTotalMessages + 64,
                                        .overflow_policy = ws::OverflowPolicy::Reject});
  auto polled_ep = bus.create_endpoint({.name = "tsan-polled",
                                        .queue_capacity = kTotalMessages + 64,
                                        .overflow_policy = ws::OverflowPolicy::Reject});
  auto cmd_ep = bus.create_endpoint({.name = "tsan-cmd",
                                     .queue_capacity = kTotalMessages + 64,
                                     .overflow_policy = ws::OverflowPolicy::Reject});
  require_true(worker_ep.has_value());
  require_true(polled_ep.has_value());
  require_true(cmd_ep.has_value());

  SerialTelemetryTracker worker_tracker(kNumProducers);
  SerialTelemetryTracker polled_tracker(kNumProducers);

  std::atomic<int> cmd_in_handler{0};
  std::atomic<int> cmd_violations{0};
  std::unordered_set<ws::CorrelationId> cmd_corrs;

  auto sub_worker = bus.subscribe<TelemetryEvent>(
      *worker_ep, [&](const TelemetryEvent& ev) { worker_tracker.on_event(ev); });
  auto sub_polled = bus.subscribe<TelemetryEvent>(
      *polled_ep, [&](const TelemetryEvent& ev) { polled_tracker.on_event(ev); });

  auto reg_cmd = bus.register_command_handler<ComputeCommand>(
      *cmd_ep, [&](const ComputeCommand&, ws::CorrelationId cid) {
        if (cmd_in_handler.fetch_add(1, std::memory_order_acq_rel) != 0) {
          cmd_violations.fetch_add(1, std::memory_order_relaxed);
        }
        if (cid == ws::kNoCorrelationId) {
          cmd_violations.fetch_add(1, std::memory_order_relaxed);
        }
        cmd_corrs.insert(cid);
        cmd_in_handler.fetch_sub(1, std::memory_order_acq_rel);
      });

  require_true(sub_worker.has_value());
  require_true(sub_polled.has_value());
  require_true(reg_cmd.has_value());
  require_true((*worker_ep)->start_worker().has_value());
  require_true((*cmd_ep)->start_worker().has_value());

  std::atomic<bool> producers_done{false};
  std::atomic<int> drain_errors{0};
  std::vector<std::thread> drainers;
  drainers.reserve(2);
  for (int d = 0; d < 2; ++d) {
    drainers.emplace_back(run_polled_drainer, *polled_ep, std::cref(producers_done),
                          std::ref(drain_errors));
  }

  std::atomic<int> producer_errors{0};
  std::vector<std::thread> producers;
  producers.reserve(kNumProducers);
  for (int p = 0; p < kNumProducers; ++p) {
    producers.emplace_back(run_telemetry_producer, std::ref(bus), p, kMessagesPerProducer,
                           std::ref(producer_errors));
  }

  for (auto& producer : producers) {
    producer.join();
  }
  producers_done.store(true, std::memory_order_release);
  for (auto& drainer : drainers) {
    drainer.join();
  }

  require_true(bus.stop_and_drain().has_value());

  check_eq(worker_tracker.violations.load(), 0);
  check_eq(polled_tracker.violations.load(), 0);
  check_eq(cmd_violations.load(), 0);
  check_eq(drain_errors.load(), 0);
  check_eq(producer_errors.load(), 0);
  check_eq(worker_tracker.total, kTotalMessages);
  check_eq(polled_tracker.total, kTotalMessages);
  check_eq(cmd_corrs.size(), kTotalMessages);
  check_eq((*worker_ep)->pending_count(), std::size_t{0});
  check_eq((*polled_ep)->pending_count(), std::size_t{0});
  check_eq((*cmd_ep)->pending_count(), std::size_t{0});
}

TEST_CASE("Bus concurrent publish during stop_and_drain delivers every accepted message",
          "[bus][concurrency][tsan]") {
  ws::Bus bus;
  auto ep = bus.create_endpoint(
      {.name = "race-ep", .queue_capacity = 4096, .overflow_policy = ws::OverflowPolicy::Reject});
  require_true(ep.has_value());

  std::atomic<std::size_t> handled{0};
  auto sub = bus.subscribe<TelemetryEvent>(
      *ep, [&](const TelemetryEvent&) { handled.fetch_add(1, std::memory_order_relaxed); });
  require_true(sub.has_value());
  require_true((*ep)->start_worker().has_value());

  std::atomic<std::size_t> accepted{0};
  std::atomic<std::size_t> stopped_rejects{0};
  std::atomic<std::size_t> unexpected_errors{0};
  std::atomic<bool> ready_to_stop{false};

  std::vector<std::thread> producers;
  producers.reserve(3);
  for (int p = 0; p < 3; ++p) {
    producers.emplace_back([&, p] {
      for (int i = 0; i < 400; ++i) {
        auto res = bus.publish(TelemetryEvent{.producer_id = p, .seq = i});
        if (res.has_value()) {
          accepted.fetch_add(1, std::memory_order_relaxed);
          if (i == 50) {
            ready_to_stop.store(true, std::memory_order_release);
          }
        } else if (res.error().code == ws::BusErrorCode::BusStopped) {
          stopped_rejects.fetch_add(1, std::memory_order_relaxed);
        } else {
          unexpected_errors.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }

  while (!ready_to_stop.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }

  require_true(bus.stop_and_drain().has_value());

  for (auto& producer : producers) {
    producer.join();
  }

  check_eq(unexpected_errors.load(), std::size_t{0});
  check_eq((*ep)->pending_count(), std::size_t{0});
  check_eq(handled.load(), accepted.load());
  check_eq(accepted.load() + stopped_rejects.load(), std::size_t{1200});
}

TEST_CASE("SubscriptionHandle outliving Bus is safe and release() detaches lifetime",
          "[bus][lifecycle]") {
  ws::SubscriptionHandle dangling_sub;
  {
    ws::Bus bus;
    auto ep = bus.create_endpoint({.name = "ep", .queue_capacity = 8});
    require_true(ep.has_value());

    int count = 0;
    auto detached = bus.subscribe<TelemetryEvent>(*ep, [&](const TelemetryEvent&) { ++count; });
    require_true(detached.has_value());
    detached->release();
    check_true(!detached->active());

    auto sub = bus.subscribe<TelemetryEvent>(*ep, [](const TelemetryEvent&) {});
    require_true(sub.has_value());
    dangling_sub = std::move(*sub);
    check_true(dangling_sub.active());

    require_true(bus.publish(TelemetryEvent{}).has_value());
    require_true((*ep)->drain().has_value());
    check_eq(count, 1);
  }
  check_true(!dangling_sub.active());
  dangling_sub.unsubscribe();
}

TEST_CASE("to_string covers BusErrorCode, OverflowPolicy, and PushStatus",
          "[bus][error][ring_buffer]") {
  check_eq(ws::to_string(ws::BusErrorCode::Timeout), "Timeout");

  check_eq(ws::to_string(ws::OverflowPolicy::DropOldest), "DropOldest");
  check_eq(ws::to_string(ws::OverflowPolicy::DropNewest), "DropNewest");
  check_eq(ws::to_string(ws::OverflowPolicy::Reject), "Reject");
  check_eq(ws::to_string(ws::OverflowPolicy::Block), "Block");

  check_eq(ws::to_string(ws::PushStatus::Enqueued), "Enqueued");
  check_eq(ws::to_string(ws::PushStatus::DroppedOldest), "DroppedOldest");
  check_eq(ws::to_string(ws::PushStatus::DroppedNewest), "DroppedNewest");

  // Direct RingBuffer usage with OverflowPolicy::Block remains non-blocking and returns QueueFull.
  ws::RingBuffer<int> buf(2, ws::OverflowPolicy::Block);
  check_eq(buf.push(1).value(), ws::PushStatus::Enqueued);
  check_eq(buf.push(2).value(), ws::PushStatus::Enqueued);
  check_error_code(buf.push(3), ws::BusErrorCode::QueueFull);
  check_eq(buf.stats().rejected_count, std::size_t{1});
}

TEST_CASE("OverflowPolicy::Block applies backpressure until consumer drains without losing events",
          "[bus][backpressure][tsan]") {
  ws::Bus bus;
  auto ep = bus.create_endpoint(
      {.name = "block-ep", .queue_capacity = 1, .overflow_policy = ws::OverflowPolicy::Block});
  require_true(ep.has_value());

  OrderedTrace trace;
  std::latch handler_started{1};
  std::latch release_handler{1};

  auto sub = bus.subscribe<TelemetryEvent>(*ep, [&](const TelemetryEvent& ev) {
    if (ev.seq == 1) {
      trace.record("handle-start:1");
      handler_started.count_down();
      release_handler.wait();
      trace.record("handle-end:1");
    } else {
      trace.record("handle:" + std::to_string(ev.seq));
    }
  });
  require_true(sub.has_value());
  require_true((*ep)->start_worker().has_value());

  // #1 is popped immediately by the worker and held inside the handler.
  require_true(bus.publish(TelemetryEvent{.producer_id = 0, .seq = 1}).has_value());
  handler_started.wait();

  // #2 fills the single queue slot.
  require_true(bus.publish(TelemetryEvent{.producer_id = 0, .seq = 2}).has_value());

  // #3 must block until #1 finishes and the worker pops #2.
  std::atomic<bool> publish3_ok{false};
  std::thread publisher([&] {
    auto res = bus.publish(TelemetryEvent{.producer_id = 0, .seq = 3});
    publish3_ok.store(res.has_value(), std::memory_order_release);
    trace.record("publish-done:3");
  });

  // Give publisher a brief chance to reach the blocking wait, then release the handler.
  std::this_thread::sleep_for(std::chrono::milliseconds(15));
  release_handler.count_down();
  publisher.join();

  require_true(bus.stop_and_drain().has_value());
  check_true(publish3_ok.load(std::memory_order_acquire));

  const int end1 = trace.index_of("handle-end:1");
  const int done3 = trace.index_of("publish-done:3");
  const int handle2 = trace.index_of("handle:2");
  const int handle3 = trace.index_of("handle:3");
  check_true(end1 >= 0);
  check_true(done3 >= 0);
  check_true(end1 < done3);
  check_true(handle2 >= 0);
  check_true(handle3 >= 0);
  check_eq((*ep)->stats().dispatched_count, std::size_t{3});
}

TEST_CASE("OverflowPolicy::Block wakes blocked publishers with BusStopped on stop_and_drain",
          "[bus][backpressure][lifecycle][tsan]") {
  ws::Bus bus;
  auto ep = bus.create_endpoint(
      {.name = "block-stop-ep", .queue_capacity = 1, .overflow_policy = ws::OverflowPolicy::Block});
  require_true(ep.has_value());

  std::atomic<int> handled{0};
  auto sub = bus.subscribe<TelemetryEvent>(
      *ep, [&](const TelemetryEvent&) { handled.fetch_add(1, std::memory_order_relaxed); });
  require_true(sub.has_value());

  // Manual endpoint (no worker): fill the single slot.
  require_true(bus.publish(TelemetryEvent{.producer_id = 0, .seq = 1}).has_value());

  std::latch entering_publish{1};
  std::optional<ws::BusResult<void>> blocked_result;
  std::thread blocked_pub([&] {
    entering_publish.count_down();
    blocked_result =
        bus.publish(TelemetryEvent{.producer_id = 0, .seq = 2},
                    ws::MessageContext{.correlation_id = 777, .source = "blocked-producer"});
  });

  entering_publish.wait();
  std::this_thread::sleep_for(std::chrono::milliseconds(15));

  require_true(bus.stop_and_drain().has_value());
  blocked_pub.join();

  require_true(blocked_result.has_value());
  if (blocked_result.has_value()) {
    check_error_code(*blocked_result, ws::BusErrorCode::BusStopped);
    check_eq(blocked_result->error().source, std::optional<std::string>{"block-stop-ep"});
    check_eq(blocked_result->error().context,
             std::vector<std::string>{"correlation_id=777", "source=blocked-producer"});
  }
  check_eq(handled.load(), 1);
}

TEST_CASE("OverflowPolicy::Block prevents self-enqueue deadlock on the endpoint dispatch thread",
          "[bus][backpressure]") {
  ws::Bus bus;
  auto ep = bus.create_endpoint(
      {.name = "self-block-ep", .queue_capacity = 1, .overflow_policy = ws::OverflowPolicy::Block});
  require_true(ep.has_value());

  std::optional<ws::BusResult<void>> first_self_pub;
  std::optional<ws::BusResult<void>> second_self_pub;
  int b_count = 0;

  auto sub_a = bus.subscribe<ChainEventA>(*ep, [&](const ChainEventA&) {
    // Queue is empty while ChainEventA is executing -> first self-publish succeeds.
    first_self_pub = bus.publish(ChainEventB{.value = 1});
    // Queue is now full (capacity 1) -> second self-publish must fail with QueueFull, not deadlock.
    second_self_pub = bus.publish(ChainEventB{.value = 2});
  });
  auto sub_b = bus.subscribe<ChainEventB>(*ep, [&](const ChainEventB&) { ++b_count; });
  require_true(sub_a.has_value());
  require_true(sub_b.has_value());

  require_true(bus.publish(ChainEventA{.value = 1}).has_value());
  require_true((*ep)->poll_one().has_value());
  require_true(first_self_pub.has_value());
  if (first_self_pub.has_value()) {
    check_true(first_self_pub->has_value());
  }
  require_true(second_self_pub.has_value());
  if (second_self_pub.has_value()) {
    check_error_code(*second_self_pub, ws::BusErrorCode::QueueFull);
  }

  require_true((*ep)->drain().has_value());
  check_eq(b_count, 1);
}

TEST_CASE("Ambient MessageContext propagates across chained publishes and commands and restores",
          "[bus][context]") {
  check_true(!ws::current_context().has_value());
  check_true(!ws::current_correlation_id().has_value());
  check_true(!ws::current_source().has_value());

  ws::Bus bus;
  auto ep_a = bus.create_endpoint({.name = "ctx-a", .queue_capacity = 16});
  auto ep_b = bus.create_endpoint({.name = "ctx-b", .queue_capacity = 16});
  auto ep_cmd = bus.create_endpoint({.name = "ctx-cmd", .queue_capacity = 16});
  require_true(ep_a.has_value());
  require_true(ep_b.has_value());
  require_true(ep_cmd.has_value());

  std::optional<ws::MessageContext> seen_in_a;
  std::optional<ws::CorrelationId> seen_cid_in_b;
  std::optional<std::string> seen_src_in_b;
  ws::EnvelopeMeta seen_cmd_meta{};

  auto sub_a = bus.subscribe<ChainEventA>(*ep_a, [&](const ChainEventA& ev) {
    seen_in_a = ws::current_context();
    // Inherit both correlation_id and source automatically.
    require_true(bus.publish(ChainEventB{.value = ev.value + 1}).has_value());
  });
  auto sub_b = bus.subscribe<ChainEventB>(*ep_b, [&](const ChainEventB& ev) {
    seen_cid_in_b = ws::current_correlation_id();
    seen_src_in_b = ws::current_source();
    // Inherit ambient correlation_id and source in send_command.
    require_true(bus.send_command(ComputeCommand{.operand = ev.value}).has_value());
  });
  auto reg_cmd = bus.register_command_handler<ComputeCommand>(
      *ep_cmd, [&](const ws::CommandEnvelope<ComputeCommand>& env) { seen_cmd_meta = env.meta; });
  require_true(sub_a.has_value());
  require_true(sub_b.has_value());
  require_true(reg_cmd.has_value());

  const ws::CorrelationId root_cid = ws::next_correlation_id();
  require_true(bus.publish(ChainEventA{.value = 10},
                           ws::MessageContext{.correlation_id = root_cid, .source = "ingress-api"})
                   .has_value());

  require_true(bus.drain_all().has_value());

  // Ambient context must be cleared outside dispatch.
  check_true(!ws::current_context().has_value());
  check_true(!ws::current_correlation_id().has_value());
  check_true(!ws::current_source().has_value());

  require_true(seen_in_a.has_value());
  if (seen_in_a.has_value()) {
    check_eq(*seen_in_a, (ws::MessageContext{.correlation_id = root_cid, .source = "ingress-api"}));
  }
  check_eq(seen_cid_in_b, std::optional<ws::CorrelationId>{root_cid});
  check_eq(seen_src_in_b, std::optional<std::string>{"ingress-api"});
  check_eq(seen_cmd_meta.correlation_id, root_cid);
  check_eq(seen_cmd_meta.source, "ingress-api");
}

TEST_CASE("Ambient context restores after handler throws and attaches describe_context to BusError",
          "[bus][context][exception]") {
  ws::Bus bus;
  auto ep = bus.create_endpoint({.name = "ctx-throw-ep", .queue_capacity = 8});
  require_true(ep.has_value());

  auto sub = bus.subscribe<ChainEventA>(
      *ep, [](const ChainEventA&) { throw std::runtime_error("boom with context"); });
  require_true(sub.has_value());

  const ws::CorrelationId cid = ws::next_correlation_id();
  const ws::MessageContext ctx{.correlation_id = cid, .source = "scheduler"};
  check_eq(ws::describe_context(ctx),
           std::vector<std::string>{"correlation_id=" + std::to_string(cid), "source=scheduler"});

  require_true(bus.publish(ChainEventA{.value = 1}, ctx).has_value());
  auto step = (*ep)->poll_one();
  check_error_code(step, ws::BusErrorCode::HandlerThrew);
  check_eq(step.error().source, std::optional<std::string>{"ctx-throw-ep"});
  check_eq(step.error().context, ws::describe_context(ctx));
  check_true(!ws::current_context().has_value());

  // NoCommandHandler must populate source and context consistently.
  auto missing = bus.send_command(
      ComputeCommand{.operand = 5},
      ws::CommandOptions{.target = "missing", .correlation_id = cid, .source = "cli"});
  check_error_code(missing, ws::BusErrorCode::NoCommandHandler);
  check_eq(missing.error().source, std::optional<std::string>{"ws::core::bus::Bus::send_command"});
  check_eq(missing.error().context,
           std::vector<std::string>{"correlation_id=" + std::to_string(cid), "source=cli"});
}

TEST_CASE("Request/response supports typed replies, BusResult, targets, and move-only payloads",
          "[bus][request][tsan]") {
  ws::Bus bus;
  auto ep = bus.create_endpoint({.name = "rpc-ep", .queue_capacity = 16});
  require_true(ep.has_value());
  require_true((*ep)->start_worker().has_value());

  auto reg_default = bus.register_request_handler<LookupRequest>(
      *ep, [](const LookupRequest& req, const ws::EnvelopeMeta& meta) -> LookupReply {
        return LookupReply{
            .label = "default:" + std::to_string(req.key),
            .correlation_id = meta.correlation_id,
            .source = meta.source,
        };
      });
  require_true(reg_default.has_value());

  // Duplicate request handler on same (Request, target) must be rejected.
  check_error_code(
      bus.register_request_handler<LookupRequest>(*ep, [](const LookupRequest&) { return 1; }),
      ws::BusErrorCode::DuplicateCommandHandler);
  // Registering a fire-and-forget command handler on the same key must also be rejected.
  check_error_code(bus.register_command_handler<LookupRequest>(*ep, [](const LookupRequest&) {}),
                   ws::BusErrorCode::DuplicateCommandHandler);

  // Targeted handler returning BusResult<LookupReply>.
  auto reg_targeted = bus.register_request_handler<LookupRequest>(
      *ep,
      [](const ws::CommandEnvelope<LookupRequest>& env) -> ws::BusResult<LookupReply> {
        if (env.payload.key < 0) {
          return ws::unexpected_error(ws::BusErrorCode::InvalidArgument,
                                      "key must be non-negative");
        }
        return LookupReply{
            .label = "targeted:" + std::to_string(env.payload.key),
            .correlation_id = env.meta.correlation_id,
            .source = env.meta.source,
        };
      },
      "checked");
  require_true(reg_targeted.has_value());

  // Move-only reply type.
  auto reg_move_only = bus.register_request_handler<ComputeCommand>(
      *ep, [](const ComputeCommand& cmd) -> MoveOnlyReply {
        return MoveOnlyReply{.value = std::make_unique<int>(cmd.operand * 3)};
      });
  require_true(reg_move_only.has_value());

  const ws::CorrelationId cid = ws::next_correlation_id();
  auto reply = bus.send_request<LookupReply>(
      LookupRequest{.key = 42},
      ws::CommandOptions{.target = {}, .correlation_id = cid, .source = "frontend"});
  require_true(reply.has_value());
  check_eq(reply->label, "default:42");
  check_eq(reply->correlation_id, cid);
  check_eq(reply->source, "frontend");

  auto ok_targeted = bus.send_request<LookupReply>(
      LookupRequest{.key = 7}, ws::CommandOptions{.target = "checked", .source = "admin"});
  require_true(ok_targeted.has_value());
  check_eq(ok_targeted->label, "targeted:7");
  check_eq(ok_targeted->source, "admin");

  auto err_targeted = bus.send_request<LookupReply>(
      LookupRequest{.key = -1},
      ws::CommandOptions{.target = "checked", .correlation_id = cid, .source = "admin"});
  check_error_code(err_targeted, ws::BusErrorCode::InvalidArgument);
  check_eq(err_targeted.error().source, std::optional<std::string>{"rpc-ep"});
  check_eq(err_targeted.error().context,
           std::vector<std::string>{"correlation_id=" + std::to_string(cid), "source=admin"});

  auto move_reply = bus.send_request<MoveOnlyReply>(ComputeCommand{.operand = 11});
  require_true(move_reply.has_value());
  require_true(move_reply->value != nullptr);
  check_eq(*move_reply->value, 33);

  // Reply type mismatch must fail safely with InvalidArgument (never unsafe cast).
  auto mismatch = bus.send_request<int>(
      LookupRequest{.key = 1}, ws::CommandOptions{.correlation_id = cid, .source = "mismatch"});
  check_error_code(mismatch, ws::BusErrorCode::InvalidArgument);
  check_eq(mismatch.error().source, std::optional<std::string>{"ws::core::bus::Bus::send_request"});
  check_eq(mismatch.error().context,
           std::vector<std::string>{"correlation_id=" + std::to_string(cid), "source=mismatch"});

  // Missing request handler must populate source and context.
  auto missing = bus.send_request<LookupReply>(
      LookupRequest{.key = 1},
      ws::CommandOptions{.target = "absent", .correlation_id = cid, .source = "caller"});
  check_error_code(missing, ws::BusErrorCode::NoCommandHandler);
  check_eq(missing.error().source, std::optional<std::string>{"ws::core::bus::Bus::send_request"});
  check_eq(missing.error().context,
           std::vector<std::string>{"correlation_id=" + std::to_string(cid), "source=caller"});

  require_true(bus.stop_and_drain().has_value());
}

TEST_CASE("Request/response handles exceptions, timeouts, same-endpoint deadlock, and shutdown",
          "[bus][request][tsan]") {
  ws::Bus bus;
  auto ep = bus.create_endpoint(
      {.name = "rpc-guard-ep", .queue_capacity = 1, .overflow_policy = ws::OverflowPolicy::Block});
  require_true(ep.has_value());
  require_true((*ep)->start_worker().has_value());

  std::atomic<int> fatal_count{0};
  bus.set_fatal_handler([&](const ws::BusError& err) {
    if (err.code == ws::BusErrorCode::HandlerThrew) {
      fatal_count.fetch_add(1, std::memory_order_relaxed);
    }
  });

  // Exception firewall on request handlers.
  auto throw_reg =
      bus.register_request_handler<ComputeCommand>(*ep, [](const ComputeCommand& cmd) -> int {
        if (cmd.operand == 1) {
          throw std::runtime_error("rpc exploded");
        }
        throw 99;
      });
  require_true(throw_reg.has_value());

  const ws::CorrelationId cid = ws::next_correlation_id();
  auto threw_std = bus.send_request<int>(
      ComputeCommand{.operand = 1}, ws::CommandOptions{.correlation_id = cid, .source = "client"});
  check_error_code(threw_std, ws::BusErrorCode::HandlerThrew);
  check_eq(threw_std.error().message, std::optional<std::string>{"rpc exploded"});
  check_eq(threw_std.error().source, std::optional<std::string>{"rpc-guard-ep"});
  check_eq(threw_std.error().context,
           std::vector<std::string>{"correlation_id=" + std::to_string(cid), "source=client"});

  auto threw_unknown = bus.send_request<int>(ComputeCommand{.operand = 2});
  check_error_code(threw_unknown, ws::BusErrorCode::HandlerThrew);
  check_eq(fatal_count.load(), 2);
  throw_reg->unsubscribe();

  // Same-endpoint deadlock protection.
  std::optional<ws::BusResult<int>> self_call_result;
  auto deadlock_reg =
      bus.register_request_handler<LookupRequest>(*ep, [&](const LookupRequest& req) -> int {
        if (req.key == 0) {
          self_call_result = bus.send_request<int>(LookupRequest{.key = 1});
        }
        return req.key;
      });
  require_true(deadlock_reg.has_value());

  auto outer = bus.send_request<int>(
      LookupRequest{.key = 0}, ws::CommandOptions{.correlation_id = cid, .source = "reentrant"});
  require_true(outer.has_value());
  check_eq(*outer, 0);
  require_true(self_call_result.has_value());
  if (self_call_result.has_value()) {
    check_error_code(*self_call_result, ws::BusErrorCode::InvalidArgument);
    check_eq(self_call_result->error().message,
             std::optional<std::string>{
                 "cannot block on send_request targeting the current endpoint thread"});
    check_eq(self_call_result->error().context,
             std::vector<std::string>{"correlation_id=" + std::to_string(cid), "source=reentrant"});
  }
  deadlock_reg->unsubscribe();

  // Timeout expiration + safe late completion + stop_and_drain wakeup.
  std::latch slow_started{1};
  std::latch allow_slow_finish{1};
  auto slow_reg =
      bus.register_request_handler<LookupRequest>(*ep, [&](const LookupRequest& req) -> int {
        if (req.key == 100) {
          slow_started.count_down();
          allow_slow_finish.wait();
        }
        return req.key;
      });
  require_true(slow_reg.has_value());

  // Negative timeout rejected cleanly.
  check_error_code(
      bus.send_request<int>(LookupRequest{.key = 1}, {}, std::chrono::milliseconds{-1}),
      ws::BusErrorCode::InvalidArgument);

  auto timed_out =
      bus.send_request<int>(LookupRequest{.key = 100},
                            ws::CommandOptions{.correlation_id = cid, .source = "timeout-caller"},
                            std::chrono::milliseconds{20});
  check_error_code(timed_out, ws::BusErrorCode::Timeout);
  check_eq(timed_out.error().source,
           std::optional<std::string>{"ws::core::bus::Bus::send_request"});
  check_eq(
      timed_out.error().context,
      std::vector<std::string>{"correlation_id=" + std::to_string(cid), "source=timeout-caller"});

  // Ensure the slow handler is running; fill the 1-slot queue with a second request, then block a
  // third request in enqueue() and verify stop_and_drain wakes it cleanly with BusStopped.
  slow_started.wait();
  std::optional<ws::BusResult<int>> second_res;
  std::thread second_req([&] { second_res = bus.send_request<int>(LookupRequest{.key = 200}); });

  // Wait until the single queue slot is occupied by request 200.
  while ((*ep)->pending_count() == 0) {
    std::this_thread::yield();
  }

  std::optional<ws::BusResult<int>> stopped_req;
  std::latch third_entering{1};
  std::thread third_req([&] {
    third_entering.count_down();
    stopped_req = bus.send_request<int>(LookupRequest{.key = 300});
  });

  third_entering.wait();
  std::this_thread::sleep_for(std::chrono::milliseconds(15));

  // Unblock slow handler while stop_and_drain runs concurrently.
  std::optional<ws::BusResult<std::size_t>> stop_res;
  std::thread stopper([&] { stop_res = bus.stop_and_drain(); });
  std::this_thread::sleep_for(std::chrono::milliseconds(15));
  allow_slow_finish.count_down();

  stopper.join();
  second_req.join();
  third_req.join();

  require_true(stop_res.has_value());
  if (stop_res.has_value()) {
    check_true(stop_res->has_value());
  }
  require_true(second_res.has_value());
  if (second_res.has_value()) {
    require_true(second_res->has_value());
    check_eq(**second_res, 200);
  }
  require_true(stopped_req.has_value());
  if (stopped_req.has_value()) {
    check_error_code(*stopped_req, ws::BusErrorCode::BusStopped);
  }

  // Post-stop send_request must immediately return BusStopped.
  check_error_code(bus.send_request<int>(LookupRequest{.key = 400}), ws::BusErrorCode::BusStopped);
}

TEST_CASE("Request/response handles concurrent callers and DropOldest eviction safely",
          "[bus][request][concurrency][tsan]") {
  ws::Bus bus;
  auto worker_ep = bus.create_endpoint({.name = "rpc-tsan-worker",
                                        .queue_capacity = 64,
                                        .overflow_policy = ws::OverflowPolicy::Block});
  auto drop_ep = bus.create_endpoint({.name = "rpc-drop-ep",
                                      .queue_capacity = 1,
                                      .overflow_policy = ws::OverflowPolicy::DropOldest});
  require_true(worker_ep.has_value());
  require_true(drop_ep.has_value());

  auto reg_worker = bus.register_request_handler<ComputeCommand>(
      *worker_ep, [](const ComputeCommand& cmd) -> int { return cmd.operand * 2; });
  auto reg_drop = bus.register_request_handler<LookupRequest>(
      *drop_ep, [](const LookupRequest& req) -> int { return req.key; });
  require_true(reg_worker.has_value());
  require_true(reg_drop.has_value());
  require_true((*worker_ep)->start_worker().has_value());

  // Multi-threaded concurrent send_request stress test.
  constexpr int kThreads = 4;
  constexpr int kCallsPerThread = 50;
  std::atomic<int> failures{0};
  std::vector<std::thread> callers;
  callers.reserve(kThreads);
  for (int t = 0; t < kThreads; ++t) {
    callers.emplace_back([&, t] {
      for (int i = 0; i < kCallsPerThread; ++i) {
        const int input = (t * 1000) + i;
        auto res =
            bus.send_request<int>(ComputeCommand{.operand = input},
                                  ws::CommandOptions{.source = "caller-" + std::to_string(t)});
        if (!res.has_value() || *res != input * 2) {
          failures.fetch_add(1, std::memory_order_relaxed);
        }
      }
    });
  }
  for (auto& caller : callers) {
    caller.join();
  }
  check_eq(failures.load(), 0);

  // DropOldest eviction must wake evicted request cleanly with QueueFull rather than hanging.
  std::optional<ws::BusResult<int>> evicted_result;
  std::thread evicted_caller(
      [&] { evicted_result = bus.send_request<int>(LookupRequest{.key = 1}); });
  while ((*drop_ep)->pending_count() == 0) {
    std::this_thread::yield();
  }

  std::optional<ws::BusResult<int>> survivor_result;
  std::thread survivor_caller(
      [&] { survivor_result = bus.send_request<int>(LookupRequest{.key = 2}); });

  evicted_caller.join();
  require_true(evicted_result.has_value());
  if (evicted_result.has_value()) {
    check_error_code(*evicted_result, ws::BusErrorCode::QueueFull);
  }

  require_true((*drop_ep)->drain().has_value());
  survivor_caller.join();
  require_true(survivor_result.has_value());
  if (survivor_result.has_value()) {
    check_eq(survivor_result->value(), 2);
  }

  require_true(bus.stop_and_drain().has_value());
}

TEST_CASE("Request/response wakes cleanly on DropNewest and pre-dispatch unregistration",
          "[bus][request][tsan]") {
  ws::Bus bus;
  auto ep = bus.create_endpoint({.name = "rpc-drop-newest",
                                 .queue_capacity = 1,
                                 .overflow_policy = ws::OverflowPolicy::DropNewest});
  require_true(ep.has_value());

  auto reg = bus.register_request_handler<LookupRequest>(
      *ep, [](const LookupRequest& req) -> int { return req.key; });
  require_true(reg.has_value());

  // Enqueue request 1 onto manual endpoint (fills capacity 1), then call request 2 -> DropNewest
  // returns QueueFull immediately instead of blocking.
  std::optional<ws::BusResult<int>> first_res;
  std::thread first_caller([&] { first_res = bus.send_request<int>(LookupRequest{.key = 1}); });
  while ((*ep)->pending_count() == 0) {
    std::this_thread::yield();
  }

  auto dropped = bus.send_request<int>(LookupRequest{.key = 2});
  check_error_code(dropped, ws::BusErrorCode::QueueFull);

  // Unregister handler before draining: queued request 1 must wake cleanly with NoCommandHandler.
  reg->unsubscribe();
  require_true((*ep)->drain().has_value());
  first_caller.join();
  require_true(first_res.has_value());
  if (first_res.has_value()) {
    check_error_code(*first_res, ws::BusErrorCode::NoCommandHandler);
  }
}
