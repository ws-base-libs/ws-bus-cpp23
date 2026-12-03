#ifndef WS_BUS_RING_BUFFER_H_
#define WS_BUS_RING_BUFFER_H_

#include <ws/bus/bus_error.h>

#include <concepts>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string_view>
#include <utility>
#include <vector>

namespace ws::core::bus {

enum class OverflowPolicy : std::uint8_t {
  DropOldest,
  DropNewest,
  Reject,
  Block,
};

enum class PushStatus : std::uint8_t {
  Enqueued,
  DroppedOldest,
  DroppedNewest,
};

[[nodiscard]] constexpr std::string_view to_string(OverflowPolicy policy) noexcept {
  switch (policy) {
    case OverflowPolicy::DropOldest:
      return "DropOldest";
    case OverflowPolicy::DropNewest:
      return "DropNewest";
    case OverflowPolicy::Reject:
      return "Reject";
    case OverflowPolicy::Block:
      return "Block";
  }
  return "UnknownOverflowPolicy";
}

[[nodiscard]] constexpr std::string_view to_string(PushStatus status) noexcept {
  switch (status) {
    case PushStatus::Enqueued:
      return "Enqueued";
    case PushStatus::DroppedOldest:
      return "DroppedOldest";
    case PushStatus::DroppedNewest:
      return "DroppedNewest";
  }
  return "UnknownPushStatus";
}

struct RingBufferStats {
  std::size_t pushed_count = 0;
  std::size_t popped_count = 0;
  std::size_t dropped_oldest_count = 0;
  std::size_t dropped_newest_count = 0;
  std::size_t rejected_count = 0;

  [[nodiscard]] constexpr std::size_t overflow_count() const noexcept {
    return dropped_oldest_count + dropped_newest_count + rejected_count;
  }

  [[nodiscard]] constexpr bool operator==(const RingBufferStats&) const = default;
};

// Fixed-capacity FIFO ring buffer with explicit overflow semantics and telemetry.
// Externally synchronized; safe for move-only element types.
template <typename T>
class RingBuffer {
 public:
  explicit RingBuffer(std::size_t capacity, OverflowPolicy policy = OverflowPolicy::Reject)
      : slots_(capacity), capacity_(capacity), policy_(policy) {}

  [[nodiscard]] static BusResult<RingBuffer<T>> create(
      std::size_t capacity, OverflowPolicy policy = OverflowPolicy::Reject) {
    if (capacity == 0) {
      return ws::unexpected_error(BusErrorCode::InvalidArgument,
                                  "ring buffer capacity must be greater than zero");
    }
    return RingBuffer<T>(capacity, policy);
  }

  template <typename... Args>
    requires std::constructible_from<T, Args...>
  [[nodiscard]] BusResult<PushStatus> emplace(Args&&... args) {
    if (capacity_ == 0) {
      if (policy_ == OverflowPolicy::Reject || policy_ == OverflowPolicy::Block) {
        ++stats_.rejected_count;
        return ws::unexpected_error(BusErrorCode::QueueFull, "ring buffer has zero capacity");
      }
      ++stats_.dropped_newest_count;
      return PushStatus::DroppedNewest;
    }

    if (size_ == capacity_) {
      switch (policy_) {
        case OverflowPolicy::Reject:
        case OverflowPolicy::Block:
          ++stats_.rejected_count;
          return ws::unexpected_error(BusErrorCode::QueueFull, "ring buffer is full");
        case OverflowPolicy::DropNewest:
          ++stats_.dropped_newest_count;
          return PushStatus::DroppedNewest;
        case OverflowPolicy::DropOldest:
          slots_[head_].reset();
          head_ = (head_ + 1U) % capacity_;
          --size_;
          ++stats_.dropped_oldest_count;
          slots_[tail_].emplace(std::forward<Args>(args)...);
          tail_ = (tail_ + 1U) % capacity_;
          ++size_;
          ++stats_.pushed_count;
          return PushStatus::DroppedOldest;
      }
    }

    slots_[tail_].emplace(std::forward<Args>(args)...);
    tail_ = (tail_ + 1U) % capacity_;
    ++size_;
    ++stats_.pushed_count;
    return PushStatus::Enqueued;
  }

  [[nodiscard]] BusResult<PushStatus> push(const T& value)
    requires std::copy_constructible<T>
  {
    return emplace(value);
  }

  [[nodiscard]] BusResult<PushStatus> push(T&& value)
    requires std::move_constructible<T>
  {
    return emplace(std::move(value));
  }

  [[nodiscard]] std::optional<T> pop() {
    if (size_ == 0) {
      return std::nullopt;
    }
    auto& slot = slots_[head_];
    std::optional<T> result = std::move(slot);
    slot.reset();
    head_ = (head_ + 1U) % capacity_;
    --size_;
    ++stats_.popped_count;
    return result;
  }

  [[nodiscard]] const T* front() const noexcept {
    if (size_ == 0) {
      return nullptr;
    }
    const auto& slot = slots_[head_];
    return slot.has_value() ? &(*slot) : nullptr;
  }

  [[nodiscard]] T* front() noexcept {
    if (size_ == 0) {
      return nullptr;
    }
    auto& slot = slots_[head_];
    return slot.has_value() ? &(*slot) : nullptr;
  }

  void clear() noexcept {
    for (auto& slot : slots_) {
      slot.reset();
    }
    head_ = 0;
    tail_ = 0;
    size_ = 0;
  }

  [[nodiscard]] std::size_t capacity() const noexcept { return capacity_; }
  [[nodiscard]] std::size_t size() const noexcept { return size_; }
  [[nodiscard]] bool empty() const noexcept { return size_ == 0; }
  [[nodiscard]] bool full() const noexcept { return size_ == capacity_; }
  [[nodiscard]] OverflowPolicy overflow_policy() const noexcept { return policy_; }
  [[nodiscard]] const RingBufferStats& stats() const noexcept { return stats_; }
  [[nodiscard]] std::size_t overflow_count() const noexcept { return stats_.overflow_count(); }

  void reset_stats() noexcept { stats_ = RingBufferStats{}; }

 private:
  std::vector<std::optional<T>> slots_;
  std::size_t capacity_ = 0;
  std::size_t head_ = 0;
  std::size_t tail_ = 0;
  std::size_t size_ = 0;
  OverflowPolicy policy_ = OverflowPolicy::Reject;
  RingBufferStats stats_{};
};

}  // namespace ws::core::bus

namespace ws {

using core::bus::OverflowPolicy;
using core::bus::PushStatus;
using core::bus::RingBuffer;
using core::bus::RingBufferStats;
using core::bus::to_string;

}  // namespace ws

#endif  // WS_BUS_RING_BUFFER_H_
