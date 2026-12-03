#ifndef WS_BUS_BUS_ERROR_H_
#define WS_BUS_BUS_ERROR_H_

#include <ws/error/error.h>

#include <cstdint>
#include <string>
#include <string_view>

namespace ws::core::bus {

enum class BusErrorCode : std::uint8_t {
  QueueFull,
  NoCommandHandler,
  DuplicateCommandHandler,
  BusStopped,
  InvalidArgument,
  HandlerThrew,
  Timeout,
};

using BusError = ws::Error<BusErrorCode>;

template <typename T>
using BusResult = ws::Result<T, BusErrorCode>;

[[nodiscard]] constexpr std::string_view to_string(BusErrorCode code) noexcept {
  switch (code) {
    case BusErrorCode::QueueFull:
      return "QueueFull";
    case BusErrorCode::NoCommandHandler:
      return "NoCommandHandler";
    case BusErrorCode::DuplicateCommandHandler:
      return "DuplicateCommandHandler";
    case BusErrorCode::BusStopped:
      return "BusStopped";
    case BusErrorCode::InvalidArgument:
      return "InvalidArgument";
    case BusErrorCode::HandlerThrew:
      return "HandlerThrew";
    case BusErrorCode::Timeout:
      return "Timeout";
  }
  return "UnknownBusErrorCode";
}

[[nodiscard]] constexpr std::string format_bus_error(const BusError& error) {
  return ws::format_error(error, [](BusErrorCode code) { return to_string(code); });
}

}  // namespace ws::core::bus

namespace ws {

using core::bus::BusError;
using core::bus::BusErrorCode;
using core::bus::BusResult;
using core::bus::format_bus_error;
using core::bus::to_string;

}  // namespace ws

#endif  // WS_BUS_BUS_ERROR_H_
