cmake_minimum_required(VERSION 3.28)
project(ws_bus_cpp23 VERSION 0.2.0 LANGUAGES CXX)

if(PROJECT_IS_TOP_LEVEL)
  set(CMAKE_CXX_STANDARD 23)
  set(CMAKE_CXX_STANDARD_REQUIRED ON)
  set(CMAKE_CXX_EXTENSIONS OFF)
  set(CMAKE_CXX_SCAN_FOR_MODULES OFF)
endif()

option(WS_BUS_BUILD_TESTS "Build ws-bus-cpp23 standalone tests" ${PROJECT_IS_TOP_LEVEL})
set(WS_BUS_DEFAULT_TEST_TIMEOUT 5 CACHE STRING "Default per-test CTest timeout in seconds")

if(NOT TARGET ws-error-cpp23)
  set(WS_ERROR_SOURCE_DIR "" CACHE PATH "Path to ws-error-cpp23 source directory")
  set(_ws_error_candidates "")
  if(WS_ERROR_SOURCE_DIR)
    list(APPEND _ws_error_candidates "${WS_ERROR_SOURCE_DIR}")
  endif()
  if(DEFINED ENV{WS_ROOT} AND NOT "$ENV{WS_ROOT}" STREQUAL "")
    list(APPEND _ws_error_candidates "$ENV{WS_ROOT}/ws-libs/ws-error-cpp23")
  endif()
  list(APPEND _ws_error_candidates "${CMAKE_CURRENT_SOURCE_DIR}/../ws-error-cpp23")

  set(_ws_error_resolved "")
  foreach(_candidate IN LISTS _ws_error_candidates)
    if(EXISTS "${_candidate}/CMakeLists.txt")
      set(_ws_error_resolved "${_candidate}")
      break()
    endif()
  endforeach()

  if(NOT _ws_error_resolved)
    message(FATAL_ERROR
      "ws-bus-cpp23 requires target 'ws-error-cpp23', but it was not found. "
      "Set WS_ERROR_SOURCE_DIR or WS_ROOT, or place ws-error-cpp23 beside ws-bus-cpp23.")
  endif()

  add_subdirectory(
    "${_ws_error_resolved}"
    "${CMAKE_CURRENT_BINARY_DIR}/_deps/ws-error-cpp23"
    EXCLUDE_FROM_ALL
  )
endif()

find_package(Threads REQUIRED)

add_library(ws-bus-cpp23 STATIC
  src/bus.cpp
)
add_library(ws::bus ALIAS ws-bus-cpp23)

target_compile_features(ws-bus-cpp23 PUBLIC cxx_std_23)
target_include_directories(ws-bus-cpp23
  PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>
)
target_link_libraries(ws-bus-cpp23
  PUBLIC
    ws-error-cpp23
    Threads::Threads
)

if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
  target_compile_options(ws-bus-cpp23 PRIVATE -Wall -Wextra -Werror)
endif()

if(WS_BUS_BUILD_TESTS)
  include(CTest)
  if(BUILD_TESTING)
    find_package(Catch2 3.7.0 CONFIG REQUIRED)
    include(Catch)

    add_executable(ws-bus-cpp23-tests
      tests/bus_test.cpp
    )
    target_link_libraries(ws-bus-cpp23-tests
      PRIVATE
        ws::bus
        Catch2::Catch2WithMain
    )
    if(CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
      target_compile_options(ws-bus-cpp23-tests PRIVATE -Wall -Wextra -Werror)
    endif()

    catch_discover_tests(ws-bus-cpp23-tests
      DISCOVERY_MODE PRE_TEST
      PROPERTIES
        TIMEOUT ${WS_BUS_DEFAULT_TEST_TIMEOUT}
    )
  endif()
endif()
