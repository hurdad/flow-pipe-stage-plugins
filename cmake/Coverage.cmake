# Coverage instrumentation (gcov/gcovr), off by default.
#
#   cmake -S . -B build -DFLOWPIPE_STAGE_PLUGINS_ENABLE_COVERAGE=ON -DBUILD_TESTING=ON
#   cmake --build build && ctest --test-dir build
#   gcovr --root . build --filter 'stages/' --filter 'util/' ...
#
# Include it from the top-level CMakeLists.txt right after project():
#
#   include(${CMAKE_CURRENT_SOURCE_DIR}/cmake/Coverage.cmake)
#
# It can also be injected without editing CMakeLists.txt, which is what CI
# does: -DCMAKE_PROJECT_INCLUDE=<repo>/cmake/Coverage.cmake. CMake then
# includes it after every project() call (each stage directory has one), so
# it is guarded to run once, at the top level, before any target exists.
include_guard(GLOBAL)

option(FLOWPIPE_STAGE_PLUGINS_ENABLE_COVERAGE
       "Instrument plugins and tests for gcov line/branch coverage" OFF)

if (FLOWPIPE_STAGE_PLUGINS_ENABLE_COVERAGE)
    if (NOT CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
        message(FATAL_ERROR "Coverage needs GCC or Clang (got ${CMAKE_CXX_COMPILER_ID})")
    endif ()
    message(STATUS "Coverage instrumentation enabled")
    # -O0 so every source line maps to code; atomic counters because the
    # stages and their tests are multi-threaded (librdkafka, nats.c, test
    # helper threads) and racy counter updates under-count.
    add_compile_options(-O0 -g --coverage -fprofile-update=atomic)
    add_link_options(--coverage)
endif ()
