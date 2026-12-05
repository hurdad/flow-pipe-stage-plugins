# ------------------------------------------------------------
# Non-Arrow stage tests: file, socket, HTTP, OpenCV, Kafka, NATS, Redis.
#
# Each test source #includes one stage .cc (entry points renamed), the way
# tests/file_stage_tests.cc does, and drives the stage class directly.
#
# Hermetic tests always run. Service-backed tests read their endpoint from
# the environment and GTEST_SKIP() when it is unset:
#   FLOWPIPE_TEST_KAFKA_BROKERS   e.g. localhost:9092
#   FLOWPIPE_TEST_NATS_URL        e.g. nats://localhost:4222 (JetStream on)
#   FLOWPIPE_TEST_REDIS_HOST/PORT e.g. localhost / 6379
# ------------------------------------------------------------
include(GoogleTest)

find_package(PkgConfig REQUIRED)
find_package(ZLIB REQUIRED)
find_package(OpenCV REQUIRED COMPONENTS core dnn imgcodecs imgproc)
pkg_check_modules(FPSP_RDKAFKA REQUIRED IMPORTED_TARGET rdkafka)
pkg_check_modules(FPSP_NATS REQUIRED IMPORTED_TARGET libnats)
pkg_check_modules(FPSP_HIREDIS REQUIRED IMPORTED_TARGET hiredis)

# fpsp_stage_test(<name> SOURCES ... LIBS ... [LOCK <resource>]
#                 [TIMEOUT <seconds>] [LABELS <label>...])
#
# One executable per stage; every GoogleTest case becomes its own ctest test
# (so the JUnit report lists them). LOCK serialises tests that share a
# service and inject faults into it (Redis kills client connections).
function(fpsp_stage_test name)
  cmake_parse_arguments(T "" "LOCK;TIMEOUT" "SOURCES;LIBS;LABELS" ${ARGN})
  add_executable(${name} ${T_SOURCES})
  target_include_directories(${name}
          PRIVATE
          ${PROJECT_SOURCE_DIR}
          ${PROJECT_SOURCE_DIR}/util
          ${CMAKE_CURRENT_SOURCE_DIR}
  )
  target_link_libraries(${name}
          PRIVATE
          flowpipe::flowpipe_runtime
          ${GTEST_MAIN_TARGET}
          ${T_LIBS}
  )
  target_compile_features(${name} PRIVATE cxx_std_20)
  if (NOT T_TIMEOUT)
    set(T_TIMEOUT 120)
  endif ()
  set(props SKIP_REGULAR_EXPRESSION "\\[  SKIPPED \\]" TIMEOUT ${T_TIMEOUT})
  if (T_LABELS)
    list(APPEND props LABELS "${T_LABELS}")
  endif ()
  if (T_LOCK)
    list(APPEND props RESOURCE_LOCK ${T_LOCK})
  endif ()
  gtest_discover_tests(${name}
          DISCOVERY_MODE PRE_TEST
          PROPERTIES ${props}
  )
endfunction()

# ---- Hermetic -----------------------------------------------------------
fpsp_stage_test(file_source_io_tests SOURCES file_source_test.cc
        LIBS stage_file_source_proto ZLIB::ZLIB)
fpsp_stage_test(file_sink_io_tests SOURCES file_sink_test.cc
        LIBS stage_file_sink_proto ZLIB::ZLIB)
fpsp_stage_test(tcp_source_tests SOURCES tcp_source_test.cc LIBS stage_tcp_source_proto)
fpsp_stage_test(tcp_sink_tests SOURCES tcp_sink_test.cc LIBS stage_tcp_sink_proto)
fpsp_stage_test(udp_source_tests SOURCES udp_source_test.cc LIBS stage_udp_source_proto)
fpsp_stage_test(udp_sink_tests SOURCES udp_sink_test.cc LIBS stage_udp_sink_proto)
fpsp_stage_test(opencv_resize_letterbox_tests SOURCES opencv_resize_letterbox_test.cc
        LIBS stage_opencv_resize_letterbox_transform_proto ${OpenCV_LIBS})
fpsp_stage_test(opencv_dnn_inference_tests SOURCES opencv_dnn_inference_test.cc
        LIBS stage_opencv_dnn_inference_transform_proto ${OpenCV_LIBS})

# http_sink is only built when libcurlpp is found (stages/http_sink).
if (TARGET stage_http_sink_proto)
  # Not pkg-config: Ubuntu's curlpp.pc lists a relative "include" directory,
  # which CMake rejects on an imported target (stages/http_sink does the same).
  find_library(FPSP_CURLPP_LIBRARY NAMES curlpp REQUIRED)
  set(FPSP_CURLPP_TARGET ${FPSP_CURLPP_LIBRARY})
  find_package(CURL REQUIRED)
  fpsp_stage_test(http_sink_tests SOURCES http_sink_test.cc
          LIBS stage_http_sink_proto ${FPSP_CURLPP_TARGET} CURL::libcurl)
endif ()

# ---- Service-backed (skip without their env var) ------------------------
fpsp_stage_test(kafka_sink_tests SOURCES kafka_sink_test.cc
        LIBS stage_kafka_sink_proto PkgConfig::FPSP_RDKAFKA LOCK kafka)
fpsp_stage_test(kafka_source_tests SOURCES kafka_source_test.cc
        LIBS stage_kafka_source_proto PkgConfig::FPSP_RDKAFKA LOCK kafka)
fpsp_stage_test(nats_sink_tests SOURCES nats_sink_test.cc
        LIBS stage_nats_sink_proto PkgConfig::FPSP_NATS LOCK nats)
fpsp_stage_test(nats_source_tests SOURCES nats_source_test.cc
        LIBS stage_nats_source_proto PkgConfig::FPSP_NATS LOCK nats)
fpsp_stage_test(nats_jetstream_sink_tests SOURCES nats_jetstream_sink_test.cc
        LIBS stage_nats_jetstream_sink_proto PkgConfig::FPSP_NATS LOCK nats)
fpsp_stage_test(nats_jetstream_source_tests SOURCES nats_jetstream_source_test.cc
        LIBS stage_nats_jetstream_source_proto PkgConfig::FPSP_NATS LOCK nats)
fpsp_stage_test(redis_pubsub_sink_tests SOURCES redis_pubsub_sink_test.cc
        LIBS stage_redis_pubsub_sink_proto PkgConfig::FPSP_HIREDIS LOCK redis)
fpsp_stage_test(redis_pubsub_source_tests SOURCES redis_pubsub_source_test.cc
        LIBS stage_redis_pubsub_source_proto PkgConfig::FPSP_HIREDIS LOCK redis)
fpsp_stage_test(redis_stream_sink_tests SOURCES redis_stream_sink_test.cc
        LIBS stage_redis_stream_sink_proto PkgConfig::FPSP_HIREDIS LOCK redis)
fpsp_stage_test(redis_stream_source_tests SOURCES redis_stream_source_test.cc
        LIBS stage_redis_stream_source_proto PkgConfig::FPSP_HIREDIS LOCK redis)

# ---- Private nats-server (skip without the nats-server binary) ----------
# These start their own nats-server (tests/io/nats_server_process.h) on a
# free port so they can stop, restart and freeze it; they need neither
# FLOWPIPE_TEST_NATS_URL nor a lock. The *_outage tests wait out nats.c's
# reconnect limit (about two minutes): `ctest -LE slow` skips them.
fpsp_stage_test(nats_source_reconnect_tests SOURCES nats_source_reconnect_test.cc
        LIBS stage_nats_source_proto PkgConfig::FPSP_NATS)
fpsp_stage_test(nats_sink_reconnect_tests SOURCES nats_sink_reconnect_test.cc
        LIBS stage_nats_sink_proto PkgConfig::FPSP_NATS)
fpsp_stage_test(nats_jetstream_sink_failure_tests SOURCES nats_jetstream_sink_failure_test.cc
        LIBS stage_nats_jetstream_sink_proto PkgConfig::FPSP_NATS)
fpsp_stage_test(nats_source_outage_tests SOURCES nats_source_outage_test.cc
        LIBS stage_nats_source_proto PkgConfig::FPSP_NATS TIMEOUT 400 LABELS slow)
fpsp_stage_test(nats_sink_outage_tests SOURCES nats_sink_outage_test.cc
        LIBS stage_nats_sink_proto PkgConfig::FPSP_NATS TIMEOUT 400 LABELS slow)
