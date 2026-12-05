cmake_minimum_required(VERSION 3.20)

# ------------------------------------------------------------
# Tests
# ------------------------------------------------------------
find_package(GTest QUIET)
if (GTest_FOUND)
    set(GTEST_MAIN_TARGET GTest::gtest_main)
else ()
    include(FetchContent)
    FetchContent_Declare(
            googletest
            URL https://github.com/google/googletest/archive/refs/tags/v1.14.0.zip
            URL_HASH SHA256=1f357c27ca988c3f7c6b4bf68a9395005ac6761f034046e9dde0896e3aba00e4
    )
    FetchContent_MakeAvailable(googletest)
    set(GTEST_MAIN_TARGET gtest_main)
endif ()

# flowpipe_runtime links jemalloc, but only as its own dependency, so in a test
# executable jemalloc comes after libc in symbol lookup order: malloc binds to
# glibc, while libarrow_s3's weak sdallocx binds to jemalloc, which then frees
# glibc memory and crashes inside EnsureS3Initialized. Link jemalloc directly
# (not dropped by --as-needed) so it is the process allocator, as it should be
# in flow_runtime too.
find_library(FLOWPIPE_TEST_JEMALLOC_LIB NAMES jemalloc)
set(FLOWPIPE_TEST_ALLOCATOR)
if (FLOWPIPE_TEST_JEMALLOC_LIB)
    set(FLOWPIPE_TEST_ALLOCATOR ${FLOWPIPE_TEST_JEMALLOC_LIB})
endif ()

add_executable(arrow_stage_tests
        arrow_acero_transform_tests.cc
        arrow_fs_tests.cc
        arrow_schema_proto_tests.cc
        csv_arrow_sink_tests.cc
        csv_arrow_source_tests.cc
        file_stage_tests.cc
        json_arrow_source_tests.cc
        orc_arrow_sink_tests.cc
        orc_arrow_source_tests.cc
        parquet_arrow_sink_tests.cc
        parquet_arrow_source_tests.cc
)
target_include_directories(arrow_stage_tests
        PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/..
)
target_link_libraries(arrow_stage_tests
        PRIVATE
        ${FLOWPIPE_TEST_ALLOCATOR}
        stage_arrow_fs
        ArrowAcero::arrow_acero_shared
        ArrowDataset::arrow_dataset_shared
        ArrowCompute::arrow_compute_shared
        Parquet::parquet_shared
        ZLIB::ZLIB
        flowpipe::flowpipe_runtime
        ${GTEST_MAIN_TARGET}
        stage_arrow_proto
        stage_arrow_acero_transform_proto
        stage_csv_arrow_source_proto
        stage_csv_arrow_sink_proto
        stage_json_arrow_source_proto
        stage_orc_arrow_sink_proto
        stage_orc_arrow_source_proto
        stage_parquet_arrow_source_proto
        stage_parquet_arrow_sink_proto
        stage_file_source_proto
        stage_file_sink_proto
)
target_compile_features(arrow_stage_tests
        PRIVATE
        cxx_std_20
)
# Keep jemalloc (above) although nothing here references it directly.
target_link_options(arrow_stage_tests PRIVATE "LINKER:--no-as-needed")

add_test(NAME arrow_stage_tests COMMAND arrow_stage_tests)

# Every Arrow plugin dlopen()ed into one process, as StageFactory loads them.
# Deliberately not linked against stage_arrow_proto or any stage code: the
# plugins must bring everything they need, as under flow_runtime.
set(ARROW_PLUGIN_TARGETS
        stage_arrow_acero_transform
        stage_csv_arrow_sink
        stage_csv_arrow_source
        stage_json_arrow_source
        stage_orc_arrow_sink
        stage_orc_arrow_source
        stage_parquet_arrow_sink
        stage_parquet_arrow_source
)
set(ARROW_PLUGIN_PATHS)
foreach (plugin IN LISTS ARROW_PLUGIN_TARGETS)
    list(APPEND ARROW_PLUGIN_PATHS "$<TARGET_FILE:${plugin}>")
endforeach ()
add_executable(arrow_plugin_dlopen_test arrow_plugin_dlopen_test.cc)
add_dependencies(arrow_plugin_dlopen_test ${ARROW_PLUGIN_TARGETS})
target_compile_definitions(arrow_plugin_dlopen_test
        PRIVATE ARROW_PLUGIN_PATHS="$<JOIN:${ARROW_PLUGIN_PATHS},:>"
)
target_link_libraries(arrow_plugin_dlopen_test
        PRIVATE
        ${FLOWPIPE_TEST_ALLOCATOR}
        flowpipe::flowpipe_runtime
        ${GTEST_MAIN_TARGET}
        ${CMAKE_DL_LIBS}
)
target_compile_features(arrow_plugin_dlopen_test PRIVATE cxx_std_20)
target_link_options(arrow_plugin_dlopen_test PRIVATE "LINKER:--no-as-needed")
add_test(NAME arrow_plugin_dlopen_test COMMAND arrow_plugin_dlopen_test)

# Non-Arrow stages (file, tcp/udp, http, OpenCV, Kafka, NATS, Redis): one test
# executable per stage, see tests/io/CMakeLists.txt.
add_subdirectory(io)

# The Arrow stages against a live S3 server (SeaweedFS, tests/seaweedfs/).
# Every test skips unless FLOWPIPE_TEST_S3_ENDPOINT, FLOWPIPE_TEST_S3_ACCESS_KEY
# and FLOWPIPE_TEST_S3_SECRET_KEY are set; ctest then reports it as skipped.
add_executable(arrow_s3_integration_tests arrow_s3_integration_tests.cc)
target_include_directories(arrow_s3_integration_tests
        PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/..
)
target_link_libraries(arrow_s3_integration_tests
        PRIVATE
        ${FLOWPIPE_TEST_ALLOCATOR}
        stage_arrow_fs
        ArrowDataset::arrow_dataset_shared
        ArrowCompute::arrow_compute_shared
        Parquet::parquet_shared
        flowpipe::flowpipe_runtime
        ${GTEST_MAIN_TARGET}
        stage_arrow_proto
        stage_csv_arrow_source_proto
        stage_csv_arrow_sink_proto
        stage_json_arrow_source_proto
        stage_orc_arrow_sink_proto
        stage_orc_arrow_source_proto
        stage_parquet_arrow_source_proto
        stage_parquet_arrow_sink_proto
)
target_compile_features(arrow_s3_integration_tests PRIVATE cxx_std_20)
target_link_options(arrow_s3_integration_tests PRIVATE "LINKER:--no-as-needed")
add_test(NAME arrow_s3_integration_tests COMMAND arrow_s3_integration_tests)
set_tests_properties(arrow_s3_integration_tests PROPERTIES
        SKIP_REGULAR_EXPRESSION "\\[  SKIPPED \\] [0-9]+ test"
        ENVIRONMENT "AWS_EC2_METADATA_DISABLED=true"
)

# Every Arrow data type through each Arrow sink/source pair (parquet, orc,
# csv) and json_arrow_source, against the support matrix in
# proto/arrow/README.md. The plugins are dlopen()ed as under flow_runtime and
# each case runs in a forked child, so a crash or hang fails one case only.
add_executable(arrow_types_roundtrip_tests arrow_types_roundtrip_tests.cc)
add_dependencies(arrow_types_roundtrip_tests ${ARROW_PLUGIN_TARGETS})
target_compile_definitions(arrow_types_roundtrip_tests
        PRIVATE ARROW_PLUGIN_PATHS="$<JOIN:${ARROW_PLUGIN_PATHS},:>"
)
target_link_libraries(arrow_types_roundtrip_tests
        PRIVATE
        ${FLOWPIPE_TEST_ALLOCATOR}
        ArrowCompute::arrow_compute_shared
        Arrow::arrow_shared
        flowpipe::flowpipe_runtime
        ${GTEST_MAIN_TARGET}
        ${CMAKE_DL_LIBS}
)
target_compile_features(arrow_types_roundtrip_tests PRIVATE cxx_std_20)
target_link_options(arrow_types_roundtrip_tests PRIVATE "LINKER:--no-as-needed")
include(GoogleTest)
gtest_discover_tests(arrow_types_roundtrip_tests
        DISCOVERY_MODE PRE_TEST
        PROPERTIES TIMEOUT 120
)
