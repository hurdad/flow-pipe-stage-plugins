cmake_minimum_required(VERSION 3.20)
project(flow_pipe_stage_plugins LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
enable_testing()

# ------------------------------------------------------------
# Install layout
# ------------------------------------------------------------
# Defaults match the flow-pipe images (runtime in /opt/flow-pipe); override
# with -DCMAKE_INSTALL_PREFIX=... and -DCMAKE_PREFIX_PATH=... for any other
# Flow-Pipe installation. Plugins go to <prefix>/plugins, shared support
# libraries (stage_arrow_proto) to <prefix>/<libdir>, where the plugins'
# RUNPATH ($ORIGIN/../<libdir>) finds them next to libflowpipe_runtime.
if (CMAKE_INSTALL_PREFIX_INITIALIZED_TO_DEFAULT)
    set(CMAKE_INSTALL_PREFIX "/opt/flow-pipe" CACHE PATH "Install prefix" FORCE)
endif ()
list(APPEND CMAKE_PREFIX_PATH "${CMAKE_INSTALL_PREFIX}")
include(GNUInstallDirs)
set(FLOWPIPE_PLUGIN_INSTALL_DIR "plugins" CACHE STRING
        "Plugin install directory, relative to CMAKE_INSTALL_PREFIX")

# ------------------------------------------------------------
# Dependencies
# ------------------------------------------------------------
find_package(Arrow REQUIRED)
find_package(Parquet REQUIRED)
find_package(ArrowDataset REQUIRED)
find_package(ArrowCompute REQUIRED)
find_package(ArrowAcero REQUIRED)
find_package(flowpipe REQUIRED)
find_package(Protobuf REQUIRED)
message(STATUS "Arrow: using package ${Arrow_VERSION}")

# util/arrow.h always builds the S3 filesystem (GCS, Azure and HDFS follow
# arrow/util/config.h). ArrowOptions.cmake records how Arrow was built: an
# Arrow without S3 would otherwise fail at link time with nothing pointing at
# the cause. Ubuntu universe's libarrow-dev is built this way; use the Apache
# Arrow apt repository (https://arrow.apache.org/install/).
if (DEFINED ARROW_S3 AND NOT ARROW_S3)
    message(FATAL_ERROR
            "The installed Arrow ${Arrow_VERSION} was built with ARROW_S3=OFF; the Arrow "
            "stages need S3. Install libarrow-dev from the Apache Arrow apt repository.")
endif ()

# Arrow 26 moved S3 out of libarrow into libarrow_s3 (package libarrow-s3-dev,
# CMake package ArrowS3). ArrowOptions.cmake still says ARROW_S3=ON, but
# libarrow.so no longer has S3FileSystem or EnsureS3Initialized. Up to 25, S3
# is inside libarrow and FLOWPIPE_ARROW_S3_TARGETS stays empty.
set(FLOWPIPE_ARROW_S3_TARGETS)
find_package(ArrowS3 CONFIG QUIET)
if (TARGET ArrowS3::arrow_s3_shared)
    set(FLOWPIPE_ARROW_S3_TARGETS ArrowS3::arrow_s3_shared)
elseif (TARGET ArrowS3::arrow_s3_static)
    set(FLOWPIPE_ARROW_S3_TARGETS ArrowS3::arrow_s3_static)
elseif (Arrow_VERSION VERSION_GREATER_EQUAL 26.0)
    message(FATAL_ERROR
            "Arrow ${Arrow_VERSION} ships S3 support as a separate library, and it was not "
            "found. Install libarrow-s3-dev from the Apache Arrow apt repository (same "
            "version as libarrow-dev).")
endif ()
if (FLOWPIPE_ARROW_S3_TARGETS)
    message(STATUS "Arrow: S3 from ${FLOWPIPE_ARROW_S3_TARGETS}")
endif ()

# Everything that includes util/arrow.h links this: libarrow plus, on Arrow
# 26+, libarrow_s3.
add_library(stage_arrow_fs INTERFACE)
target_link_libraries(stage_arrow_fs INTERFACE Arrow::arrow_shared ${FLOWPIPE_ARROW_S3_TARGETS})

# Plugins are dlopen()ed: an unresolved symbol would otherwise only surface
# when the runtime loads the stage. Fail at link time instead. Turn it off for
# sanitizer builds, whose runtimes leave symbols undefined in shared objects.
option(FLOWPIPE_PLUGINS_NO_UNDEFINED "Link plugins with -Wl,--no-undefined" ON)
if (FLOWPIPE_PLUGINS_NO_UNDEFINED)
    string(APPEND CMAKE_SHARED_LINKER_FLAGS " -Wl,--no-undefined")
endif ()

# ------------------------------------------------------------
# Formatting
# ------------------------------------------------------------
find_program(CLANG_FORMAT_EXE NAMES clang-format)
if (CLANG_FORMAT_EXE)
    file(GLOB_RECURSE CLANG_FORMAT_FILES
            CONFIGURE_DEPENDS
            ${CMAKE_CURRENT_SOURCE_DIR}/stages/*.h
            ${CMAKE_CURRENT_SOURCE_DIR}/stages/*.hpp
            ${CMAKE_CURRENT_SOURCE_DIR}/stages/*.cc
            ${CMAKE_CURRENT_SOURCE_DIR}/stages/*.cpp
            ${CMAKE_CURRENT_SOURCE_DIR}/util/*.h
            ${CMAKE_CURRENT_SOURCE_DIR}/util/*.hpp
            ${CMAKE_CURRENT_SOURCE_DIR}/util/*.cc
            ${CMAKE_CURRENT_SOURCE_DIR}/util/*.cpp
            ${CMAKE_CURRENT_SOURCE_DIR}/tests/*.h
            ${CMAKE_CURRENT_SOURCE_DIR}/tests/*.hpp
            ${CMAKE_CURRENT_SOURCE_DIR}/tests/*.cc
            ${CMAKE_CURRENT_SOURCE_DIR}/tests/*.cpp
    )
    add_custom_target(format
            COMMAND ${CLANG_FORMAT_EXE} -i --style=file ${CLANG_FORMAT_FILES}
            WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
            COMMENT "Running clang-format on source files"
            VERBATIM
    )
else ()
    message(STATUS "clang-format not found; format target will be unavailable.")
endif ()

# Build all plugin stages
add_subdirectory(proto/arrow)
add_subdirectory(stages/arrow_acero_transform)
add_subdirectory(stages/kafka_sink)
add_subdirectory(stages/kafka_source)
add_subdirectory(stages/csv_arrow_sink)
add_subdirectory(stages/csv_arrow_source)
add_subdirectory(stages/parquet_arrow_sink)
add_subdirectory(stages/parquet_arrow_source)
add_subdirectory(stages/orc_arrow_sink)
add_subdirectory(stages/orc_arrow_source)
add_subdirectory(stages/json_arrow_source)
add_subdirectory(stages/file_sink)
add_subdirectory(stages/file_source)
add_subdirectory(stages/opencv_dnn_inference_transform)
add_subdirectory(stages/opencv_resize_letterbox_transform)
add_subdirectory(stages/redis_pubsub_sink)
add_subdirectory(stages/redis_pubsub_source)
add_subdirectory(stages/redis_stream_sink)
add_subdirectory(stages/redis_stream_source)
add_subdirectory(stages/udp_sink)
add_subdirectory(stages/udp_source)
add_subdirectory(stages/tcp_sink)
add_subdirectory(stages/tcp_source)
add_subdirectory(stages/http_sink)
add_subdirectory(stages/nats_sink)
add_subdirectory(stages/nats_source)
add_subdirectory(stages/nats_jetstream_sink)
add_subdirectory(stages/nats_jetstream_source)

if (BUILD_TESTING)
    add_subdirectory(tests)
endif ()
