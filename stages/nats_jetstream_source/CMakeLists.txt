cmake_minimum_required(VERSION 3.20)

project(stage_nats_jetstream_source LANGUAGES CXX)

# ------------------------------------------------------------
# Dependencies
# ------------------------------------------------------------
find_package(flowpipe REQUIRED)
find_package(Protobuf REQUIRED)
find_package(PkgConfig REQUIRED)
pkg_check_modules(NATS REQUIRED libnats)

# ------------------------------------------------------------
# Proto
# ------------------------------------------------------------
set(PROTO_FILES
        nats_jetstream_source.proto
)

protobuf_generate_cpp(PROTO_SRCS PROTO_HDRS ${PROTO_FILES})

add_library(stage_nats_jetstream_source_proto STATIC
        ${PROTO_SRCS}
        ${PROTO_HDRS}
)

target_link_libraries(stage_nats_jetstream_source_proto
        PUBLIC protobuf::libprotobuf
)

target_include_directories(stage_nats_jetstream_source_proto
        PUBLIC
        ${CMAKE_CURRENT_BINARY_DIR}
)

target_compile_features(stage_nats_jetstream_source_proto
        PUBLIC cxx_std_20
)

# ------------------------------------------------------------
# Stage plugin
# ------------------------------------------------------------
add_library(stage_nats_jetstream_source SHARED
        nats_jetstream_source.cc
)

# ------------------------------------------------------------
# Link against runtime shared library
# ------------------------------------------------------------
target_link_libraries(stage_nats_jetstream_source
        PRIVATE
        flowpipe::flowpipe_runtime
        stage_nats_jetstream_source_proto
        ${NATS_LIBRARIES}
)

target_include_directories(stage_nats_jetstream_source
        PRIVATE
        ${NATS_INCLUDE_DIRS}
)

# ------------------------------------------------------------
# C++ standard
# ------------------------------------------------------------
target_compile_features(stage_nats_jetstream_source
        PRIVATE
        cxx_std_20
)

# ------------------------------------------------------------
# Warnings (recommended)
# ------------------------------------------------------------
target_compile_options(stage_nats_jetstream_source
        PRIVATE
        -Wall -Wextra -Wpedantic
)

# ------------------------------------------------------------
# Hide all symbols by default (ABI safety)
# ------------------------------------------------------------
set_target_properties(stage_nats_jetstream_source PROPERTIES
        OUTPUT_NAME stage_nats_jetstream_source
        PREFIX "lib"
        CXX_VISIBILITY_PRESET hidden
        VISIBILITY_INLINES_HIDDEN YES

        # Ensure runtime .so is found relative to plugins dir
        INSTALL_RPATH "$ORIGIN/../${CMAKE_INSTALL_LIBDIR}"
)

# ------------------------------------------------------------
# Install
# ------------------------------------------------------------
install(TARGETS stage_nats_jetstream_source
        LIBRARY DESTINATION ${FLOWPIPE_PLUGIN_INSTALL_DIR}
)
