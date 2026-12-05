cmake_minimum_required(VERSION 3.20)

project(stage_udp_sink LANGUAGES CXX)

# ------------------------------------------------------------
# Dependencies
# ------------------------------------------------------------
find_package(flowpipe REQUIRED)
find_package(Protobuf REQUIRED)

# ------------------------------------------------------------
# Proto
# ------------------------------------------------------------
set(PROTO_FILES
        udp_sink.proto
)

protobuf_generate_cpp(PROTO_SRCS PROTO_HDRS ${PROTO_FILES})

add_library(stage_udp_sink_proto STATIC
        ${PROTO_SRCS}
        ${PROTO_HDRS}
)

target_link_libraries(stage_udp_sink_proto
        PUBLIC protobuf::libprotobuf
)

target_include_directories(stage_udp_sink_proto
        PUBLIC
        ${CMAKE_CURRENT_BINARY_DIR}
)

target_compile_features(stage_udp_sink_proto
        PUBLIC cxx_std_20
)

# ------------------------------------------------------------
# Stage plugin
# ------------------------------------------------------------
add_library(stage_udp_sink SHARED
        udp_sink.cc
)

# Repository root, for util/ (Flow-Pipe headers come from flowpipe::flowpipe_runtime)
# ------------------------------------------------------------

# ------------------------------------------------------------
# Link against runtime shared library
# ------------------------------------------------------------

target_link_libraries(stage_udp_sink
        PRIVATE
        flowpipe::flowpipe_runtime
        stage_udp_sink_proto
)

# ------------------------------------------------------------
# C++ standard
# ------------------------------------------------------------

target_compile_features(stage_udp_sink
        PRIVATE
        cxx_std_20
)

# ------------------------------------------------------------
# Warnings (recommended)
# ------------------------------------------------------------

target_compile_options(stage_udp_sink
        PRIVATE
        -Wall -Wextra -Wpedantic
)

# ------------------------------------------------------------
# Hide all symbols by default (ABI safety)
# ------------------------------------------------------------

set_target_properties(stage_udp_sink PROPERTIES
        OUTPUT_NAME stage_udp_sink
        PREFIX "lib"
        CXX_VISIBILITY_PRESET hidden
        VISIBILITY_INLINES_HIDDEN YES
        INSTALL_RPATH "$ORIGIN/../${CMAKE_INSTALL_LIBDIR}"
)

# ------------------------------------------------------------
# Install
# ------------------------------------------------------------

install(TARGETS stage_udp_sink
        LIBRARY DESTINATION ${FLOWPIPE_PLUGIN_INSTALL_DIR}
)
