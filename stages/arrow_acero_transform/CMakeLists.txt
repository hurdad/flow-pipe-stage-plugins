cmake_minimum_required(VERSION 3.20)

project(stage_arrow_acero_transform LANGUAGES CXX)

# ------------------------------------------------------------
# Dependencies
# ------------------------------------------------------------
find_package(Arrow REQUIRED)
find_package(ArrowAcero REQUIRED)
find_package(flowpipe REQUIRED)
find_package(Protobuf REQUIRED)

# ------------------------------------------------------------
# Proto
# ------------------------------------------------------------
set(PROTO_FILES
        arrow_acero_transform.proto
)

set(PROTOBUF_IMPORT_DIRS
        ${CMAKE_CURRENT_SOURCE_DIR}/../../proto/arrow
)

protobuf_generate_cpp(PROTO_SRCS PROTO_HDRS ${PROTO_FILES})

add_library(stage_arrow_acero_transform_proto STATIC
        ${PROTO_SRCS}
        ${PROTO_HDRS}
)

target_link_libraries(stage_arrow_acero_transform_proto
        PUBLIC protobuf::libprotobuf
        stage_arrow_proto
)

target_include_directories(stage_arrow_acero_transform_proto
        PUBLIC
        ${CMAKE_CURRENT_BINARY_DIR}
)

target_compile_features(stage_arrow_acero_transform_proto
        PUBLIC cxx_std_20
)

# ------------------------------------------------------------
# Stage plugin
# ------------------------------------------------------------
add_library(stage_arrow_acero_transform SHARED
        arrow_acero_transform.cc
)

# Repository root, for util/ (Flow-Pipe headers come from flowpipe::flowpipe_runtime)
target_include_directories(stage_arrow_acero_transform
        PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/../..
)

# ------------------------------------------------------------
# Link against runtime shared library
# ------------------------------------------------------------
target_link_libraries(stage_arrow_acero_transform
        PRIVATE
        stage_arrow_fs
        ArrowAcero::arrow_acero_shared
        ArrowCompute::arrow_compute_shared
        Parquet::parquet_shared
        flowpipe::flowpipe_runtime
        stage_arrow_acero_transform_proto
)

# ------------------------------------------------------------
# C++ standard
# ------------------------------------------------------------
target_compile_features(stage_arrow_acero_transform
        PRIVATE
        cxx_std_20
)

# ------------------------------------------------------------
# Warnings (recommended)
# ------------------------------------------------------------
target_compile_options(stage_arrow_acero_transform
        PRIVATE
        -Wall -Wextra -Wpedantic
)

# ------------------------------------------------------------
# Hide all symbols by default (ABI safety)
# ------------------------------------------------------------
set_target_properties(stage_arrow_acero_transform PROPERTIES
        OUTPUT_NAME stage_arrow_acero_transform
        PREFIX "lib"
        CXX_VISIBILITY_PRESET hidden
        VISIBILITY_INLINES_HIDDEN YES

        # Ensure runtime .so is found relative to plugins dir
        INSTALL_RPATH "$ORIGIN/../${CMAKE_INSTALL_LIBDIR}"
)

# ------------------------------------------------------------
# Install
# ------------------------------------------------------------
install(TARGETS stage_arrow_acero_transform
        LIBRARY DESTINATION ${FLOWPIPE_PLUGIN_INSTALL_DIR}
)
