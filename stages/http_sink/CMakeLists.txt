cmake_minimum_required(VERSION 3.20)

project(stage_http_sink LANGUAGES CXX)

# ------------------------------------------------------------
# Dependencies
# ------------------------------------------------------------
find_package(flowpipe REQUIRED)
find_package(Protobuf REQUIRED)
find_package(PkgConfig REQUIRED)
# curlpp's headers call libcurl directly (curl_easy_setopt in inline
# templates), so the plugin must link libcurl itself.
find_package(CURL REQUIRED)
pkg_check_modules(CURLPP QUIET IMPORTED_TARGET libcurlpp)

if (CURLPP_FOUND)
    set(CURLPP_TARGET PkgConfig::CURLPP)
else()
    find_path(CURLPP_INCLUDE_DIR curlpp/Easy.hpp)
    find_library(CURLPP_LIBRARY NAMES curlpp libcurlpp)

    if (CURLPP_INCLUDE_DIR AND CURLPP_LIBRARY)
        add_library(CURLPP::curlpp UNKNOWN IMPORTED)
        set_target_properties(CURLPP::curlpp PROPERTIES
                IMPORTED_LOCATION "${CURLPP_LIBRARY}"
                INTERFACE_INCLUDE_DIRECTORIES "${CURLPP_INCLUDE_DIR}"
        )
        set(CURLPP_TARGET CURLPP::curlpp)
    else()
        message(WARNING "libcurlpp not found; skipping http_sink stage build.")
        return()
    endif()
endif()

# ------------------------------------------------------------
# Proto
# ------------------------------------------------------------
set(PROTO_FILES
        http_sink.proto
)

protobuf_generate_cpp(PROTO_SRCS PROTO_HDRS ${PROTO_FILES})

add_library(stage_http_sink_proto STATIC
        ${PROTO_SRCS}
        ${PROTO_HDRS}
)

target_link_libraries(stage_http_sink_proto
        PUBLIC protobuf::libprotobuf
)

target_include_directories(stage_http_sink_proto
        PUBLIC
        ${CMAKE_CURRENT_BINARY_DIR}
)

target_compile_features(stage_http_sink_proto
        PUBLIC cxx_std_20
)

# ------------------------------------------------------------
# Stage plugin
# ------------------------------------------------------------
add_library(stage_http_sink SHARED
        http_sink.cc
)

# Repository root, for util/ (Flow-Pipe headers come from flowpipe::flowpipe_runtime)
# ------------------------------------------------------------

# ------------------------------------------------------------
# Link against runtime shared library
# ------------------------------------------------------------

target_link_libraries(stage_http_sink
        PRIVATE
        flowpipe::flowpipe_runtime
        stage_http_sink_proto
        ${CURLPP_TARGET}
        CURL::libcurl
)

# ------------------------------------------------------------
# C++ standard
# ------------------------------------------------------------

target_compile_features(stage_http_sink
        PRIVATE
        cxx_std_20
)

# ------------------------------------------------------------
# Warnings (recommended)
# ------------------------------------------------------------

target_compile_options(stage_http_sink
        PRIVATE
        -Wall -Wextra -Wpedantic
)

# ------------------------------------------------------------
# Hide all symbols by default (ABI safety)
# ------------------------------------------------------------

set_target_properties(stage_http_sink PROPERTIES
        OUTPUT_NAME stage_http_sink
        PREFIX "lib"
        CXX_VISIBILITY_PRESET hidden
        VISIBILITY_INLINES_HIDDEN YES
        INSTALL_RPATH "$ORIGIN/../${CMAKE_INSTALL_LIBDIR}"
)

# ------------------------------------------------------------
# Install
# ------------------------------------------------------------

install(TARGETS stage_http_sink
        LIBRARY DESTINATION ${FLOWPIPE_PLUGIN_INSTALL_DIR}
)
