cmake_minimum_required(VERSION 3.20)

project(stage_arrow_proto LANGUAGES CXX)

find_package(Protobuf REQUIRED)

set(PROTO_FILES
        arrow_common.proto
        arrow_schema.proto
        arrow_fs_azure.proto
        arrow_fs_gcs.proto
        arrow_fs_s3.proto
        arrow_fs_hdfs.proto
)

set(PROTOBUF_IMPORT_DIRS
        ${CMAKE_CURRENT_SOURCE_DIR}/..
)

protobuf_generate_cpp(PROTO_SRCS PROTO_HDRS ${PROTO_FILES})

# SHARED, not STATIC: every Arrow plugin links these messages, and libprotobuf
# is shared. A static copy in each plugin registers arrow_common.proto (and the
# fs protos) once per plugin in protobuf's single generated pool, so loading two
# Arrow plugins in one process (csv_arrow_source + parquet_arrow_sink, say)
# aborts with "File already registered". One shared library registers them
# once. Generated code keeps default visibility so the plugins can use it.
#
# It also carries util/arrow_s3.cc, the AWS SDK finalizer: being the one
# library all Arrow plugins share, it finalizes S3 once per process, when the
# last Arrow plugin is unloaded or at exit.
add_library(stage_arrow_proto SHARED
        ${PROTO_SRCS}
        ${PROTO_HDRS}
        ${CMAKE_CURRENT_SOURCE_DIR}/../../util/arrow_s3.cc
)
set_target_properties(stage_arrow_proto PROPERTIES
        CXX_VISIBILITY_PRESET default
        VISIBILITY_INLINES_HIDDEN NO
)

target_link_libraries(stage_arrow_proto
        PUBLIC protobuf::libprotobuf
        PRIVATE stage_arrow_fs
)

# Repository root, for util/arrow.h.
target_include_directories(stage_arrow_proto
        PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/../..
)

target_include_directories(stage_arrow_proto
        PUBLIC
        ${CMAKE_CURRENT_BINARY_DIR}
        ${CMAKE_BINARY_DIR}/proto
)

target_compile_features(stage_arrow_proto
        PUBLIC cxx_std_20
)

install(TARGETS stage_arrow_proto
        LIBRARY DESTINATION ${CMAKE_INSTALL_LIBDIR}
)
