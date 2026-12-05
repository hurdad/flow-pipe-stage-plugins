#pragma once

// Filesystem selection and option conversion for the Arrow stages, ported
// from payload-manager's internal/storage/common/arrow_utils.cpp. Each
// ToArrow*Options() starts from Arrow's own defaults and overrides only the
// fields the configuration sets (see proto/arrow/README.md).
//
// S3 is required. GCS, Azure and HDFS follow how the installed Arrow was
// built (ARROW_GCS / ARROW_AZURE / ARROW_HDFS in arrow/util/config.h); a
// backend Arrow lacks answers NotImplemented instead of failing to compile.

#include <arrow/filesystem/filesystem.h>
#include <arrow/filesystem/localfs.h>
#include <arrow/filesystem/s3fs.h>
#include <arrow/result.h>
#include <arrow/type.h>
#include <arrow/util/compression.h>
#include <arrow/util/config.h>
#include <arrow/util/key_value_metadata.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#ifdef ARROW_AZURE
#include <arrow/filesystem/azurefs.h>
#endif
#ifdef ARROW_GCS
#include <arrow/filesystem/gcsfs.h>
#endif
#ifdef ARROW_HDFS
#include <arrow/filesystem/hdfs.h>
#endif

#include "arrow/arrow_common.pb.h"  // generated from arrow_common.proto
#include "arrow/arrow_schema.pb.h"  // generated from arrow_schema.proto

namespace flowpipe_arrow = flowpipe::v1::arrow;

namespace flowpipe_arrow_internal {

inline std::shared_ptr<const arrow::KeyValueMetadata> ToKeyValueMetadata(
    const google::protobuf::Map<std::string, std::string>& proto_map) {
  std::vector<std::string> keys;
  std::vector<std::string> values;
  keys.reserve(static_cast<size_t>(proto_map.size()));
  values.reserve(static_cast<size_t>(proto_map.size()));
  for (const auto& [key, value] : proto_map) {
    keys.push_back(key);
    values.push_back(value);
  }
  if (keys.empty()) {
    return {};
  }
  return std::static_pointer_cast<const arrow::KeyValueMetadata>(
      arrow::KeyValueMetadata::Make(std::move(keys), std::move(values)));
}

/// EnsureS3Initialized(), plus FinalizeS3() when the Arrow plugins are
/// unloaded (or at exit) if this call is what initialised S3. Defined in
/// util/arrow_s3.cc, inside libstage_arrow_proto, so there is one finalizer per
/// process however many Arrow plugins are loaded.
__attribute__((visibility("default"))) arrow::Status EnsureS3InitializedWithFinalizer();

}  // namespace flowpipe_arrow_internal

/// The arrow::fs::S3Options a configuration describes. Starts from Arrow's
/// defaults and overrides only the fields that are set; rejects settings that
/// cannot work (EXPLICIT credentials without both keys, keys with another
/// credentials kind, a bad scheme, a malformed SSE-C key).
inline arrow::Result<arrow::fs::S3Options> ToArrowS3Options(
    const flowpipe_arrow::fs::s3::S3Options& proto) {
  namespace s3 = flowpipe_arrow::fs::s3;
  // S3Options' constructor DCHECKs IsS3Initialized(), and the credentials
  // provider must be set via Configure*Credentials(): assigning
  // credentials_kind alone leaves it null and crashes on the first signed
  // request.
  ARROW_RETURN_NOT_OK(flowpipe_arrow_internal::EnsureS3InitializedWithFinalizer());

  arrow::fs::S3Options options;

  const bool has_keys =
      !proto.access_key().empty() || !proto.secret_key().empty() || !proto.session_token().empty();
  const auto kind = proto.has_credentials_kind() ? proto.credentials_kind()
                                                 : (has_keys ? s3::S3_CREDENTIALS_KIND_EXPLICIT
                                                             : s3::S3_CREDENTIALS_KIND_DEFAULT);
  if (has_keys && kind != s3::S3_CREDENTIALS_KIND_EXPLICIT) {
    return arrow::Status::Invalid(
        "s3: access_key/secret_key/session_token are only used with "
        "S3_CREDENTIALS_KIND_EXPLICIT, but credentials_kind is ",
        s3::S3CredentialsKind_Name(kind));
  }
  switch (kind) {
    case s3::S3_CREDENTIALS_KIND_ANONYMOUS:
      options.ConfigureAnonymousCredentials();
      break;
    case s3::S3_CREDENTIALS_KIND_EXPLICIT:
      if (proto.access_key().empty() || proto.secret_key().empty()) {
        return arrow::Status::Invalid(
            "s3: S3_CREDENTIALS_KIND_EXPLICIT needs both access_key and secret_key");
      }
      options.ConfigureAccessKey(proto.access_key(), proto.secret_key(), proto.session_token());
      break;
    case s3::S3_CREDENTIALS_KIND_ROLE:
      if (proto.role_arn().empty()) {
        return arrow::Status::Invalid("s3: S3_CREDENTIALS_KIND_ROLE needs role_arn");
      }
      options.ConfigureAssumeRoleCredentials(
          proto.role_arn(), proto.session_name(), proto.external_id(),
          proto.has_load_frequency() ? proto.load_frequency() : options.load_frequency);
      break;
    case s3::S3_CREDENTIALS_KIND_WEB_IDENTITY:
      options.ConfigureAssumeRoleWithWebIdentityCredentials();
      break;
    case s3::S3_CREDENTIALS_KIND_DEFAULT:
      options.ConfigureDefaultCredentials();
      break;
    default:
      return arrow::Status::Invalid("s3: unknown credentials_kind ", static_cast<int>(kind));
  }

  if (proto.has_smart_defaults()) {
    options.smart_defaults = proto.smart_defaults();
  }
  options.region = proto.region();
  if (proto.has_connect_timeout()) {
    options.connect_timeout = proto.connect_timeout();
  }
  if (proto.has_request_timeout()) {
    options.request_timeout = proto.request_timeout();
  }
  options.endpoint_override = proto.endpoint_override();
  if (proto.has_scheme()) {
    if (proto.scheme() != "http" && proto.scheme() != "https") {
      return arrow::Status::Invalid("s3: scheme must be \"http\" or \"https\", got \"",
                                    proto.scheme(), "\"");
    }
    options.scheme = proto.scheme();
  }
  options.role_arn = proto.role_arn();
  options.session_name = proto.session_name();
  options.external_id = proto.external_id();
  if (proto.has_load_frequency()) {
    options.load_frequency = proto.load_frequency();
  }
  if (proto.has_proxy_options()) {
    const auto& p = proto.proxy_options();
    options.proxy_options.scheme = p.scheme();
    options.proxy_options.host = p.host();
    options.proxy_options.username = p.username();
    options.proxy_options.password = p.password();
    if (p.has_port()) {
      options.proxy_options.port = p.port();
    }
  }
  options.force_virtual_addressing = proto.force_virtual_addressing();
  if (proto.has_background_writes()) {
    options.background_writes = proto.background_writes();
  }
  options.allow_bucket_creation = proto.allow_bucket_creation();
  options.allow_bucket_deletion = proto.allow_bucket_deletion();
  options.check_directory_existence_before_creation =
      proto.check_directory_existence_before_creation();
  options.allow_delayed_open = proto.allow_delayed_open();
  options.default_metadata = flowpipe_arrow_internal::ToKeyValueMetadata(proto.default_metadata());
  if (!proto.sse_customer_key().empty() && proto.sse_customer_key().size() != 32) {
    return arrow::Status::Invalid("s3: sse_customer_key must be the raw 32-byte AES-256 key, got ",
                                  proto.sse_customer_key().size(), " bytes");
  }
  options.sse_customer_key = proto.sse_customer_key();
  options.tls_ca_file_path = proto.tls_ca_file_path();
  options.tls_ca_dir_path = proto.tls_ca_dir_path();
  if (proto.has_tls_verify_certificates()) {
    options.tls_verify_certificates = proto.tls_verify_certificates();
  }
  if (proto.has_retry_max_attempts()) {
    if (proto.retry_max_attempts() < 1) {
      return arrow::Status::Invalid("s3: retry_max_attempts must be at least 1");
    }
    options.retry_strategy =
        arrow::fs::S3RetryStrategy::GetAwsStandardRetryStrategy(proto.retry_max_attempts());
  }
  return options;
}

#ifdef ARROW_AZURE
/// The arrow::fs::AzureOptions a configuration describes; Arrow's defaults
/// stand unless the configuration sets a field.
inline arrow::Result<arrow::fs::AzureOptions> ToArrowAzureOptions(
    const flowpipe_arrow::fs::azure::AzureOptions& proto) {
  namespace azure = flowpipe_arrow::fs::azure;
  arrow::fs::AzureOptions options;
  options.account_name = proto.account_name();
  if (proto.has_blob_storage_authority()) {
    options.blob_storage_authority = proto.blob_storage_authority();
  }
  if (proto.has_dfs_storage_authority()) {
    options.dfs_storage_authority = proto.dfs_storage_authority();
  }
  if (proto.has_blob_storage_scheme()) {
    options.blob_storage_scheme = proto.blob_storage_scheme();
  }
  if (proto.has_dfs_storage_scheme()) {
    options.dfs_storage_scheme = proto.dfs_storage_scheme();
  }
  options.default_metadata = flowpipe_arrow_internal::ToKeyValueMetadata(proto.default_metadata());
  if (proto.has_background_writes()) {
    options.background_writes = proto.background_writes();
  }

  const auto& c = proto.credentials();
  switch (c.kind()) {
    case azure::AZURE_CREDENTIAL_KIND_DEFAULT:
      ARROW_RETURN_NOT_OK(options.ConfigureDefaultCredential());
      break;
    case azure::AZURE_CREDENTIAL_KIND_ANONYMOUS:
      ARROW_RETURN_NOT_OK(options.ConfigureAnonymousCredential());
      break;
    case azure::AZURE_CREDENTIAL_KIND_STORAGE_SHARED_KEY:
      ARROW_RETURN_NOT_OK(options.ConfigureAccountKeyCredential(c.storage_shared_key()));
      break;
    case azure::AZURE_CREDENTIAL_KIND_SAS_TOKEN:
      ARROW_RETURN_NOT_OK(options.ConfigureSASCredential(c.sas_token()));
      break;
    case azure::AZURE_CREDENTIAL_KIND_CLIENT_SECRET:
      ARROW_RETURN_NOT_OK(
          options.ConfigureClientSecretCredential(c.tenant_id(), c.client_id(), c.client_secret()));
      break;
    case azure::AZURE_CREDENTIAL_KIND_MANAGED_IDENTITY:
      ARROW_RETURN_NOT_OK(options.ConfigureManagedIdentityCredential(c.client_id()));
      break;
    case azure::AZURE_CREDENTIAL_KIND_CLI:
      ARROW_RETURN_NOT_OK(options.ConfigureCLICredential());
      break;
    case azure::AZURE_CREDENTIAL_KIND_WORKLOAD_IDENTITY:
      ARROW_RETURN_NOT_OK(options.ConfigureWorkloadIdentityCredential());
      break;
    case azure::AZURE_CREDENTIAL_KIND_ENVIRONMENT:
      ARROW_RETURN_NOT_OK(options.ConfigureEnvironmentCredential());
      break;
    default:
      return arrow::Status::Invalid("azure: unsupported credential kind ",
                                    static_cast<int>(c.kind()));
  }
  return options;
}
#endif

#ifdef ARROW_HDFS
/// The arrow::fs::HdfsOptions a configuration describes. Arrow 23+ keeps the
/// connection settings private behind Configure*().
inline arrow::Result<arrow::fs::HdfsOptions> ToArrowHdfsOptions(
    const flowpipe_arrow::fs::hdfs::HdfsOptions& proto) {
  arrow::fs::HdfsOptions options;
  if (proto.port() < 0 || proto.port() > 65535) {
    return arrow::Status::Invalid("hdfs: port must be 0-65535, got ", proto.port());
  }
  options.ConfigureEndPoint(proto.host(), proto.port());
  if (!proto.user().empty()) {
    options.ConfigureUser(proto.user());
  }
  if (!proto.kerb_ticket().empty()) {
    options.ConfigureKerberosTicketCachePath(proto.kerb_ticket());
  }
  for (const auto& [key, value] : proto.extra_conf()) {
    options.ConfigureExtraConf(key, value);
  }
  if (proto.buffer_size() < 0) {
    return arrow::Status::Invalid("hdfs: buffer_size must not be negative");
  }
  options.ConfigureBufferSize(proto.buffer_size());
  if (proto.has_replication()) {
    // HdfsOptions::replication is int16_t; reject rather than narrow.
    if (proto.replication() < 1 || proto.replication() > 32767) {
      return arrow::Status::Invalid("hdfs: replication must be 1-32767, got ", proto.replication());
    }
    options.ConfigureReplication(static_cast<int16_t>(proto.replication()));
  }
  if (proto.default_block_size() < 0) {
    return arrow::Status::Invalid("hdfs: default_block_size must not be negative");
  }
  options.ConfigureBlockSize(proto.default_block_size());
  return options;
}
#endif

#ifdef ARROW_GCS
/// The arrow::fs::GcsOptions a configuration describes. Credentials pick the
/// GcsOptions factory (anonymous, service-account JSON, access token, else
/// Google default credentials); target_service_account wraps them in an
/// impersonation.
inline arrow::Result<arrow::fs::GcsOptions> ToArrowGcsOptions(
    const flowpipe_arrow::fs::gcs::GcsOptions& proto) {
  const auto& proto_credentials = proto.credentials();
  const auto to_time_point = [](const google::protobuf::Timestamp& timestamp) {
    return std::chrono::system_clock::from_time_t(timestamp.seconds()) +
           std::chrono::nanoseconds(timestamp.nanos());
  };

  arrow::fs::GcsOptions options = arrow::fs::GcsOptions::Defaults();
  if (proto_credentials.anonymous()) {
    options = arrow::fs::GcsOptions::Anonymous();
  } else if (!proto_credentials.json_credentials().empty()) {
    options =
        arrow::fs::GcsOptions::FromServiceAccountCredentials(proto_credentials.json_credentials());
  } else if (!proto_credentials.access_token().empty()) {
    auto expiration = std::chrono::system_clock::time_point{};
    if (proto_credentials.expiration().seconds() != 0 ||
        proto_credentials.expiration().nanos() != 0) {
      expiration = to_time_point(proto_credentials.expiration());
    }
    options = arrow::fs::GcsOptions::FromAccessToken(proto_credentials.access_token(), expiration);
  }
  if (!proto_credentials.target_service_account().empty()) {
    options = arrow::fs::GcsOptions::FromImpersonatedServiceAccount(
        options.credentials, proto_credentials.target_service_account());
  }

  options.endpoint_override = proto.endpoint_override();
  options.scheme = proto.scheme();
  options.default_bucket_location = proto.default_bucket_location();
  if (proto.has_retry_limit_seconds()) {
    options.retry_limit_seconds = proto.retry_limit_seconds();
  }
  options.default_metadata = flowpipe_arrow_internal::ToKeyValueMetadata(proto.default_metadata());
  if (proto.has_project_id()) {
    options.project_id = proto.project_id();
  }
  return options;
}
#endif

inline arrow::Result<std::pair<std::shared_ptr<arrow::fs::FileSystem>, std::string>>
ResolveFileSystem(const std::string& path, flowpipe_arrow::common::FileSystem filesystem,
                  const flowpipe_arrow::common::FileSystemOptions& filesystem_options) {
  std::string resolved_path = path;

  [[maybe_unused]] auto resolve_uri_path = [&resolved_path]() -> arrow::Status {
    ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::FileSystemFromUri(resolved_path, &resolved_path));
    return arrow::Status::OK();
  };

  if (filesystem == flowpipe_arrow::common::FILE_SYSTEM_LOCAL) {
    return std::make_pair(std::make_shared<arrow::fs::LocalFileSystem>(), resolved_path);
  }

  switch (filesystem_options.options_case()) {
    case flowpipe_arrow::common::FileSystemOptions::kS3: {
      ARROW_ASSIGN_OR_RAISE(auto options, ToArrowS3Options(filesystem_options.s3()));

      // Strip the s3:// prefix by hand rather than through FileSystemFromUri,
      // which would build a throwaway S3FileSystem against the default AWS
      // endpoint (not endpoint_override) just to parse the path.
      constexpr std::string_view kS3Scheme = "s3://";
      if (resolved_path.size() > kS3Scheme.size() &&
          resolved_path.compare(0, kS3Scheme.size(), kS3Scheme) == 0) {
        resolved_path = resolved_path.substr(kS3Scheme.size());
      }
      ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::S3FileSystem::Make(options));
      return std::make_pair(std::shared_ptr<arrow::fs::FileSystem>(std::move(fs)), resolved_path);
    }
    case flowpipe_arrow::common::FileSystemOptions::kGcs: {
#ifdef ARROW_GCS
      ARROW_ASSIGN_OR_RAISE(auto options, ToArrowGcsOptions(filesystem_options.gcs()));
      ARROW_RETURN_NOT_OK(resolve_uri_path());
      ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::GcsFileSystem::Make(options));
      return std::make_pair(std::shared_ptr<arrow::fs::FileSystem>(std::move(fs)), resolved_path);
#else
      return arrow::Status::NotImplemented("the installed Arrow was built without GCS support");
#endif
    }
    case flowpipe_arrow::common::FileSystemOptions::kAzure: {
#ifdef ARROW_AZURE
      ARROW_ASSIGN_OR_RAISE(auto options, ToArrowAzureOptions(filesystem_options.azure()));
      ARROW_RETURN_NOT_OK(resolve_uri_path());
      ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::AzureFileSystem::Make(options));
      return std::make_pair(std::shared_ptr<arrow::fs::FileSystem>(std::move(fs)), resolved_path);
#else
      return arrow::Status::NotImplemented("the installed Arrow was built without Azure support");
#endif
    }
    case flowpipe_arrow::common::FileSystemOptions::kHdfs: {
#ifdef ARROW_HDFS
      ARROW_ASSIGN_OR_RAISE(auto options, ToArrowHdfsOptions(filesystem_options.hdfs()));
      ARROW_RETURN_NOT_OK(resolve_uri_path());
      ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::HadoopFileSystem::Make(options));
      return std::make_pair(std::shared_ptr<arrow::fs::FileSystem>(std::move(fs)), resolved_path);
#else
      return arrow::Status::NotImplemented("the installed Arrow was built without HDFS support");
#endif
    }
    case flowpipe_arrow::common::FileSystemOptions::OPTIONS_NOT_SET:
      break;
  }

  switch (filesystem) {
    case flowpipe_arrow::common::FILE_SYSTEM_LOCAL:
      return std::make_pair(std::make_shared<arrow::fs::LocalFileSystem>(), resolved_path);
    case flowpipe_arrow::common::FILE_SYSTEM_S3:
    case flowpipe_arrow::common::FILE_SYSTEM_GCS:
    case flowpipe_arrow::common::FILE_SYSTEM_HDFS:
    case flowpipe_arrow::common::FILE_SYSTEM_AZURE: {
      ARROW_ASSIGN_OR_RAISE(auto fs, arrow::fs::FileSystemFromUri(resolved_path, &resolved_path));
      return std::make_pair(std::move(fs), resolved_path);
    }
    case flowpipe_arrow::common::FILE_SYSTEM_AUTO:
    default: {
      ARROW_ASSIGN_OR_RAISE(auto fs,
                            arrow::fs::FileSystemFromUriOrPath(resolved_path, &resolved_path));
      return std::make_pair(std::move(fs), resolved_path);
    }
  }
}

inline arrow::Result<std::pair<std::shared_ptr<arrow::fs::FileSystem>, std::string>>
ResolveFileSystem(const std::string& path, const flowpipe_arrow::common::Common& common) {
  return ResolveFileSystem(path, common.filesystem(), common.filesystem_options());
}

inline arrow::Result<arrow::Compression::type> ResolveCompression(
    const std::string& path, flowpipe_arrow::common::Compression compression) {
  switch (compression) {
    case flowpipe_arrow::common::COMPRESSION_UNCOMPRESSED:
      return arrow::Compression::UNCOMPRESSED;

    case flowpipe_arrow::common::COMPRESSION_SNAPPY:
      return arrow::Compression::SNAPPY;

    case flowpipe_arrow::common::COMPRESSION_GZIP:
      return arrow::Compression::GZIP;

    case flowpipe_arrow::common::COMPRESSION_BROTLI:
      return arrow::Compression::BROTLI;

    case flowpipe_arrow::common::COMPRESSION_ZSTD:
      return arrow::Compression::ZSTD;

    case flowpipe_arrow::common::COMPRESSION_LZ4:
      return arrow::Compression::LZ4;

    case flowpipe_arrow::common::COMPRESSION_LZ4_FRAME:
      return arrow::Compression::LZ4_FRAME;

    case flowpipe_arrow::common::COMPRESSION_LZO:
      return arrow::Compression::LZO;

    case flowpipe_arrow::common::COMPRESSION_BZ2:
      return arrow::Compression::BZ2;

    case flowpipe_arrow::common::COMPRESSION_AUTO:
    default: {
      // Pick the codec from the file extension, in each codec's standard
      // file format. (This used to hand the whole path to
      // Codec::GetCompressionType, which parses codec names such as "gzip",
      // so AUTO never detected anything.)
      const auto dot = path.find_last_of('.');
      const auto slash = path.find_last_of('/');
      if (dot == std::string::npos || (slash != std::string::npos && dot < slash)) {
        return arrow::Compression::UNCOMPRESSED;
      }
      const std::string_view ext = std::string_view(path).substr(dot + 1);
      if (ext == "gz") {
        return arrow::Compression::GZIP;
      }
      if (ext == "zst") {
        return arrow::Compression::ZSTD;
      }
      if (ext == "bz2") {
        return arrow::Compression::BZ2;
      }
      if (ext == "br") {
        return arrow::Compression::BROTLI;
      }
      if (ext == "lz4") {
        return arrow::Compression::LZ4_FRAME;
      }
      return arrow::Compression::UNCOMPRESSED;
    }
  }
}

inline arrow::Result<arrow::TimeUnit::type> ConvertTimeUnit(
    flowpipe_arrow::schema::ColumnType::TimeUnit unit) {
  switch (unit) {
    case flowpipe_arrow::schema::ColumnType::TIME_UNIT_SECOND:
      return arrow::TimeUnit::SECOND;
    case flowpipe_arrow::schema::ColumnType::TIME_UNIT_MILLI:
      return arrow::TimeUnit::MILLI;
    case flowpipe_arrow::schema::ColumnType::TIME_UNIT_MICRO:
      return arrow::TimeUnit::MICRO;
    case flowpipe_arrow::schema::ColumnType::TIME_UNIT_NANO:
      return arrow::TimeUnit::NANO;
    case flowpipe_arrow::schema::ColumnType::TIME_UNIT_UNSPECIFIED:
    default:
      return arrow::Status::Invalid("Time unit must be specified");
  }
}

inline arrow::Result<flowpipe_arrow::schema::ColumnType::TimeUnit> ConvertTimeUnitFromArrow(
    arrow::TimeUnit::type unit) {
  switch (unit) {
    case arrow::TimeUnit::SECOND:
      return flowpipe_arrow::schema::ColumnType::TIME_UNIT_SECOND;
    case arrow::TimeUnit::MILLI:
      return flowpipe_arrow::schema::ColumnType::TIME_UNIT_MILLI;
    case arrow::TimeUnit::MICRO:
      return flowpipe_arrow::schema::ColumnType::TIME_UNIT_MICRO;
    case arrow::TimeUnit::NANO:
      return flowpipe_arrow::schema::ColumnType::TIME_UNIT_NANO;
    default:
      return arrow::Status::Invalid("Unsupported time unit");
  }
}

inline arrow::Result<std::shared_ptr<arrow::DataType>> ConvertColumnType(
    const flowpipe_arrow::schema::ColumnType& column_type) {
  switch (column_type.type()) {
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_NULL:
      return arrow::null();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_BOOL:
      return arrow::boolean();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_INT8:
      return arrow::int8();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_INT16:
      return arrow::int16();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_INT32:
      return arrow::int32();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_INT64:
      return arrow::int64();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_UINT8:
      return arrow::uint8();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_UINT16:
      return arrow::uint16();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_UINT32:
      return arrow::uint32();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_UINT64:
      return arrow::uint64();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_FLOAT16:
      return arrow::float16();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_FLOAT32:
      return arrow::float32();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_FLOAT64:
      return arrow::float64();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_STRING:
      return arrow::utf8();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_LARGE_STRING:
      return arrow::large_utf8();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_BINARY:
      return arrow::binary();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_LARGE_BINARY:
      return arrow::large_binary();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_DATE32:
      return arrow::date32();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_DATE64:
      return arrow::date64();
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_TIMESTAMP: {
      ARROW_ASSIGN_OR_RAISE(auto time_unit, ConvertTimeUnit(column_type.time_unit()));
      return arrow::timestamp(time_unit);
    }
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_TIME32: {
      ARROW_ASSIGN_OR_RAISE(auto time_unit, ConvertTimeUnit(column_type.time_unit()));
      if (time_unit != arrow::TimeUnit::SECOND && time_unit != arrow::TimeUnit::MILLI) {
        return arrow::Status::Invalid("time32 supports only seconds or milliseconds");
      }
      return arrow::time32(time_unit);
    }
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_TIME64: {
      ARROW_ASSIGN_OR_RAISE(auto time_unit, ConvertTimeUnit(column_type.time_unit()));
      if (time_unit != arrow::TimeUnit::MICRO && time_unit != arrow::TimeUnit::NANO) {
        return arrow::Status::Invalid("time64 supports only microseconds or nanoseconds");
      }
      return arrow::time64(time_unit);
    }
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_DURATION: {
      ARROW_ASSIGN_OR_RAISE(auto time_unit, ConvertTimeUnit(column_type.time_unit()));
      return arrow::duration(time_unit);
    }
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_DECIMAL128: {
      if (!column_type.has_decimal_precision() || !column_type.has_decimal_scale()) {
        return arrow::Status::Invalid("decimal128 requires precision and scale");
      }
      return arrow::decimal128(column_type.decimal_precision(), column_type.decimal_scale());
    }
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_DECIMAL256: {
      if (!column_type.has_decimal_precision() || !column_type.has_decimal_scale()) {
        return arrow::Status::Invalid("decimal256 requires precision and scale");
      }
      return arrow::decimal256(column_type.decimal_precision(), column_type.decimal_scale());
    }
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_FIXED_SIZE_BINARY: {
      if (!column_type.has_fixed_size_binary_length()) {
        return arrow::Status::Invalid("fixed_size_binary requires length");
      }
      return arrow::fixed_size_binary(column_type.fixed_size_binary_length());
    }
    case flowpipe_arrow::schema::ColumnType::DATA_TYPE_UNSPECIFIED:
    default:
      return arrow::Status::Invalid("Column type must be specified");
  }
}

inline arrow::Result<flowpipe_arrow::schema::ColumnType> ConvertDataTypeToColumnType(
    const std::shared_ptr<arrow::DataType>& data_type) {
  flowpipe_arrow::schema::ColumnType proto;
  switch (data_type->id()) {
    case arrow::Type::NA:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_NULL);
      return proto;
    case arrow::Type::BOOL:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_BOOL);
      return proto;
    case arrow::Type::INT8:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_INT8);
      return proto;
    case arrow::Type::INT16:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_INT16);
      return proto;
    case arrow::Type::INT32:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_INT32);
      return proto;
    case arrow::Type::INT64:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_INT64);
      return proto;
    case arrow::Type::UINT8:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_UINT8);
      return proto;
    case arrow::Type::UINT16:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_UINT16);
      return proto;
    case arrow::Type::UINT32:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_UINT32);
      return proto;
    case arrow::Type::UINT64:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_UINT64);
      return proto;
    case arrow::Type::HALF_FLOAT:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_FLOAT16);
      return proto;
    case arrow::Type::FLOAT:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_FLOAT32);
      return proto;
    case arrow::Type::DOUBLE:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_FLOAT64);
      return proto;
    case arrow::Type::STRING:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_STRING);
      return proto;
    case arrow::Type::LARGE_STRING:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_LARGE_STRING);
      return proto;
    case arrow::Type::BINARY:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_BINARY);
      return proto;
    case arrow::Type::LARGE_BINARY:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_LARGE_BINARY);
      return proto;
    case arrow::Type::DATE32:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_DATE32);
      return proto;
    case arrow::Type::DATE64:
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_DATE64);
      return proto;
    case arrow::Type::TIMESTAMP: {
      auto timestamp_type = std::static_pointer_cast<arrow::TimestampType>(data_type);
      ARROW_ASSIGN_OR_RAISE(auto unit, ConvertTimeUnitFromArrow(timestamp_type->unit()));
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_TIMESTAMP);
      proto.set_time_unit(unit);
      return proto;
    }
    case arrow::Type::TIME32: {
      auto time32_type = std::static_pointer_cast<arrow::Time32Type>(data_type);
      ARROW_ASSIGN_OR_RAISE(auto unit, ConvertTimeUnitFromArrow(time32_type->unit()));
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_TIME32);
      proto.set_time_unit(unit);
      return proto;
    }
    case arrow::Type::TIME64: {
      auto time64_type = std::static_pointer_cast<arrow::Time64Type>(data_type);
      ARROW_ASSIGN_OR_RAISE(auto unit, ConvertTimeUnitFromArrow(time64_type->unit()));
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_TIME64);
      proto.set_time_unit(unit);
      return proto;
    }
    case arrow::Type::DURATION: {
      auto duration_type = std::static_pointer_cast<arrow::DurationType>(data_type);
      ARROW_ASSIGN_OR_RAISE(auto unit, ConvertTimeUnitFromArrow(duration_type->unit()));
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_DURATION);
      proto.set_time_unit(unit);
      return proto;
    }
    case arrow::Type::DECIMAL128: {
      auto decimal_type = std::static_pointer_cast<arrow::Decimal128Type>(data_type);
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_DECIMAL128);
      proto.set_decimal_precision(decimal_type->precision());
      proto.set_decimal_scale(decimal_type->scale());
      return proto;
    }
    case arrow::Type::DECIMAL256: {
      auto decimal_type = std::static_pointer_cast<arrow::Decimal256Type>(data_type);
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_DECIMAL256);
      proto.set_decimal_precision(decimal_type->precision());
      proto.set_decimal_scale(decimal_type->scale());
      return proto;
    }
    case arrow::Type::FIXED_SIZE_BINARY: {
      auto fixed_size_type = std::static_pointer_cast<arrow::FixedSizeBinaryType>(data_type);
      proto.set_type(flowpipe_arrow::schema::ColumnType::DATA_TYPE_FIXED_SIZE_BINARY);
      proto.set_fixed_size_binary_length(fixed_size_type->byte_width());
      return proto;
    }
    default:
      return arrow::Status::Invalid("Unsupported Arrow data type: ", data_type->ToString());
  }
}
