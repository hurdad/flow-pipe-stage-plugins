// Filesystem option conversion and resolution (util/arrow.h), ported from
// payload-manager's tests/unit/arrow_utils_test.cpp.
//
// An option left at a proto3 zero value instead of Arrow's default (TLS
// checking off, an empty scheme) connects to nothing or to the wrong thing,
// and nothing complains until it is used. The ToArrow*Options checks need no
// live service; constructing a filesystem does not contact it either.

#include <arrow/filesystem/localfs.h>
#include <arrow/filesystem/s3fs.h>
#include <arrow/result.h>
#include <arrow/status.h>
#include <arrow/util/key_value_metadata.h>
#include <gtest/gtest.h>

#include <cstdlib>
#include <memory>
#include <string>

#include "util/arrow.h"

namespace {

namespace common = flowpipe::v1::arrow::common;
namespace s3 = flowpipe::v1::arrow::fs::s3;
namespace gcs = flowpipe::v1::arrow::fs::gcs;
namespace azure = flowpipe::v1::arrow::fs::azure;
namespace hdfs = flowpipe::v1::arrow::fs::hdfs;

// ToArrowS3Options initialises the AWS SDK; finalise it before static
// destruction.
class S3Finalizer : public ::testing::Environment {
 public:
  // The default credential chain probes EC2 instance metadata, which off EC2
  // means waiting out a timeout per provider built.
  void SetUp() override {
    (void)setenv("AWS_EC2_METADATA_DISABLED", "true", 0);
  }
  void TearDown() override {
    (void)arrow::fs::EnsureS3Finalized();
  }
};
const auto* const kS3Finalizer = ::testing::AddGlobalTestEnvironment(new S3Finalizer);

}  // namespace

// ---------------------------------------------------------------------------
// S3 options
// ---------------------------------------------------------------------------

TEST(ToArrowS3Options, AnEmptyBlockKeepsEveryArrowDefault) {
  ASSERT_TRUE(arrow::fs::EnsureS3Initialized().ok());
  const arrow::fs::S3Options arrow_default;
  auto result = ToArrowS3Options(s3::S3Options{});
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  const auto& o = *result;
  EXPECT_TRUE(o.tls_verify_certificates);
  EXPECT_EQ(o.scheme, "https");
  EXPECT_EQ(o.smart_defaults, arrow_default.smart_defaults);
  EXPECT_EQ(o.connect_timeout, arrow_default.connect_timeout);
  EXPECT_EQ(o.request_timeout, arrow_default.request_timeout);
  EXPECT_EQ(o.load_frequency, arrow_default.load_frequency);
  EXPECT_EQ(o.background_writes, arrow_default.background_writes);
  EXPECT_EQ(o.proxy_options.port, -1);
  EXPECT_EQ(o.credentials_kind, arrow::fs::S3CredentialsKind::Default)
      << "unset is the provider chain, not anonymous";
  EXPECT_EQ(o.retry_strategy, nullptr);
  EXPECT_EQ(o.default_metadata, nullptr);
}

TEST(ToArrowS3Options, SetFieldsOverrideTheDefaultsIncludingFalseAndZero) {
  s3::S3Options p;
  p.set_tls_verify_certificates(false);
  p.set_scheme("http");
  p.set_background_writes(false);
  p.set_connect_timeout(0);
  p.set_request_timeout(2.5);
  p.set_smart_defaults("legacy");
  p.set_load_frequency(60);
  p.set_region("eu-west-1");
  p.set_endpoint_override("127.0.0.1:9000");
  p.set_force_virtual_addressing(true);
  p.set_allow_bucket_creation(true);
  p.set_allow_bucket_deletion(true);
  p.set_check_directory_existence_before_creation(true);
  p.set_allow_delayed_open(true);
  p.set_tls_ca_file_path("/etc/ssl/ca.pem");
  p.set_tls_ca_dir_path("/etc/ssl/certs");
  p.set_sse_customer_key(std::string(32, 'k'));
  (*p.mutable_default_metadata())["owner"] = "flow-pipe";
  p.mutable_proxy_options()->set_scheme("http");
  p.mutable_proxy_options()->set_host("proxy");
  p.mutable_proxy_options()->set_port(3128);
  p.mutable_proxy_options()->set_username("u");
  p.mutable_proxy_options()->set_password("pw");
  p.set_retry_max_attempts(7);
  p.set_credentials_kind(s3::S3_CREDENTIALS_KIND_ANONYMOUS);
  auto result = ToArrowS3Options(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_FALSE(result->tls_verify_certificates);
  EXPECT_EQ(result->scheme, "http");
  EXPECT_FALSE(result->background_writes);
  EXPECT_EQ(result->connect_timeout, 0);
  EXPECT_EQ(result->request_timeout, 2.5);
  EXPECT_EQ(result->smart_defaults, "legacy");
  EXPECT_EQ(result->load_frequency, 60);
  EXPECT_EQ(result->region, "eu-west-1");
  EXPECT_EQ(result->endpoint_override, "127.0.0.1:9000");
  EXPECT_TRUE(result->force_virtual_addressing);
  EXPECT_TRUE(result->allow_bucket_creation);
  EXPECT_TRUE(result->allow_bucket_deletion);
  EXPECT_TRUE(result->check_directory_existence_before_creation);
  EXPECT_TRUE(result->allow_delayed_open);
  EXPECT_EQ(result->tls_ca_file_path, "/etc/ssl/ca.pem");
  EXPECT_EQ(result->tls_ca_dir_path, "/etc/ssl/certs");
  EXPECT_EQ(result->sse_customer_key, std::string(32, 'k'));
  ASSERT_NE(result->default_metadata, nullptr);
  EXPECT_EQ(result->default_metadata->Get("owner").ValueOr(""), "flow-pipe");
  EXPECT_EQ(result->proxy_options.scheme, "http");
  EXPECT_EQ(result->proxy_options.host, "proxy");
  EXPECT_EQ(result->proxy_options.port, 3128);
  EXPECT_EQ(result->proxy_options.username, "u");
  EXPECT_EQ(result->proxy_options.password, "pw");
  EXPECT_NE(result->retry_strategy, nullptr);
  EXPECT_EQ(result->credentials_kind, arrow::fs::S3CredentialsKind::Anonymous);
}

TEST(ToArrowS3Options, ProxyWithoutPortKeepsArrowsDefault) {
  s3::S3Options p;
  p.mutable_proxy_options()->set_host("proxy");
  auto result = ToArrowS3Options(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->proxy_options.host, "proxy");
  EXPECT_EQ(result->proxy_options.port, -1);
}

TEST(ToArrowS3Options, ExplicitCredentialsNeedKeysAndUseThem) {
  s3::S3Options p;
  p.set_credentials_kind(s3::S3_CREDENTIALS_KIND_EXPLICIT);
  EXPECT_FALSE(ToArrowS3Options(p).ok());

  p.set_access_key("AKIA");
  EXPECT_FALSE(ToArrowS3Options(p).ok()) << "access_key alone is not enough";

  p.set_secret_key("secret");
  p.set_session_token("token");
  auto result = ToArrowS3Options(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->credentials_kind, arrow::fs::S3CredentialsKind::Explicit);
  EXPECT_EQ(result->GetAccessKey(), "AKIA");
  EXPECT_EQ(result->GetSecretKey(), "secret");
  EXPECT_EQ(result->GetSessionToken(), "token");

  // Keys with no kind imply EXPLICIT; keys with another kind are a mistake.
  p.clear_credentials_kind();
  auto implied = ToArrowS3Options(p);
  ASSERT_TRUE(implied.ok()) << implied.status().ToString();
  EXPECT_EQ(implied->credentials_kind, arrow::fs::S3CredentialsKind::Explicit);
  p.set_credentials_kind(s3::S3_CREDENTIALS_KIND_DEFAULT);
  EXPECT_FALSE(ToArrowS3Options(p).ok());

  // Only a secret key, kind unset: implied EXPLICIT, still missing access_key.
  s3::S3Options secret_only;
  secret_only.set_secret_key("secret");
  EXPECT_FALSE(ToArrowS3Options(secret_only).ok());
}

TEST(ToArrowS3Options, KeysWithAnotherCredentialsKindAreRefused) {
  s3::S3Options p;
  p.set_credentials_kind(s3::S3_CREDENTIALS_KIND_ANONYMOUS);
  p.set_access_key("AKIA");
  p.set_secret_key("secret");
  const auto result = ToArrowS3Options(p);
  ASSERT_FALSE(result.ok());
  EXPECT_NE(result.status().message().find("S3_CREDENTIALS_KIND_EXPLICIT"), std::string::npos)
      << result.status().ToString();
}

TEST(ToArrowS3Options, EveryCredentialsKindIsAccepted) {
  s3::S3Options def;
  def.set_credentials_kind(s3::S3_CREDENTIALS_KIND_DEFAULT);
  auto d = ToArrowS3Options(def);
  ASSERT_TRUE(d.ok()) << d.status().ToString();
  EXPECT_EQ(d->credentials_kind, arrow::fs::S3CredentialsKind::Default);

  s3::S3Options role;
  role.set_credentials_kind(s3::S3_CREDENTIALS_KIND_ROLE);
  role.set_role_arn("arn:aws:iam::123456789012:role/flowpipe");
  role.set_session_name("fp");
  role.set_external_id("ext");
  role.set_load_frequency(600);
  auto r = ToArrowS3Options(role);
  ASSERT_TRUE(r.ok()) << r.status().ToString();
  EXPECT_EQ(r->credentials_kind, arrow::fs::S3CredentialsKind::Role);
  EXPECT_EQ(r->role_arn, "arn:aws:iam::123456789012:role/flowpipe");
  EXPECT_EQ(r->session_name, "fp");
  EXPECT_EQ(r->external_id, "ext");
  EXPECT_EQ(r->load_frequency, 600);

  role.clear_load_frequency();
  auto r_default = ToArrowS3Options(role);
  ASSERT_TRUE(r_default.ok()) << r_default.status().ToString();
  EXPECT_EQ(r_default->load_frequency, 900);

  s3::S3Options web;
  web.set_credentials_kind(s3::S3_CREDENTIALS_KIND_WEB_IDENTITY);
  auto w = ToArrowS3Options(web);
  ASSERT_TRUE(w.ok()) << w.status().ToString();
  EXPECT_EQ(w->credentials_kind, arrow::fs::S3CredentialsKind::WebIdentity);

  s3::S3Options unknown;
  unknown.set_credentials_kind(static_cast<s3::S3CredentialsKind>(99));
  EXPECT_FALSE(ToArrowS3Options(unknown).ok());
}

TEST(ToArrowS3Options, ImpossibleSettingsAreRefused) {
  s3::S3Options bad_scheme;
  bad_scheme.set_scheme("ftp");
  EXPECT_FALSE(ToArrowS3Options(bad_scheme).ok());

  s3::S3Options empty_scheme;
  empty_scheme.set_scheme("");
  EXPECT_FALSE(ToArrowS3Options(empty_scheme).ok()) << "an explicitly empty scheme is not https";

  s3::S3Options bad_retry;
  bad_retry.set_retry_max_attempts(0);
  EXPECT_FALSE(ToArrowS3Options(bad_retry).ok());

  s3::S3Options bad_key;
  bad_key.set_sse_customer_key("short");
  EXPECT_FALSE(ToArrowS3Options(bad_key).ok());

  s3::S3Options no_role;
  no_role.set_credentials_kind(s3::S3_CREDENTIALS_KIND_ROLE);
  EXPECT_FALSE(ToArrowS3Options(no_role).ok());
}

// ---------------------------------------------------------------------------
// Azure options
// ---------------------------------------------------------------------------

#ifdef ARROW_AZURE
TEST(ToArrowAzureOptions, AnEmptyBlockKeepsTheServiceAuthoritiesAndScheme) {
  const arrow::fs::AzureOptions arrow_default;
  azure::AzureOptions p;
  p.set_account_name("acct");
  p.mutable_credentials()->set_kind(azure::AZURE_CREDENTIAL_KIND_ANONYMOUS);
  auto result = ToArrowAzureOptions(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->account_name, "acct");
  EXPECT_EQ(result->blob_storage_authority, arrow_default.blob_storage_authority);
  EXPECT_EQ(result->dfs_storage_authority, arrow_default.dfs_storage_authority);
  EXPECT_EQ(result->blob_storage_scheme, "https");
  EXPECT_EQ(result->dfs_storage_scheme, "https");
  EXPECT_EQ(result->background_writes, arrow_default.background_writes);

  p.set_blob_storage_authority("127.0.0.1:10000");
  p.set_blob_storage_scheme("http");
  p.set_background_writes(false);
  result = ToArrowAzureOptions(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->blob_storage_authority, "127.0.0.1:10000");
  EXPECT_EQ(result->blob_storage_scheme, "http");
  EXPECT_FALSE(result->background_writes);
}

TEST(ToArrowAzureOptions, EveryCredentialKindIsAccepted) {
  for (int k = azure::AzureCredentialKind_MIN; k <= azure::AzureCredentialKind_MAX; ++k) {
    if (!azure::AzureCredentialKind_IsValid(k)) {
      continue;
    }
    const auto kind = static_cast<azure::AzureCredentialKind>(k);
    azure::AzureOptions p;
    p.set_account_name("acct");
    auto* c = p.mutable_credentials();
    c->set_kind(kind);
    c->set_storage_shared_key("c2VjcmV0");  // base64, as the account key is
    c->set_sas_token("sv=2024-01-01&sig=x");
    c->set_tenant_id("00000000-0000-0000-0000-000000000001");
    c->set_client_id("00000000-0000-0000-0000-000000000002");
    c->set_client_secret("s");
    const auto result = ToArrowAzureOptions(p);
    EXPECT_TRUE(result.ok()) << azure::AzureCredentialKind_Name(kind) << ": "
                             << result.status().ToString();
  }
}

TEST(ToArrowAzureOptions, AnUnknownCredentialKindAndDefaultMetadata) {
  azure::AzureOptions p;
  p.set_account_name("acct");
  p.mutable_credentials()->set_kind(static_cast<azure::AzureCredentialKind>(99));
  EXPECT_FALSE(ToArrowAzureOptions(p).ok());

  p.mutable_credentials()->set_kind(azure::AZURE_CREDENTIAL_KIND_ANONYMOUS);
  p.set_dfs_storage_authority("127.0.0.1:10001");
  p.set_dfs_storage_scheme("http");
  (*p.mutable_default_metadata())["owner"] = "flow-pipe";
  const auto result = ToArrowAzureOptions(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->dfs_storage_authority, "127.0.0.1:10001");
  EXPECT_EQ(result->dfs_storage_scheme, "http");
  ASSERT_NE(result->default_metadata, nullptr);
  EXPECT_EQ(result->default_metadata->Get("owner").ValueOr(""), "flow-pipe");
}
#endif

// ---------------------------------------------------------------------------
// HDFS options
// ---------------------------------------------------------------------------

#ifdef ARROW_HDFS
TEST(ToArrowHdfsOptions, MapsFlatFieldsOntoArrowsConfigureApi) {
  hdfs::HdfsOptions p;
  p.set_host("namenode");
  p.set_port(8020);
  p.set_user("etl");
  p.set_kerb_ticket("/tmp/krb5cc");
  (*p.mutable_extra_conf())["dfs.client.use.datanode.hostname"] = "true";
  p.set_buffer_size(1 << 16);
  p.set_default_block_size(128 << 20);
  auto result = ToArrowHdfsOptions(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->host(), "namenode");
  EXPECT_EQ(result->port(), 8020);
  EXPECT_EQ(result->user(), "etl");
  EXPECT_EQ(result->kerb_ticket(), "/tmp/krb5cc");
  EXPECT_EQ(result->extra_conf().at("dfs.client.use.datanode.hostname"), "true");
  EXPECT_EQ(result->buffer_size, 1 << 16);
  EXPECT_EQ(result->replication, 3) << "unset keeps Arrow's default";
  EXPECT_EQ(result->default_block_size, 128 << 20);

  p.set_replication(2);
  auto two = ToArrowHdfsOptions(p);
  ASSERT_TRUE(two.ok()) << two.status().ToString();
  EXPECT_EQ(two->replication, 2);
  p.set_replication(40000);  // HdfsOptions::replication is int16_t
  EXPECT_FALSE(ToArrowHdfsOptions(p).ok());
  p.set_replication(0);
  EXPECT_FALSE(ToArrowHdfsOptions(p).ok());
}

TEST(ToArrowHdfsOptions, EmptyUserAndTicketAreLeftUnset) {
  hdfs::HdfsOptions p;
  p.set_host("namenode");
  auto result = ToArrowHdfsOptions(p);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->user(), "");
  EXPECT_EQ(result->kerb_ticket(), "");
  EXPECT_TRUE(result->extra_conf().empty());
}

TEST(ToArrowHdfsOptions, OutOfRangeValuesAreRefused) {
  hdfs::HdfsOptions port;
  port.set_host("namenode");
  port.set_port(70000);
  EXPECT_FALSE(ToArrowHdfsOptions(port).ok());
  port.set_port(-1);
  EXPECT_FALSE(ToArrowHdfsOptions(port).ok());

  hdfs::HdfsOptions buffer;
  buffer.set_buffer_size(-1);
  EXPECT_FALSE(ToArrowHdfsOptions(buffer).ok());

  hdfs::HdfsOptions block;
  block.set_default_block_size(-1);
  EXPECT_FALSE(ToArrowHdfsOptions(block).ok());
}
#endif

// ---------------------------------------------------------------------------
// GCS options
// ---------------------------------------------------------------------------

#ifdef ARROW_GCS
TEST(ToArrowGcsOptions, UnsetOptionalFieldsKeepArrowsDefaults) {
  const auto arrow_default = arrow::fs::GcsOptions::Defaults();
  auto result = ToArrowGcsOptions(gcs::GcsOptions{});
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->retry_limit_seconds, arrow_default.retry_limit_seconds);
  EXPECT_EQ(result->project_id, arrow_default.project_id);
}
#endif

// ---------------------------------------------------------------------------
// ResolveFileSystem
// ---------------------------------------------------------------------------

TEST(ResolveFileSystem, LocalReturnsALocalFilesystemAndKeepsThePath) {
  common::FileSystemOptions opts;
  auto result = ResolveFileSystem("/var/lib/flow-pipe/data", common::FILE_SYSTEM_LOCAL, opts);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_NE(std::dynamic_pointer_cast<arrow::fs::LocalFileSystem>(result->first), nullptr);
  EXPECT_EQ(result->second, "/var/lib/flow-pipe/data");
}

TEST(ResolveFileSystem, LocalIgnoresFilesystemOptions) {
  common::FileSystemOptions opts;
  opts.mutable_s3()->set_endpoint_override("seaweedfs:8333");
  auto result = ResolveFileSystem("/tmp/data", common::FILE_SYSTEM_LOCAL, opts);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_NE(std::dynamic_pointer_cast<arrow::fs::LocalFileSystem>(result->first), nullptr);
  EXPECT_EQ(result->second, "/tmp/data");
}

TEST(ResolveFileSystem, CommonOverloadDelegatesToTheSameResolution) {
  common::Common config;
  config.set_filesystem(common::FILE_SYSTEM_LOCAL);
  auto result = ResolveFileSystem("/tmp/data", config);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_NE(std::dynamic_pointer_cast<arrow::fs::LocalFileSystem>(result->first), nullptr);
  EXPECT_EQ(result->second, "/tmp/data");
}

TEST(ResolveFileSystem, S3OptionsBuildAnS3FilesystemAndStripTheScheme) {
  common::FileSystemOptions opts;
  auto* s3_options = opts.mutable_s3();
  s3_options->set_credentials_kind(s3::S3_CREDENTIALS_KIND_ANONYMOUS);
  s3_options->set_region("us-east-1");
  s3_options->set_endpoint_override("127.0.0.1:1");
  s3_options->set_scheme("http");
  auto result = ResolveFileSystem("s3://bucket/prefix", common::FILE_SYSTEM_S3, opts);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->first->type_name(), "s3");
  EXPECT_EQ(result->second, "bucket/prefix");

  // A path without the scheme is passed through as bucket/key.
  auto bare = ResolveFileSystem("bucket/key", common::FILE_SYSTEM_AUTO, opts);
  ASSERT_TRUE(bare.ok()) << bare.status().ToString();
  EXPECT_EQ(bare->second, "bucket/key");

  // A bad block is refused before any filesystem is made.
  s3_options->set_scheme("ftp");
  EXPECT_FALSE(ResolveFileSystem("s3://bucket/prefix", common::FILE_SYSTEM_S3, opts).ok());
}

TEST(ResolveFileSystem, WithoutOptionsTheUriDecides) {
  auto local = ResolveFileSystem("/var/lib/data", common::FILE_SYSTEM_AUTO, {});
  ASSERT_TRUE(local.ok()) << local.status().ToString();
  EXPECT_EQ(local->first->type_name(), "local");
  EXPECT_EQ(local->second, "/var/lib/data");

  auto s3_uri = ResolveFileSystem(
      "s3://bucket/prefix?region=us-east-1&endpoint_override=127.0.0.1:1&scheme=http",
      common::FILE_SYSTEM_S3, {});
  ASSERT_TRUE(s3_uri.ok()) << s3_uri.status().ToString();
  EXPECT_EQ(s3_uri->first->type_name(), "s3");
  EXPECT_EQ(s3_uri->second, "bucket/prefix");

  for (auto fs : {common::FILE_SYSTEM_S3, common::FILE_SYSTEM_GCS, common::FILE_SYSTEM_HDFS,
                  common::FILE_SYSTEM_AZURE}) {
    EXPECT_FALSE(ResolveFileSystem("not-a-uri", fs, {}).ok()) << common::FileSystem_Name(fs);
  }
}

#ifdef ARROW_GCS
TEST(ResolveFileSystem, GcsOptionsBuildAGcsFilesystemForEachCredentialChoice) {
  for (int which = 0; which < 5; ++which) {
    common::FileSystemOptions opts;
    auto* g = opts.mutable_gcs();
    g->set_endpoint_override("127.0.0.1:1");
    g->set_scheme("http");
    g->set_default_bucket_location("EU");
    g->set_retry_limit_seconds(1.5);
    g->set_project_id("flowpipe");
    (*g->mutable_default_metadata())["owner"] = "flow-pipe";
    auto* c = g->mutable_credentials();
    if (which == 1) {
      c->set_anonymous(true);
    }
    if (which == 2) {
      c->set_access_token("ya29.token");
      c->mutable_expiration()->set_seconds(4102444800);
    }
    if (which == 3) {
      c->set_access_token("ya29.token");  // no expiration
    }
    if (which == 4) {
      c->set_access_token("ya29.token");
      c->set_target_service_account("sa@project.iam.gserviceaccount.com");
    }
    auto result = ResolveFileSystem("gs://bucket/prefix", common::FILE_SYSTEM_GCS, opts);
    ASSERT_TRUE(result.ok()) << which << ": " << result.status().ToString();
    EXPECT_EQ(result->first->type_name(), "gcs") << which;
    EXPECT_EQ(result->second, "bucket/prefix") << which;
  }
}
#endif

#ifdef ARROW_AZURE
TEST(ResolveFileSystem, AzureOptionsBuildAnAzureFilesystem) {
  common::FileSystemOptions opts;
  auto* az = opts.mutable_azure();
  az->set_account_name("acct");
  az->set_blob_storage_authority("127.0.0.1:10000");
  az->set_blob_storage_scheme("http");
  az->mutable_credentials()->set_kind(azure::AZURE_CREDENTIAL_KIND_ANONYMOUS);
  const std::string uri = "abfs://container@acct.dfs.core.windows.net/prefix";
  auto result = ResolveFileSystem(uri, common::FILE_SYSTEM_AZURE, opts);
  ASSERT_TRUE(result.ok()) << result.status().ToString();
  EXPECT_EQ(result->first->type_name(), "abfs");

  az->mutable_credentials()->set_kind(static_cast<azure::AzureCredentialKind>(99));
  EXPECT_FALSE(ResolveFileSystem(uri, common::FILE_SYSTEM_AZURE, opts).ok());
}
#endif

#ifdef ARROW_HDFS
TEST(ResolveFileSystem, HdfsWithoutAJvmFailsCleanly) {
  // No libhdfs/JVM in the build image: connecting must come back as an error
  // status rather than a crash.
  common::FileSystemOptions opts;
  opts.mutable_hdfs()->set_host("127.0.0.1");
  opts.mutable_hdfs()->set_port(1);
  EXPECT_FALSE(ResolveFileSystem("hdfs://127.0.0.1:1/prefix", common::FILE_SYSTEM_HDFS, opts).ok());
  opts.mutable_hdfs()->set_port(-1);
  EXPECT_FALSE(ResolveFileSystem("hdfs://127.0.0.1:1/prefix", common::FILE_SYSTEM_HDFS, opts).ok());
}
#endif

// ---------------------------------------------------------------------------
// ResolveCompression
// ---------------------------------------------------------------------------

TEST(ResolveCompression, EveryExplicitCodecMapsStraightThrough) {
  const std::pair<common::Compression, arrow::Compression::type> cases[] = {
      {common::COMPRESSION_UNCOMPRESSED, arrow::Compression::UNCOMPRESSED},
      {common::COMPRESSION_SNAPPY, arrow::Compression::SNAPPY},
      {common::COMPRESSION_GZIP, arrow::Compression::GZIP},
      {common::COMPRESSION_BROTLI, arrow::Compression::BROTLI},
      {common::COMPRESSION_ZSTD, arrow::Compression::ZSTD},
      {common::COMPRESSION_LZ4, arrow::Compression::LZ4},
      {common::COMPRESSION_LZ4_FRAME, arrow::Compression::LZ4_FRAME},
      {common::COMPRESSION_LZO, arrow::Compression::LZO},
      {common::COMPRESSION_BZ2, arrow::Compression::BZ2},
  };
  for (const auto& [proto_value, expected] : cases) {
    auto result = ResolveCompression("data.csv", proto_value);
    ASSERT_TRUE(result.ok()) << common::Compression_Name(proto_value);
    EXPECT_EQ(*result, expected) << common::Compression_Name(proto_value);
  }
}

TEST(ResolveCompression, AutoFollowsTheExtension) {
  EXPECT_EQ(*ResolveCompression("data.csv.gz", common::COMPRESSION_AUTO), arrow::Compression::GZIP);
  EXPECT_EQ(*ResolveCompression("data.csv.zst", common::COMPRESSION_AUTO),
            arrow::Compression::ZSTD);
  EXPECT_EQ(*ResolveCompression("data.csv.bz2", common::COMPRESSION_AUTO), arrow::Compression::BZ2);
  EXPECT_EQ(*ResolveCompression("data.csv.br", common::COMPRESSION_AUTO),
            arrow::Compression::BROTLI);
  EXPECT_EQ(*ResolveCompression("data.csv.lz4", common::COMPRESSION_AUTO),
            arrow::Compression::LZ4_FRAME);
  EXPECT_EQ(*ResolveCompression("data.csv", common::COMPRESSION_AUTO),
            arrow::Compression::UNCOMPRESSED);
  EXPECT_EQ(*ResolveCompression("data.csv.unknown", common::COMPRESSION_AUTO),
            arrow::Compression::UNCOMPRESSED);
  EXPECT_EQ(*ResolveCompression("/tmp/dir.gz/data", common::COMPRESSION_AUTO),
            arrow::Compression::UNCOMPRESSED)
      << "a dot in a directory name is not an extension";
  EXPECT_EQ(*ResolveCompression("data", common::COMPRESSION_AUTO),
            arrow::Compression::UNCOMPRESSED);
}
