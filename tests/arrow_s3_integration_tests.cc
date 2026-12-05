// The Arrow stages against a real S3 server (SeaweedFS, see tests/seaweedfs/).
//
// Every test is skipped unless FLOWPIPE_TEST_S3_ENDPOINT (host:port, e.g.
// 127.0.0.1:8333), FLOWPIPE_TEST_S3_ACCESS_KEY and FLOWPIPE_TEST_S3_SECRET_KEY
// are set; FLOWPIPE_TEST_S3_REGION is optional (us-east-1). The suite creates
// one bucket per run, writes through each sink with EXPLICIT credentials,
// endpoint_override and scheme http, reads back through the matching source,
// and deletes the bucket at the end.
//
// The unit tests cover option conversion without a server; only a live
// endpoint shows that the options actually reach the AWS SDK (signing,
// path-style addressing, plain http) and that failures come back as errors
// rather than crashes.

#include <arrow/adapters/orc/adapter.h>
#include <arrow/buffer.h>
#include <arrow/compute/api.h>
#include <arrow/csv/api.h>
#include <arrow/dataset/dataset.h>
#include <arrow/dataset/file_base.h>
#include <arrow/dataset/file_parquet.h>
#include <arrow/dataset/partition.h>
#include <arrow/filesystem/api.h>
#include <arrow/filesystem/s3fs.h>
#include <arrow/io/api.h>
#include <arrow/io/compressed.h>
#include <arrow/ipc/api.h>
#include <arrow/json/api.h>
#include <arrow/scalar.h>
#include <arrow/table.h>
#include <arrow/type.h>
#include <arrow/util/compression.h>
#include <arrow/util/config.h>
#include <google/protobuf/repeated_field.h>
#include <google/protobuf/struct.pb.h>
#include <gtest/gtest.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/schema.h>
#include <parquet/arrow/writer.h>
#include <parquet/file_reader.h>
#include <parquet/metadata.h>
#include <parquet/properties.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "arrow_stage_test_support.h"
#include "csv_arrow_sink.pb.h"
#include "csv_arrow_source.pb.h"
#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "json_arrow_source.pb.h"
#include "orc_arrow_sink.pb.h"
#include "orc_arrow_source.pb.h"
#include "parquet_arrow_sink.pb.h"
#include "parquet_arrow_source.pb.h"
#include "util/arrow.h"

// Every stage is compiled into this one file, so each goes into its own
// namespace: their file-local helpers (ReadTableFromPayload, SerializeTable,
// ...) share names. Everything the stages include is included above, so the
// includes inside them are no-ops here.
#define flowpipe_create_stage flowpipe_create_stage_csv_arrow_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_csv_arrow_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_csv_arrow_sink
namespace s3it_csv_sink {
#include "stages/csv_arrow_sink/csv_arrow_sink.cc"
}  // namespace s3it_csv_sink
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

#define flowpipe_create_stage flowpipe_create_stage_csv_arrow_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_csv_arrow_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_csv_arrow_source
namespace s3it_csv_source {
#include "stages/csv_arrow_source/csv_arrow_source.cc"
}  // namespace s3it_csv_source
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

#define flowpipe_create_stage flowpipe_create_stage_json_arrow_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_json_arrow_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_json_arrow_source
namespace s3it_json_source {
#include "stages/json_arrow_source/json_arrow_source.cc"
}  // namespace s3it_json_source
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

#define flowpipe_create_stage flowpipe_create_stage_parquet_arrow_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_parquet_arrow_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_parquet_arrow_sink
namespace s3it_parquet_sink {
#include "stages/parquet_arrow_sink/parquet_arrow_sink.cc"
}  // namespace s3it_parquet_sink
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

#define flowpipe_create_stage flowpipe_create_stage_parquet_arrow_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_parquet_arrow_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_parquet_arrow_source
namespace s3it_parquet_source {
#include "stages/parquet_arrow_source/parquet_arrow_source.cc"
}  // namespace s3it_parquet_source
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

#define flowpipe_create_stage flowpipe_create_stage_orc_arrow_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_orc_arrow_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_orc_arrow_sink
namespace s3it_orc_sink {
#include "stages/orc_arrow_sink/orc_arrow_sink.cc"
}  // namespace s3it_orc_sink
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

#define flowpipe_create_stage flowpipe_create_stage_orc_arrow_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_orc_arrow_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_orc_arrow_source
namespace s3it_orc_source {
#include "stages/orc_arrow_source/orc_arrow_source.cc"
}  // namespace s3it_orc_source
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

using CsvArrowSink = s3it_csv_sink::CsvArrowSink;
using CsvArrowSource = s3it_csv_source::CsvArrowSource;
using JsonArrowSource = s3it_json_source::JsonArrowSource;
using OrcArrowSink = s3it_orc_sink::OrcArrowSink;
using OrcArrowSource = s3it_orc_source::OrcArrowSource;
using ParquetArrowSink = s3it_parquet_sink::ParquetArrowSink;
using ParquetArrowSource = s3it_parquet_source::ParquetArrowSource;

namespace {

namespace arrow_common = flowpipe::v1::arrow::common;

using flowpipe_stage_tests::AddParquetPartitionColumns;
using flowpipe_stage_tests::BuildSampleTable;
using flowpipe_stage_tests::SerializeTablePayload;

constexpr const char* kSkipReason =
    "set FLOWPIPE_TEST_S3_ENDPOINT (e.g. 127.0.0.1:8333), FLOWPIPE_TEST_S3_ACCESS_KEY and "
    "FLOWPIPE_TEST_S3_SECRET_KEY to run the S3 integration tests (see tests/seaweedfs/)";

struct S3Env {
  std::string endpoint;
  std::string access_key;
  std::string secret_key;
  std::string region;
};

std::optional<S3Env> ReadS3Env() {
  const auto get = [](const char* name) {
    const char* value = std::getenv(name);
    return std::string(value != nullptr ? value : "");
  };
  S3Env env{get("FLOWPIPE_TEST_S3_ENDPOINT"), get("FLOWPIPE_TEST_S3_ACCESS_KEY"),
            get("FLOWPIPE_TEST_S3_SECRET_KEY"), get("FLOWPIPE_TEST_S3_REGION")};
  if (env.endpoint.empty() || env.access_key.empty() || env.secret_key.empty()) {
    return std::nullopt;
  }
  if (env.region.empty()) {
    env.region = "us-east-1";
  }
  return env;
}

// S3 is initialised through util/arrow.h (stages and the admin filesystem
// alike), and libstage_arrow_proto finalises it at exit, as under
// flow_runtime. Nothing here calls FinalizeS3: libarrow_s3 would warn at exit
// if that finalizer did not run.
class S3Environment : public ::testing::Environment {
 public:
  void SetUp() override {
    // Not used here (credentials are explicit), but keeps any default chain
    // from waiting out the EC2 metadata timeout off EC2.
    (void)setenv("AWS_EC2_METADATA_DISABLED", "true", 0);
  }
};
const auto* const kS3Environment = ::testing::AddGlobalTestEnvironment(new S3Environment);

// Bucket names: 3-63 characters, lowercase, digits and hyphens.
std::string UniqueBucketName() {
  const auto now = std::chrono::system_clock::now().time_since_epoch();
  return "flowpipe-s3it-" +
         std::to_string(std::chrono::duration_cast<std::chrono::microseconds>(now).count()) + "-" +
         std::to_string(::getpid());
}

std::vector<std::string> StringColumnValues(const std::shared_ptr<arrow::Table>& table,
                                            const std::string& name) {
  std::vector<std::string> values;
  auto column = table->GetColumnByName(name);
  if (!column) {
    return values;
  }
  for (const auto& chunk : column->chunks()) {
    for (int64_t i = 0; i < chunk->length(); ++i) {
      auto scalar = chunk->GetScalar(i);
      values.push_back(scalar.ok() ? (*scalar)->ToString() : "<error>");
    }
  }
  std::sort(values.begin(), values.end());
  return values;
}

template <typename Sink>
void Consume(Sink& sink, const std::shared_ptr<arrow::Table>& table) {
  flowpipe::StageContext ctx;
  auto payload = SerializeTablePayload(table);
  sink.consume(ctx, payload);
}

// For writes that must fail: parquet_arrow_sink throws when it cannot open
// or write its file; whether S3 refuses at open or only at close (in the
// destructor, which logs) is up to the server.
template <typename Sink>
void ConsumeRefused(Sink& sink, const std::shared_ptr<arrow::Table>& table) {
  try {
    Consume(sink, table);
  } catch (const std::runtime_error&) {
  }
}

// A source in OUTPUT_TYPE_TABLE mode emits the whole table once.
template <typename Source>
std::shared_ptr<arrow::Table> ProduceTable(Source& source) {
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  if (!source.produce(ctx, payload)) {
    ADD_FAILURE() << "produce returned false";
    return nullptr;
  }
  auto table = flowpipe_stage_tests::ReadTableFromPayload(payload);
  flowpipe::Payload again;
  EXPECT_FALSE(source.produce(ctx, again)) << "the table is emitted once";
  return table;
}

class ArrowS3Integration : public ::testing::Test {
 protected:
  static void SetUpTestSuite() {
    env_ = ReadS3Env();
    if (!env_) {
      return;
    }
    auto admin = MakeAdminFileSystem(*env_);
    if (!admin.ok()) {
      setup_error_ = "connecting to " + env_->endpoint + ": " + admin.status().ToString();
      return;
    }
    admin_ = *admin;
    const auto bucket = UniqueBucketName();
    auto status = admin_->CreateDir(bucket);
    if (!status.ok()) {
      setup_error_ =
          "creating bucket " + bucket + " at " + env_->endpoint + ": " + status.ToString();
      return;
    }
    bucket_ = bucket;
  }

  static void TearDownTestSuite() {
    if (admin_ && !bucket_.empty()) {
      auto status = admin_->DeleteDirContents(bucket_, /*missing_dir_ok=*/true);
      if (status.ok()) {
        status = admin_->DeleteDir(bucket_);
      }
      EXPECT_TRUE(status.ok()) << "deleting bucket " << bucket_ << ": " << status.ToString();
    }
    admin_.reset();
    bucket_.clear();
    setup_error_.clear();
    env_.reset();
  }

  void SetUp() override {
    if (!env_) {
      GTEST_SKIP() << kSkipReason;
    }
    ASSERT_TRUE(setup_error_.empty()) << setup_error_;
    prefix_ = ::testing::UnitTest::GetInstance()->current_test_info()->name();
  }

  // The admin filesystem, unlike the stages', may create and delete buckets.
  static arrow::Result<std::shared_ptr<arrow::fs::S3FileSystem>> MakeAdminFileSystem(
      const S3Env& env) {
    ARROW_RETURN_NOT_OK(flowpipe_arrow_internal::EnsureS3InitializedWithFinalizer());
    auto options = arrow::fs::S3Options::FromAccessKey(env.access_key, env.secret_key);
    options.endpoint_override = env.endpoint;
    options.scheme = "http";
    options.region = env.region;
    options.allow_bucket_creation = true;
    options.allow_bucket_deletion = true;
    return arrow::fs::S3FileSystem::Make(options);
  }

  // "bucket/<test name>/<name>": filesystem path for the admin filesystem.
  std::string Key(const std::string& name) const {
    return bucket_ + "/" + prefix_ + "/" + name;
  }
  std::string Uri(const std::string& name) const {
    return "s3://" + Key(name);
  }

  // A stage config for `uri` on the test server with EXPLICIT credentials,
  // as a flow file's config: block would give it.
  google::protobuf::Struct StageConfig(
      const std::string& uri, std::optional<arrow_common::Compression> compression = std::nullopt,
      const std::optional<std::string>& secret_key = std::nullopt) const {
    google::protobuf::Struct config;
    auto& fields = *config.mutable_fields();
    fields["path"].set_string_value(uri);
    auto& common = *fields["common"].mutable_struct_value()->mutable_fields();
    common["filesystem"].set_string_value("FILE_SYSTEM_S3");
    if (compression) {
      common["compression"].set_string_value(arrow_common::Compression_Name(*compression));
    }
    auto& options = *common["filesystem_options"].mutable_struct_value()->mutable_fields();
    auto& s3 = *options["s3"].mutable_struct_value()->mutable_fields();
    s3["region"].set_string_value(env_->region);
    s3["endpoint_override"].set_string_value(env_->endpoint);
    s3["scheme"].set_string_value("http");
    s3["credentials_kind"].set_string_value("S3_CREDENTIALS_KIND_EXPLICIT");
    s3["access_key"].set_string_value(env_->access_key);
    s3["secret_key"].set_string_value(secret_key.value_or(env_->secret_key));
    return config;
  }

  static void SetField(google::protobuf::Struct* config, const std::string& block,
                       const std::string& field, const std::string& value) {
    auto& inner = *(*config->mutable_fields())[block].mutable_struct_value()->mutable_fields();
    inner[field].set_string_value(value);
  }

  arrow::fs::FileType TypeOf(const std::string& path) const {
    auto info = admin_->GetFileInfo(path);
    EXPECT_TRUE(info.ok()) << path << ": " << info.status().ToString();
    return info.ok() ? info->type() : arrow::fs::FileType::Unknown;
  }

  void PutObject(const std::string& key, const std::string& bytes,
                 arrow::Compression::type compression = arrow::Compression::UNCOMPRESSED) const {
    auto raw = admin_->OpenOutputStream(key);
    ASSERT_TRUE(raw.ok()) << raw.status().ToString();
    std::unique_ptr<arrow::util::Codec> codec;
    std::shared_ptr<arrow::io::OutputStream> stream = *raw;
    if (compression != arrow::Compression::UNCOMPRESSED) {
      auto created = arrow::util::Codec::Create(compression);
      ASSERT_TRUE(created.ok()) << created.status().ToString();
      codec = std::move(*created);
      auto wrapped = arrow::io::CompressedOutputStream::Make(codec.get(), stream);
      ASSERT_TRUE(wrapped.ok()) << wrapped.status().ToString();
      stream = *wrapped;
    }
    ASSERT_TRUE(stream->Write(bytes.data(), static_cast<int64_t>(bytes.size())).ok());
    auto status = stream->Close();
    ASSERT_TRUE(status.ok()) << status.ToString();
  }

  std::string ReadPrefix(const std::string& key, int64_t length) const {
    auto input = admin_->OpenInputFile(key);
    EXPECT_TRUE(input.ok()) << input.status().ToString();
    if (!input.ok()) {
      return {};
    }
    auto buffer = (*input)->ReadAt(0, length);
    EXPECT_TRUE(buffer.ok()) << buffer.status().ToString();
    return buffer.ok() ? (*buffer)->ToString() : std::string{};
  }

  static inline std::optional<S3Env> env_;
  static inline std::shared_ptr<arrow::fs::S3FileSystem> admin_;
  static inline std::string bucket_;
  static inline std::string setup_error_;
  std::string prefix_;
};

const std::string kSampleJsonLines = R"({"id":1,"name":"alpha"})"
                                     "\n"
                                     R"({"id":2,"name":"beta"})"
                                     "\n";

}  // namespace

// ---------------------------------------------------------------------------
// Round trips: sink -> S3 -> source
// ---------------------------------------------------------------------------

TEST_F(ArrowS3Integration, CsvRoundTrip) {
  const auto expected = BuildSampleTable();

  CsvArrowSink sink;
  ASSERT_TRUE(sink.configure(StageConfig(Uri("table.csv"))));
  Consume(sink, expected);
  ASSERT_EQ(TypeOf(Key("table.csv")), arrow::fs::FileType::File) << "the sink wrote nothing";

  CsvArrowSource source;
  ASSERT_TRUE(source.configure(StageConfig(Uri("table.csv"))));
  auto table = ProduceTable(source);
  ASSERT_NE(table, nullptr);
  EXPECT_TRUE(table->Equals(*expected)) << table->ToString();
}

TEST_F(ArrowS3Integration, CsvCompressedRoundTrips) {
  struct Case {
    const char* name;
    arrow_common::Compression compression;
    std::string magic;
  };
  const Case cases[] = {
      {"table.csv.gz", arrow_common::COMPRESSION_GZIP, std::string("\x1f\x8b", 2)},
      {"table.csv.zst", arrow_common::COMPRESSION_ZSTD, std::string("\x28\xb5\x2f\xfd", 4)},
  };
  const auto expected = BuildSampleTable();

  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    CsvArrowSink sink;
    ASSERT_TRUE(sink.configure(StageConfig(Uri(c.name), c.compression)));
    Consume(sink, expected);
    EXPECT_EQ(ReadPrefix(Key(c.name), static_cast<int64_t>(c.magic.size())), c.magic)
        << "the object is not in the codec's file format";

    // COMPRESSION_AUTO: the source picks the codec from the extension.
    CsvArrowSource source;
    ASSERT_TRUE(source.configure(StageConfig(Uri(c.name), arrow_common::COMPRESSION_AUTO)));
    auto table = ProduceTable(source);
    ASSERT_NE(table, nullptr);
    EXPECT_TRUE(table->Equals(*expected)) << table->ToString();
  }
}

TEST_F(ArrowS3Integration, ParquetSingleFileRoundTrips) {
  struct Case {
    const char* name;
    arrow_common::Compression compression;
    parquet::Compression::type codec;
  };
  const Case cases[] = {
      {"table_snappy.parquet", arrow_common::COMPRESSION_SNAPPY, parquet::Compression::SNAPPY},
      {"table_zstd.parquet", arrow_common::COMPRESSION_ZSTD, parquet::Compression::ZSTD},
  };
  const auto expected = BuildSampleTable();

  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    {
      ParquetArrowSink sink;
      ASSERT_TRUE(sink.configure(StageConfig(Uri(c.name), c.compression)));
      Consume(sink, expected);
    }  // the file is finished (footer, upload) when the sink is destroyed

    auto input = admin_->OpenInputFile(Key(c.name));
    ASSERT_TRUE(input.ok()) << "the sink wrote nothing: " << input.status().ToString();
    auto metadata = parquet::ParquetFileReader::Open(*input)->metadata();
    ASSERT_GT(metadata->num_row_groups(), 0);
    EXPECT_EQ(metadata->RowGroup(0)->ColumnChunk(0)->compression(), c.codec);

    ParquetArrowSource source;
    ASSERT_TRUE(source.configure(StageConfig(Uri(c.name))));
    auto table = ProduceTable(source);
    ASSERT_NE(table, nullptr);
    EXPECT_TRUE(table->Equals(*expected)) << table->ToString();
  }
}

TEST_F(ArrowS3Integration, ParquetHiveDatasetRoundTrip) {
  const auto expected = BuildSampleTable();

  ParquetArrowSink sink;
  auto sink_config = StageConfig(Uri("dataset"), arrow_common::COMPRESSION_SNAPPY);
  AddParquetPartitionColumns(&sink_config, {"id"});
  ASSERT_TRUE(sink.configure(sink_config));
  Consume(sink, expected);

  arrow::fs::FileSelector selector;
  selector.base_dir = Key("dataset");
  selector.recursive = true;
  auto entries = admin_->GetFileInfo(selector);
  ASSERT_TRUE(entries.ok()) << entries.status().ToString();
  std::vector<std::string> files;
  for (const auto& entry : *entries) {
    if (entry.type() == arrow::fs::FileType::File) {
      files.push_back(entry.path().substr(selector.base_dir.size() + 1));
    }
  }
  std::sort(files.begin(), files.end());
  EXPECT_EQ(files, (std::vector<std::string>{"id=1/part-0.parquet", "id=2/part-0.parquet"}));

  // The source reads every .parquet object under the prefix. Hive partition
  // columns live in the object keys, not the files, so compare the rest.
  ParquetArrowSource source;
  ASSERT_TRUE(source.configure(StageConfig(Uri("dataset"))));
  auto table = ProduceTable(source);
  ASSERT_NE(table, nullptr);
  EXPECT_EQ(table->num_rows(), expected->num_rows());
  EXPECT_EQ(StringColumnValues(table, "name"), StringColumnValues(expected, "name"));
}

TEST_F(ArrowS3Integration, OrcRoundTrips) {
  struct Case {
    const char* name;
    std::optional<arrow_common::Compression> compression;
  };
  const Case cases[] = {
      {"table.orc", std::nullopt},
      {"table_zstd.orc", arrow_common::COMPRESSION_ZSTD},
  };
  const auto expected = BuildSampleTable();

  for (const auto& c : cases) {
    SCOPED_TRACE(c.name);
    OrcArrowSink sink;
    auto sink_config = StageConfig(Uri(c.name));
    if (c.compression) {
      SetField(&sink_config, "write_options", "compression",
               arrow_common::Compression_Name(*c.compression));
    }
    ASSERT_TRUE(sink.configure(sink_config));
    Consume(sink, expected);
    ASSERT_EQ(TypeOf(Key(c.name)), arrow::fs::FileType::File) << "the sink wrote nothing";

    OrcArrowSource source;
    ASSERT_TRUE(source.configure(StageConfig(Uri(c.name))));
    auto table = ProduceTable(source);
    ASSERT_NE(table, nullptr);
    EXPECT_TRUE(table->Equals(*expected)) << table->ToString();
  }
}

TEST_F(ArrowS3Integration, JsonSourceReadsUploadedObjects) {
  const auto expected = BuildSampleTable();
  PutObject(Key("rows.jsonl"), kSampleJsonLines);
  PutObject(Key("rows.jsonl.gz"), kSampleJsonLines, arrow::Compression::GZIP);

  for (const char* name : {"rows.jsonl", "rows.jsonl.gz"}) {
    SCOPED_TRACE(name);
    JsonArrowSource source;
    ASSERT_TRUE(source.configure(StageConfig(Uri(name), arrow_common::COMPRESSION_AUTO)));
    auto table = ProduceTable(source);
    ASSERT_NE(table, nullptr);
    EXPECT_TRUE(table->Equals(*expected)) << table->ToString();
  }
}

// ---------------------------------------------------------------------------
// Failures: an error from configure / nothing written, never a crash
// ---------------------------------------------------------------------------

TEST_F(ArrowS3Integration, WrongSecretKeyIsRefused) {
  const std::string wrong = "not-the-secret-key";
  const auto table = BuildSampleTable();

  // Objects that exist, so a refusal can only be the signature.
  PutObject(Key("exists.csv"), "id,name\n1,alpha\n2,beta\n");
  PutObject(Key("exists.jsonl"), kSampleJsonLines);
  {
    ParquetArrowSink sink;
    ASSERT_TRUE(sink.configure(StageConfig(Uri("exists.parquet"))));
    Consume(sink, table);
    OrcArrowSink orc_sink;
    ASSERT_TRUE(orc_sink.configure(StageConfig(Uri("exists.orc"))));
    Consume(orc_sink, table);
  }
  ASSERT_EQ(TypeOf(Key("exists.parquet")), arrow::fs::FileType::File);
  ASSERT_EQ(TypeOf(Key("exists.orc")), arrow::fs::FileType::File);

  {
    CsvArrowSource source;
    EXPECT_FALSE(source.configure(StageConfig(Uri("exists.csv"), std::nullopt, wrong)));
  }
  {
    JsonArrowSource source;
    EXPECT_FALSE(source.configure(StageConfig(Uri("exists.jsonl"), std::nullopt, wrong)));
  }
  {
    ParquetArrowSource source;
    EXPECT_FALSE(source.configure(StageConfig(Uri("exists.parquet"), std::nullopt, wrong)));
  }
  {
    OrcArrowSource source;
    EXPECT_FALSE(source.configure(StageConfig(Uri("exists.orc"), std::nullopt, wrong)));
  }

  {
    CsvArrowSink sink;
    ASSERT_TRUE(sink.configure(StageConfig(Uri("denied.csv"), std::nullopt, wrong)));
    Consume(sink, table);
  }
  {
    ParquetArrowSink sink;
    ASSERT_TRUE(sink.configure(StageConfig(Uri("denied.parquet"), std::nullopt, wrong)));
    ConsumeRefused(sink, table);
  }
  {
    ParquetArrowSink sink;
    auto config = StageConfig(Uri("denied_dataset"), std::nullopt, wrong);
    AddParquetPartitionColumns(&config, {"id"});
    ASSERT_TRUE(sink.configure(config));
    Consume(sink, table);
  }
  {
    OrcArrowSink sink;
    ASSERT_TRUE(sink.configure(StageConfig(Uri("denied.orc"), std::nullopt, wrong)));
    Consume(sink, table);
  }
  for (const char* name : {"denied.csv", "denied.parquet", "denied_dataset", "denied.orc"}) {
    EXPECT_EQ(TypeOf(Key(name)), arrow::fs::FileType::NotFound) << name << " was written";
  }
}

TEST_F(ArrowS3Integration, MissingBucketIsAConfigureError) {
  const std::string missing = bucket_ + "-absent";
  ASSERT_EQ(TypeOf(missing), arrow::fs::FileType::NotFound);
  const auto uri = [&](const std::string& name) { return "s3://" + missing + "/" + name; };

  CsvArrowSource csv;
  EXPECT_FALSE(csv.configure(StageConfig(uri("t.csv"))));
  JsonArrowSource json;
  EXPECT_FALSE(json.configure(StageConfig(uri("t.jsonl"))));
  ParquetArrowSource parquet_file;
  EXPECT_FALSE(parquet_file.configure(StageConfig(uri("t.parquet"))));
  ParquetArrowSource parquet_dir;
  EXPECT_FALSE(parquet_dir.configure(StageConfig(uri("dataset"))));
  OrcArrowSource orc;
  EXPECT_FALSE(orc.configure(StageConfig(uri("t.orc"))));
}

// Arrow's CreateDir honours allow_bucket_creation (off unless configured), so
// a hive dataset write into a missing bucket fails before writing anything.
// Single-object writes are a plain PUT, and what happens then is up to the
// server: AWS answers NoSuchBucket, while SeaweedFS creates the bucket
// implicitly. Either way the sink must not crash.
TEST_F(ArrowS3Integration, SinksIntoAMissingBucketDoNotCrash) {
  const std::string missing = bucket_ + "-missing";
  ASSERT_EQ(TypeOf(missing), arrow::fs::FileType::NotFound);
  const auto uri = [&](const std::string& name) { return "s3://" + missing + "/" + name; };
  const auto table = BuildSampleTable();

  {
    ParquetArrowSink sink;
    auto config = StageConfig(uri("dataset"));
    AddParquetPartitionColumns(&config, {"id"});
    ASSERT_TRUE(sink.configure(config));
    Consume(sink, table);
  }
  EXPECT_EQ(TypeOf(missing), arrow::fs::FileType::NotFound)
      << "the dataset write created the bucket; allow_bucket_creation is off";

  {
    CsvArrowSink sink;
    ASSERT_TRUE(sink.configure(StageConfig(uri("t.csv"))));
    Consume(sink, table);
  }
  {
    ParquetArrowSink sink;
    ASSERT_TRUE(sink.configure(StageConfig(uri("t.parquet"))));
    ConsumeRefused(sink, table);
  }
  {
    OrcArrowSink sink;
    ASSERT_TRUE(sink.configure(StageConfig(uri("t.orc"))));
    Consume(sink, table);
  }

  // Remove the bucket SeaweedFS may have created.
  if (TypeOf(missing) != arrow::fs::FileType::NotFound) {
    auto status = admin_->DeleteDirContents(missing, /*missing_dir_ok=*/true);
    if (status.ok()) {
      status = admin_->DeleteDir(missing);
    }
    EXPECT_TRUE(status.ok()) << "deleting " << missing << ": " << status.ToString();
  }
}

TEST_F(ArrowS3Integration, MissingObjectIsAConfigureError) {
  CsvArrowSource csv;
  EXPECT_FALSE(csv.configure(StageConfig(Uri("missing.csv"))));
  CsvArrowSource csv_gz;
  EXPECT_FALSE(
      csv_gz.configure(StageConfig(Uri("missing.csv.gz"), arrow_common::COMPRESSION_AUTO)));
  JsonArrowSource json;
  EXPECT_FALSE(json.configure(StageConfig(Uri("missing.jsonl"))));
  ParquetArrowSource parquet_file;
  EXPECT_FALSE(parquet_file.configure(StageConfig(Uri("missing.parquet"))));
  ParquetArrowSource parquet_dir;
  EXPECT_FALSE(parquet_dir.configure(StageConfig(Uri("missing_dataset"))));
  OrcArrowSource orc;
  EXPECT_FALSE(orc.configure(StageConfig(Uri("missing.orc"))));

  // A source that failed to configure produces nothing.
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  EXPECT_FALSE(csv.produce(ctx, payload));
}
