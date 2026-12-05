#include <arrow/io/compressed.h>
#include <arrow/util/compression.h>

#include <atomic>
#include <fstream>
#include <string>
#include <vector>

#include "arrow_common.pb.h"
#include "arrow_stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_json_arrow_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_json_arrow_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_json_arrow_source
#include "stages/json_arrow_source/json_arrow_source.cc"
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

using flowpipe_stage_tests::BuildPathConfig;
using flowpipe_stage_tests::BuildPathConfigWithCompression;
using flowpipe_stage_tests::BuildSampleTable;
using flowpipe_stage_tests::ConfigFromJson;
using flowpipe_stage_tests::MakeTempPath;
using flowpipe_stage_tests::ReadTableFromPayload;

namespace {
struct CompressionCase {
  flowpipe::v1::arrow::common::Compression config_compression;
  arrow::Compression::type arrow_compression;
  const char* name;
};

std::vector<CompressionCase> CompressionCases() {
  return {
      {flowpipe::v1::arrow::common::COMPRESSION_GZIP, arrow::Compression::GZIP, "gzip"},
      {flowpipe::v1::arrow::common::COMPRESSION_ZSTD, arrow::Compression::ZSTD, "zstd"},
  };
}

void WriteCompressedFile(const std::filesystem::path& path, arrow::Compression::type compression,
                         const std::string& contents) {
  auto codec_result = arrow::util::Codec::Create(compression);
  ASSERT_TRUE(codec_result.ok());
  auto codec = std::move(codec_result).ValueOrDie();

  auto output_result = arrow::io::FileOutputStream::Open(path.string());
  ASSERT_TRUE(output_result.ok());
  auto output_stream = *output_result;

  auto compressed_result = arrow::io::CompressedOutputStream::Make(codec.get(), output_stream);
  ASSERT_TRUE(compressed_result.ok());
  auto compressed_stream = *compressed_result;

  ASSERT_TRUE(
      compressed_stream->Write(contents.data(), static_cast<int64_t>(contents.size())).ok());
  ASSERT_TRUE(compressed_stream->Close().ok());
  ASSERT_TRUE(output_stream->Close().ok());
}
}  // namespace

TEST(JsonArrowSourceTest, ReadsJsonToArrowTable) {
  auto path = MakeTempPath("input.json");
  std::ofstream output(path);
  output << R"({"id":1,"name":"alpha"})" << "\n"
         << R"({"id":2,"name":"beta"})" << "\n";
  output.close();

  JsonArrowSource stage;
  auto config = BuildPathConfig(path);

  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));

  auto table = ReadTableFromPayload(payload);
  auto expected = BuildSampleTable();
  EXPECT_TRUE(table->Equals(*expected));
}

TEST(JsonArrowSourceTest, ReadsCompressedJsonToArrowTable) {
  auto expected = BuildSampleTable();
  const std::string contents = R"({"id":1,"name":"alpha"})"
                               "\n"
                               R"({"id":2,"name":"beta"})"
                               "\n";
  bool ran_case = false;

  for (const auto& test_case : CompressionCases()) {
    SCOPED_TRACE(test_case.name);
    if (!arrow::util::Codec::IsAvailable(test_case.arrow_compression)) {
      continue;
    }
    ran_case = true;

    auto path = MakeTempPath(std::string("input_") + test_case.name + ".json");
    WriteCompressedFile(path, test_case.arrow_compression, contents);

    JsonArrowSource stage;
    auto config = BuildPathConfigWithCompression(path, test_case.config_compression);

    ASSERT_TRUE(stage.configure(config));

    flowpipe::StageContext ctx;
    flowpipe::Payload payload;
    ASSERT_TRUE(stage.produce(ctx, payload));

    auto table = ReadTableFromPayload(payload);
    EXPECT_TRUE(table->Equals(*expected));
  }

  if (!ran_case) {
    GTEST_SKIP() << "No compression codecs available";
  }
}

namespace {
void WriteJsonLines(const std::filesystem::path& path, const std::string& contents) {
  std::ofstream(path) << contents;
}

// explicit_schema is a protobuf map, so its column order is not the order in
// the config; compare by name.
void ExpectSampleColumns(const std::shared_ptr<arrow::Table>& table) {
  auto expected = BuildSampleTable();
  ASSERT_EQ(table->num_rows(), expected->num_rows());
  for (const auto& name : {"id", "name"}) {
    auto column = table->GetColumnByName(name);
    ASSERT_NE(column, nullptr) << name;
    EXPECT_TRUE(column->Equals(expected->GetColumnByName(name))) << name;
  }
}
}  // namespace

TEST(JsonArrowSourceTest, ExplicitSchemaIgnoresUnexpectedFields) {
  auto path = MakeTempPath("ignore.json");
  WriteJsonLines(path, R"({"id": 1, "name": "alpha", "extra": true}
{"id": 2, "name": "beta", "extra": false}
)");
  JsonArrowSource stage;
  EXPECT_EQ(stage.name(), "json_arrow_source");
  ASSERT_TRUE(stage.configure(ConfigFromJson(R"({
    "read_options": {"use_threads": false, "block_size": 1048576},
    "parse_options": {
      "newlines_in_values": false,
      "unexpected_field_behavior": "UNEXPECTED_FIELD_BEHAVIOR_IGNORE",
      "explicit_schema": {"id": {"type": "DATA_TYPE_INT64"}, "name": {"type": "DATA_TYPE_STRING"}}
    }
  })",
                                             path)));
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));
  auto table = ReadTableFromPayload(payload);
  EXPECT_EQ(table->num_columns(), 2) << "extra is ignored";
  ExpectSampleColumns(table);
}

TEST(JsonArrowSourceTest, InferTypeKeepsUnexpectedFields) {
  auto path = MakeTempPath("infer.json");
  WriteJsonLines(path, R"({"id": 1, "name": "alpha", "extra": true}
{"id": 2, "name": "beta", "extra": false}
)");
  JsonArrowSource stage;
  ASSERT_TRUE(stage.configure(ConfigFromJson(R"({
    "parse_options": {
      "unexpected_field_behavior": "UNEXPECTED_FIELD_BEHAVIOR_INFER_TYPE",
      "explicit_schema": {"id": {"type": "DATA_TYPE_INT64"}}
    }
  })",
                                             path)));
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));
  auto table = ReadTableFromPayload(payload);
  EXPECT_EQ(table->num_columns(), 3);
  ExpectSampleColumns(table);
}

TEST(JsonArrowSourceTest, ErrorBehaviourRefusesUnexpectedFields) {
  auto path = MakeTempPath("error.json");
  WriteJsonLines(path, R"({"id": 1, "name": "alpha", "extra": true}
)");
  JsonArrowSource stage;
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({
    "parse_options": {
      "unexpected_field_behavior": "UNEXPECTED_FIELD_BEHAVIOR_ERROR",
      "explicit_schema": {"id": {"type": "DATA_TYPE_INT64"}, "name": {"type": "DATA_TYPE_STRING"}}
    }
  })",
                                              path)));
}

TEST(JsonArrowSourceTest, EmitsRecordBatchesUntilExhausted) {
  auto path = MakeTempPath("batches.json");
  {
    std::ofstream out(path);
    for (int i = 0; i < 2000; ++i) {
      out << R"({"id": )" << i << R"(, "name": "row)" << i << "\"}\n";
    }
  }
  JsonArrowSource stage;
  ASSERT_TRUE(stage.configure(ConfigFromJson(
      R"({"output_type": "OUTPUT_TYPE_RECORD_BATCH",
          "read_options": {"use_threads": false, "block_size": 4096}})",
      path)));
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  int64_t rows = 0;
  int batches = 0;
  while (stage.produce(ctx, payload)) {
    rows += ReadTableFromPayload(payload)->num_rows();
    ++batches;
  }
  EXPECT_EQ(rows, 2000);
  EXPECT_GT(batches, 1);
}

TEST(JsonArrowSourceTest, ConfigureFailures) {
  auto good = MakeTempPath("good.json");
  WriteJsonLines(good, "{\"id\": 1, \"name\": \"alpha\"}\n");
  JsonArrowSource stage;

  EXPECT_FALSE(stage.configure(ConfigFromJson("{}"))) << "path is required";
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"no_such_field": 1})", good)));
  EXPECT_FALSE(stage.configure(ConfigFromJson(
      R"({"parse_options": {"explicit_schema": {"id": {"type": "DATA_TYPE_UNSPECIFIED"}}}})",
      good)))
      << "a column type must be specified";
  EXPECT_FALSE(stage.configure(
      ConfigFromJson(R"({"path": "not-a-uri", "common": {"filesystem": "FILE_SYSTEM_S3"}})")))
      << "unresolvable filesystem";
  EXPECT_FALSE(stage.configure(BuildPathConfig(MakeTempPath("missing.json")))) << "no such file";
  EXPECT_FALSE(
      stage.configure(ConfigFromJson(R"({"common": {"compression": "COMPRESSION_LZO"}})", good)))
      << "Arrow has no LZO codec";
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"read_options": {"block_size": 0}})", good)))
      << "the reader refuses a zero block size";

  auto malformed = MakeTempPath("malformed.json");
  WriteJsonLines(malformed, "{\"id\": 1, \"name\": \n");
  EXPECT_FALSE(stage.configure(BuildPathConfig(malformed))) << "malformed JSON";
}

TEST(JsonArrowSourceTest, ProduceWithoutTableOrAfterStop) {
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  JsonArrowSource unconfigured;
  EXPECT_FALSE(unconfigured.produce(ctx, payload));

  auto path = MakeTempPath("stop.json");
  WriteJsonLines(path, "{\"id\": 1, \"name\": \"alpha\"}\n");
  JsonArrowSource stage;
  ASSERT_TRUE(stage.configure(BuildPathConfig(path)));
  std::atomic<bool> stop_flag{true};  // a default StopToken has no flag to set
  flowpipe::StageContext stopped;
  stopped.stop = flowpipe::StopToken(&stop_flag);
  EXPECT_FALSE(stage.produce(stopped, payload));
  ASSERT_TRUE(stage.produce(ctx, payload));
  EXPECT_FALSE(stage.produce(ctx, payload)) << "the table is emitted once";
}

TEST(JsonArrowSourceTest, PluginEntryPointsCreateAndDestroy) {
  flowpipe::IStage* stage = flowpipe_create_stage_json_arrow_source();
  ASSERT_NE(stage, nullptr);
  EXPECT_EQ(stage->name(), "json_arrow_source");
  flowpipe_destroy_stage_json_arrow_source(stage);
}
