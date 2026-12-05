#include <arrow/array/util.h>
#include <arrow/csv/api.h>
#include <arrow/io/compressed.h>
#include <arrow/util/compression.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <sstream>
#include <string>
#include <vector>

#include "arrow_common.pb.h"
#include "arrow_stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_csv_arrow_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_csv_arrow_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_csv_arrow_sink
#include "stages/csv_arrow_sink/csv_arrow_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

using flowpipe_stage_tests::BuildPathConfig;
using flowpipe_stage_tests::BuildPathConfigWithCompression;
using flowpipe_stage_tests::BuildSampleTable;
using flowpipe_stage_tests::ConfigFromJson;
using flowpipe_stage_tests::GarbagePayload;
using flowpipe_stage_tests::MakeTempPath;
using flowpipe_stage_tests::SerializeTablePayload;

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
}  // namespace

TEST(CsvArrowSinkTest, WritesArrowTableToCsv) {
  auto path = MakeTempPath("output.csv");
  auto expected = BuildSampleTable();

  CsvArrowSink stage;
  auto config = BuildPathConfig(path);

  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  auto payload = SerializeTablePayload(expected);
  stage.consume(ctx, payload);

  auto input_result = arrow::io::ReadableFile::Open(path.string());
  ASSERT_TRUE(input_result.ok());

  arrow::io::IOContext io_context = arrow::io::default_io_context();
  auto reader_result = arrow::csv::TableReader::Make(
      io_context, *input_result, arrow::csv::ReadOptions::Defaults(),
      arrow::csv::ParseOptions::Defaults(), arrow::csv::ConvertOptions::Defaults());
  ASSERT_TRUE(reader_result.ok());

  auto table_result = (*reader_result)->Read();
  ASSERT_TRUE(table_result.ok());

  EXPECT_TRUE((*table_result)->Equals(*expected));
}

TEST(CsvArrowSinkTest, WritesCompressedCsv) {
  auto expected = BuildSampleTable();
  bool ran_case = false;

  for (const auto& test_case : CompressionCases()) {
    SCOPED_TRACE(test_case.name);
    if (!arrow::util::Codec::IsAvailable(test_case.arrow_compression)) {
      continue;
    }
    ran_case = true;

    auto path = MakeTempPath(std::string("output_") + test_case.name + ".csv");

    CsvArrowSink stage;
    auto config = BuildPathConfigWithCompression(path, test_case.config_compression);

    ASSERT_TRUE(stage.configure(config));

    flowpipe::StageContext ctx;
    auto payload = SerializeTablePayload(expected);
    stage.consume(ctx, payload);

    auto input_result = arrow::io::ReadableFile::Open(path.string());
    ASSERT_TRUE(input_result.ok());

    auto codec_result = arrow::util::Codec::Create(test_case.arrow_compression);
    ASSERT_TRUE(codec_result.ok());
    auto codec = std::move(codec_result).ValueOrDie();

    auto compressed_result = arrow::io::CompressedInputStream::Make(codec.get(), *input_result);
    ASSERT_TRUE(compressed_result.ok());
    auto compressed_stream = *compressed_result;

    arrow::io::IOContext io_context = arrow::io::default_io_context();
    auto reader_result = arrow::csv::TableReader::Make(
        io_context, compressed_stream, arrow::csv::ReadOptions::Defaults(),
        arrow::csv::ParseOptions::Defaults(), arrow::csv::ConvertOptions::Defaults());
    ASSERT_TRUE(reader_result.ok());

    auto table_result = (*reader_result)->Read();
    ASSERT_TRUE(table_result.ok());

    EXPECT_TRUE((*table_result)->Equals(*expected));
  }

  if (!ran_case) {
    GTEST_SKIP() << "No compression codecs available";
  }
}

namespace {
std::string ReadFileText(const std::filesystem::path& path) {
  std::ifstream input(path, std::ios::binary);
  std::stringstream contents;
  contents << input.rdbuf();
  return contents.str();
}
}  // namespace

TEST(CsvArrowSinkTest, AppliesEveryWriteOption) {
  auto path = MakeTempPath("options.csv");
  CsvArrowSink stage;
  EXPECT_EQ(stage.name(), "csv_arrow_sink");
  ASSERT_TRUE(stage.configure(ConfigFromJson(R"({
    "write_options": {
      "include_header": true,
      "batch_size": 1,
      "delimiter": ";",
      "null_string": "NULL",
      "eol": "\r\n",
      "quoting_style": "QUOTING_STYLE_ALL_VALID",
      "quoting_header": "QUOTING_STYLE_NONE"
    }
  })",
                                             path)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, SerializeTablePayload(BuildSampleTable()));

  const auto text = ReadFileText(path);
  EXPECT_NE(text.find("id;name\r\n"), std::string::npos) << text;
  EXPECT_NE(text.find("\"alpha\""), std::string::npos) << text;
  EXPECT_NE(text.find("\"beta\"\r\n"), std::string::npos) << text;
}

TEST(CsvArrowSinkTest, NoHeaderAndNoQuoting) {
  auto path = MakeTempPath("bare.csv");
  CsvArrowSink stage;
  ASSERT_TRUE(stage.configure(ConfigFromJson(R"({
    "write_options": {
      "include_header": false,
      "quoting_style": "QUOTING_STYLE_NONE",
      "quoting_header": "QUOTING_STYLE_NEEDED"
    }
  })",
                                             path)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, SerializeTablePayload(BuildSampleTable()));
  EXPECT_EQ(ReadFileText(path), "1,alpha\n2,beta\n");
}

TEST(CsvArrowSinkTest, AppendAddsToTheFile) {
  auto path = MakeTempPath("append.csv");
  CsvArrowSink stage;
  ASSERT_TRUE(stage.configure(
      ConfigFromJson(R"({"append": true, "write_options": {"include_header": false}})", path)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, SerializeTablePayload(BuildSampleTable()));
  stage.consume(ctx, SerializeTablePayload(BuildSampleTable()));
  // Each payload is appended (the default QUOTING_STYLE_NEEDED quotes strings).
  EXPECT_EQ(ReadFileText(path), "1,\"alpha\"\n2,\"beta\"\n1,\"alpha\"\n2,\"beta\"\n");
}

TEST(CsvArrowSinkTest, ConfigureRejectsMissingPathAndUnknownFields) {
  CsvArrowSink stage;
  EXPECT_FALSE(stage.configure(ConfigFromJson("{}")));
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"path": "x.csv", "no_such_field": 1})")));
}

TEST(CsvArrowSinkTest, SkipsWhenStoppedEmptyOrUnreadable) {
  auto path = MakeTempPath("skipped.csv");
  CsvArrowSink stage;
  ASSERT_TRUE(stage.configure(BuildPathConfig(path)));

  std::atomic<bool> stop_flag{true};  // a default StopToken has no flag to set
  flowpipe::StageContext stopped;
  stopped.stop = flowpipe::StopToken(&stop_flag);
  stage.consume(stopped, SerializeTablePayload(BuildSampleTable()));
  EXPECT_FALSE(std::filesystem::exists(path));

  flowpipe::StageContext ctx;
  stage.consume(ctx, flowpipe::Payload{});
  EXPECT_FALSE(std::filesystem::exists(path));
  stage.consume(ctx, GarbagePayload());
  EXPECT_FALSE(std::filesystem::exists(path));
}

TEST(CsvArrowSinkTest, FailuresAreLoggedNotThrown) {
  flowpipe::StageContext ctx;
  auto payload = SerializeTablePayload(BuildSampleTable());

  CsvArrowSink unresolvable;
  ASSERT_TRUE(unresolvable.configure(
      ConfigFromJson(R"({"path": "not-a-uri", "common": {"filesystem": "FILE_SYSTEM_S3"}})")));
  EXPECT_NO_THROW(unresolvable.consume(ctx, payload));

  auto dir = MakeTempPath("a_directory");
  std::filesystem::create_directories(dir);
  CsvArrowSink unopenable;
  ASSERT_TRUE(unopenable.configure(BuildPathConfig(dir)));
  EXPECT_NO_THROW(unopenable.consume(ctx, payload));

  auto lzo_path = MakeTempPath("lzo.csv");
  CsvArrowSink lzo;
  ASSERT_TRUE(
      lzo.configure(ConfigFromJson(R"({"common": {"compression": "COMPRESSION_LZO"}})", lzo_path)));
  EXPECT_NO_THROW(lzo.consume(ctx, payload));

  // The CSV writer cannot render a list column.
  auto list_path = MakeTempPath("list.csv");
  auto list_array = arrow::MakeArrayOfNull(arrow::list(arrow::int64()), 2).ValueOrDie();
  auto list_table = arrow::Table::Make(
      arrow::schema({arrow::field("values", arrow::list(arrow::int64()))}), {list_array});
  CsvArrowSink unwritable;
  ASSERT_TRUE(unwritable.configure(BuildPathConfig(list_path)));
  EXPECT_NO_THROW(unwritable.consume(ctx, SerializeTablePayload(list_table)));
}

TEST(CsvArrowSinkTest, PluginEntryPointsCreateAndDestroy) {
  flowpipe::IStage* stage = flowpipe_create_stage_csv_arrow_sink();
  ASSERT_NE(stage, nullptr);
  EXPECT_EQ(stage->name(), "csv_arrow_sink");
  flowpipe_destroy_stage_csv_arrow_sink(stage);
}
