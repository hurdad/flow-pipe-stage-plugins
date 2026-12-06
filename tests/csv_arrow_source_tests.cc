#include <arrow/io/compressed.h>
#include <arrow/util/compression.h>

#include <atomic>
#include <fstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "arrow_common.pb.h"
#include "arrow_stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_csv_arrow_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_csv_arrow_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_csv_arrow_source
#include "stages/csv_arrow_source/csv_arrow_source.cc"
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

TEST(CsvArrowSourceTest, ReadsCsvToArrowTable) {
  auto path = MakeTempPath("input.csv");
  std::ofstream output(path);
  output << "id,name\n1,alpha\n2,beta\n";
  output.close();

  CsvArrowSource stage;
  auto config = BuildPathConfig(path);

  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));

  auto table = ReadTableFromPayload(payload);
  auto expected = BuildSampleTable();
  EXPECT_TRUE(table->Equals(*expected));
}

TEST(CsvArrowSourceTest, ReadsCompressedCsvToArrowTable) {
  auto expected = BuildSampleTable();
  const std::string contents = "id,name\n1,alpha\n2,beta\n";
  bool ran_case = false;

  for (const auto& test_case : CompressionCases()) {
    SCOPED_TRACE(test_case.name);
    if (!arrow::util::Codec::IsAvailable(test_case.arrow_compression)) {
      continue;
    }
    ran_case = true;

    auto path = MakeTempPath(std::string("input_") + test_case.name + ".csv");
    WriteCompressedFile(path, test_case.arrow_compression, contents);

    CsvArrowSource stage;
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

TEST(CsvArrowSourceTest, AppliesEveryReadParseAndConvertOption) {
  auto path = MakeTempPath("options.csv");
  std::ofstream(path) << "header to skip\n'1';'alpha'\n\n'2';'beta'\n";

  CsvArrowSource stage;
  EXPECT_EQ(stage.name(), "csv_arrow_source");
  ASSERT_TRUE(stage.configure(ConfigFromJson(R"({
    "read_options": {
      "use_threads": false,
      "block_size": 1048576,
      "skip_rows": 1,
      "skip_rows_after_names": 0,
      "autogenerate_column_names": false,
      "column_names": ["id", "name"]
    },
    "parse_options": {
      "delimiter": ";",
      "quoting": true,
      "quote_char": "'",
      "double_quote": true,
      "escaping": true,
      "escape_char": "\\",
      "newlines_in_values": false,
      "ignore_empty_lines": true
    },
    "convert_options": {
      "check_utf8": true,
      "column_types": {"id": {"type": "DATA_TYPE_INT64"}, "name": {"type": "DATA_TYPE_STRING"}},
      "null_values": ["NA"],
      "true_values": ["yes"],
      "false_values": ["no"],
      "strings_can_be_null": false,
      "quoted_strings_can_be_null": false,
      "auto_dict_encode": false,
      "auto_dict_max_cardinality": 10,
      "decimal_point": ".",
      "include_columns": ["id", "name"],
      "include_missing_columns": false
    }
  })",
                                             path)));

  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));
  EXPECT_TRUE(ReadTableFromPayload(payload)->Equals(*BuildSampleTable()));
}

TEST(CsvArrowSourceTest, EmptyOptionBlocksKeepArrowDefaults) {
  auto path = MakeTempPath("defaults.csv");
  std::ofstream(path) << "id,name\n1,alpha\n2,beta\n";
  CsvArrowSource stage;
  ASSERT_TRUE(stage.configure(
      ConfigFromJson(R"({"read_options": {}, "parse_options": {}, "convert_options": {}})", path)));
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));
  EXPECT_TRUE(ReadTableFromPayload(payload)->Equals(*BuildSampleTable()));
}

TEST(CsvArrowSourceTest, EmitsRecordBatchesUntilExhausted) {
  auto path = MakeTempPath("batches.csv");
  {
    std::ofstream out(path);
    out << "id,name\n";
    for (int i = 0; i < 2000; ++i) {
      out << i << ",row" << i << "\n";
    }
  }
  CsvArrowSource stage;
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
  EXPECT_GT(batches, 1) << "a small block size gives several batches";
}

TEST(CsvArrowSourceTest, RecordBatchesAreReadLazily) {
  // A bad value far into the file: the whole file used to be read in
  // configure(), so configure() failed. Streaming, configure() only reads
  // the first block; the batches before the bad row come out, then produce()
  // throws so the flow fails instead of ending as if the file were complete.
  auto path = MakeTempPath("lazy.csv");
  {
    std::ofstream out(path);
    out << "id,name\n";
    for (int i = 0; i < 5000; ++i) {
      out << i << ",row" << i << "\n";
    }
    out << "not-a-number,bad\n";
  }
  CsvArrowSource stage;
  ASSERT_TRUE(stage.configure(ConfigFromJson(
      R"({"output_type": "OUTPUT_TYPE_RECORD_BATCH",
          "read_options": {"use_threads": false, "block_size": 4096},
          "convert_options": {"column_types": {"id": {"type": "DATA_TYPE_INT64"}}}})",
      path)));

  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  int64_t rows = 0;
  bool threw = false;
  try {
    while (stage.produce(ctx, payload)) {
      rows += ReadTableFromPayload(payload)->num_rows();
    }
  } catch (const std::runtime_error& ex) {
    threw = true;
    EXPECT_NE(std::string(ex.what()).find("not-a-number"), std::string::npos) << ex.what();
  }
  EXPECT_TRUE(threw);
  EXPECT_GT(rows, 0) << "batches before the bad row are emitted";
  EXPECT_LT(rows, 5000);
}

TEST(CsvArrowSourceTest, RecordBatchStreamEndsAndRestartsOnReconfigure) {
  auto path = MakeTempPath("restart.csv");
  std::ofstream(path) << "id,name\n1,alpha\n2,beta\n";
  const auto config = ConfigFromJson(R"({"output_type": "OUTPUT_TYPE_RECORD_BATCH"})", path);
  CsvArrowSource stage;
  ASSERT_TRUE(stage.configure(config));
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));
  EXPECT_EQ(ReadTableFromPayload(payload)->num_rows(), 2);
  EXPECT_FALSE(stage.produce(ctx, payload));
  EXPECT_FALSE(stage.produce(ctx, payload)) << "stays exhausted";

  ASSERT_TRUE(stage.configure(config));
  ASSERT_TRUE(stage.produce(ctx, payload)) << "reconfigure reopens the file";
  EXPECT_EQ(ReadTableFromPayload(payload)->num_rows(), 2);
}

TEST(CsvArrowSourceTest, ConfigureFailures) {
  auto good = MakeTempPath("good.csv");
  std::ofstream(good) << "id,name\n1,alpha\n";
  CsvArrowSource stage;

  EXPECT_FALSE(stage.configure(ConfigFromJson("{}"))) << "path is required";
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"no_such_field": 1})", good)));
  EXPECT_FALSE(stage.configure(ConfigFromJson(
      R"({"convert_options": {"column_types": {"id": {"type": "DATA_TYPE_UNSPECIFIED"}}}})", good)))
      << "a column type must be specified";
  EXPECT_FALSE(stage.configure(
      ConfigFromJson(R"({"path": "not-a-uri", "common": {"filesystem": "FILE_SYSTEM_S3"}})")))
      << "unresolvable filesystem";
  EXPECT_FALSE(stage.configure(BuildPathConfig(MakeTempPath("missing.csv")))) << "no such file";
  EXPECT_FALSE(
      stage.configure(ConfigFromJson(R"({"common": {"compression": "COMPRESSION_LZO"}})", good)))
      << "Arrow has no LZO codec";
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"read_options": {"block_size": 0}})", good)))
      << "the reader refuses a zero block size";
  EXPECT_FALSE(stage.configure(ConfigFromJson(
      R"({"convert_options": {"column_types": {"name": {"type": "DATA_TYPE_INT64"}}}})", good)))
      << "\"alpha\" is not an int64";
}

TEST(CsvArrowSourceTest, ProduceWithoutTableOrAfterStop) {
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  CsvArrowSource unconfigured;
  EXPECT_FALSE(unconfigured.produce(ctx, payload));

  auto path = MakeTempPath("stop.csv");
  std::ofstream(path) << "id,name\n1,alpha\n";
  CsvArrowSource stage;
  ASSERT_TRUE(stage.configure(BuildPathConfig(path)));
  std::atomic<bool> stop_flag{true};  // a default StopToken has no flag to set
  flowpipe::StageContext stopped;
  stopped.stop = flowpipe::StopToken(&stop_flag);
  EXPECT_FALSE(stage.produce(stopped, payload));
  ASSERT_TRUE(stage.produce(ctx, payload));
  EXPECT_FALSE(stage.produce(ctx, payload)) << "the table is emitted once";
}

TEST(CsvArrowSourceTest, PluginEntryPointsCreateAndDestroy) {
  flowpipe::IStage* stage = flowpipe_create_stage_csv_arrow_source();
  ASSERT_NE(stage, nullptr);
  EXPECT_EQ(stage->name(), "csv_arrow_source");
  flowpipe_destroy_stage_csv_arrow_source(stage);
}
