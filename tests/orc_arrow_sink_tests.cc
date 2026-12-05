#include <arrow/adapters/orc/adapter.h>
#include <arrow/array/builder_primitive.h>
#include <arrow/io/file.h>

#include <atomic>
#include <filesystem>
#include <string>

#include "arrow_stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_orc_arrow_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_orc_arrow_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_orc_arrow_sink
#include "stages/orc_arrow_sink/orc_arrow_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

using flowpipe_stage_tests::BuildPathConfig;
using flowpipe_stage_tests::BuildSampleTable;
using flowpipe_stage_tests::ConfigFromJson;
using flowpipe_stage_tests::GarbagePayload;
using flowpipe_stage_tests::MakeTempPath;
using flowpipe_stage_tests::SerializeTablePayload;

namespace {

std::shared_ptr<arrow::Table> ReadOrcFile(const std::filesystem::path& path) {
  auto input = arrow::io::ReadableFile::Open(path.string());
  EXPECT_TRUE(input.ok()) << input.status().ToString();
  if (!input.ok()) {
    return nullptr;
  }
  auto reader = arrow::adapters::orc::ORCFileReader::Open(*input, arrow::default_memory_pool());
  EXPECT_TRUE(reader.ok()) << reader.status().ToString();
  if (!reader.ok()) {
    return nullptr;
  }
  auto table = (*reader)->Read();
  EXPECT_TRUE(table.ok()) << table.status().ToString();
  return table.ok() ? *table : nullptr;
}

}  // namespace

TEST(OrcArrowSinkTest, WritesArrowTableToOrc) {
  auto path = MakeTempPath("output.orc");
  auto expected = BuildSampleTable();

  OrcArrowSink stage;
  EXPECT_EQ(stage.name(), "orc_arrow_sink");
  ASSERT_TRUE(stage.configure(BuildPathConfig(path)));

  flowpipe::StageContext ctx;
  stage.consume(ctx, SerializeTablePayload(expected));

  auto table = ReadOrcFile(path);
  ASSERT_NE(table, nullptr);
  EXPECT_TRUE(table->Equals(*expected));
}

TEST(OrcArrowSinkTest, AppliesEveryWriteOption) {
  auto expected = BuildSampleTable();
  // Every compression the config can name: the ORC writer supports some of
  // them (the rest fail at write time and leave no readable file), and each
  // must reach the writer without crashing.
  const char* compressions[] = {
      "COMPRESSION_AUTO", "COMPRESSION_UNCOMPRESSED", "COMPRESSION_SNAPPY",
      "COMPRESSION_GZIP", "COMPRESSION_BROTLI",       "COMPRESSION_ZSTD",
      "COMPRESSION_LZ4",  "COMPRESSION_LZ4_FRAME",    "COMPRESSION_LZO",
      "COMPRESSION_BZ2",
  };
  for (const char* compression : compressions) {
    SCOPED_TRACE(compression);
    auto path = MakeTempPath(std::string("options_") + compression + ".orc");
    auto config = ConfigFromJson(std::string(R"({
      "write_options": {
        "batch_size": 512,
        "file_version": {"major_version": 0, "minor_version": 12},
        "stripe_size": 1048576,
        "compression": ")") + compression +
                                     R"(",
        "compression_block_size": 65536,
        "compression_strategy": "COMPRESSION_STRATEGY_COMPRESSION",
        "row_index_stride": 1000,
        "padding_tolerance": 0.1,
        "dictionary_key_size_threshold": 0.5,
        "bloom_filter_columns": [0],
        "bloom_filter_fpp": 0.01
      }
    })",
                                 path);
    OrcArrowSink stage;
    ASSERT_TRUE(stage.configure(config));
    flowpipe::StageContext ctx;
    stage.consume(ctx, SerializeTablePayload(expected));

    const std::string name = compression;
    if (name == "COMPRESSION_AUTO" || name == "COMPRESSION_UNCOMPRESSED" ||
        name == "COMPRESSION_SNAPPY" || name == "COMPRESSION_ZSTD" || name == "COMPRESSION_GZIP") {
      auto table = ReadOrcFile(path);
      ASSERT_NE(table, nullptr);
      EXPECT_TRUE(table->Equals(*expected));
    }
  }
}

TEST(OrcArrowSinkTest, SpeedStrategyAndDefaultsWrite) {
  auto path = MakeTempPath("speed.orc");
  auto expected = BuildSampleTable();
  OrcArrowSink stage;
  ASSERT_TRUE(stage.configure(ConfigFromJson(
      R"({"write_options": {"compression_strategy": "COMPRESSION_STRATEGY_SPEED"}})", path)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, SerializeTablePayload(expected));
  auto table = ReadOrcFile(path);
  ASSERT_NE(table, nullptr);
  EXPECT_TRUE(table->Equals(*expected));
}

TEST(OrcArrowSinkTest, ConfigureRejectsMissingPathAndUnknownFields) {
  OrcArrowSink stage;
  EXPECT_FALSE(stage.configure(ConfigFromJson("{}")));
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"path": "x.orc", "no_such_field": 1})")));
}

TEST(OrcArrowSinkTest, SkipsWhenStoppedEmptyOrUnreadable) {
  auto path = MakeTempPath("skipped.orc");
  OrcArrowSink stage;
  ASSERT_TRUE(stage.configure(BuildPathConfig(path)));

  std::atomic<bool> stop_flag{true};  // a default StopToken has no flag to set
  flowpipe::StageContext stopped;
  stopped.stop = flowpipe::StopToken(&stop_flag);
  stage.consume(stopped, SerializeTablePayload(BuildSampleTable()));
  EXPECT_FALSE(std::filesystem::exists(path)) << "stop requested: nothing written";

  flowpipe::StageContext ctx;
  stage.consume(ctx, flowpipe::Payload{});
  EXPECT_FALSE(std::filesystem::exists(path)) << "empty payload: nothing written";

  stage.consume(ctx, GarbagePayload());
  EXPECT_FALSE(std::filesystem::exists(path)) << "not an IPC stream: nothing written";
}

TEST(OrcArrowSinkTest, FilesystemAndOpenFailuresAreLoggedNotThrown) {
  flowpipe::StageContext ctx;
  auto payload = SerializeTablePayload(BuildSampleTable());

  // FILE_SYSTEM_S3 with a path that is not a URI cannot be resolved.
  OrcArrowSink unresolvable;
  ASSERT_TRUE(unresolvable.configure(
      ConfigFromJson(R"({"path": "not-a-uri", "common": {"filesystem": "FILE_SYSTEM_S3"}})")));
  unresolvable.consume(ctx, payload);

  // A directory cannot be opened as an output file.
  auto dir = MakeTempPath("a_directory");
  std::filesystem::create_directories(dir);
  OrcArrowSink unopenable;
  ASSERT_TRUE(unopenable.configure(BuildPathConfig(dir)));
  unopenable.consume(ctx, payload);
  EXPECT_TRUE(std::filesystem::is_directory(dir));
}

TEST(OrcArrowSinkTest, UnsupportedColumnTypeIsLoggedNotThrown) {
  // The ORC writer has no mapping for a null-typed column; the failure is
  // logged and the stage carries on.
  auto path = MakeTempPath("null_column.orc");
  auto schema = arrow::schema({arrow::field("nothing", arrow::null())});
  auto table = arrow::Table::Make(schema, {std::make_shared<arrow::NullArray>(2)});
  OrcArrowSink stage;
  ASSERT_TRUE(stage.configure(BuildPathConfig(path)));
  flowpipe::StageContext ctx;
  EXPECT_NO_THROW(stage.consume(ctx, SerializeTablePayload(table)));
}

TEST(OrcArrowSinkTest, PluginEntryPointsCreateAndDestroy) {
  flowpipe::IStage* stage = flowpipe_create_stage_orc_arrow_sink();
  ASSERT_NE(stage, nullptr);
  EXPECT_EQ(stage->name(), "orc_arrow_sink");
  flowpipe_destroy_stage_orc_arrow_sink(stage);
}
