#include <arrow/adapters/orc/adapter.h>
#include <arrow/io/file.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <string>

#include "arrow_stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_orc_arrow_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_orc_arrow_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_orc_arrow_source
#include "stages/orc_arrow_source/orc_arrow_source.cc"
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

using flowpipe_stage_tests::BuildPathConfig;
using flowpipe_stage_tests::BuildSampleTable;
using flowpipe_stage_tests::ConfigFromJson;
using flowpipe_stage_tests::MakeTempPath;
using flowpipe_stage_tests::ReadTableFromPayload;

namespace {

void WriteOrcFile(const std::filesystem::path& path, const std::shared_ptr<arrow::Table>& table) {
  auto output = arrow::io::FileOutputStream::Open(path.string());
  ASSERT_TRUE(output.ok()) << output.status().ToString();
  auto writer = arrow::adapters::orc::ORCFileWriter::Open(output->get());
  ASSERT_TRUE(writer.ok()) << writer.status().ToString();
  ASSERT_TRUE((*writer)->Write(*table).ok());
  ASSERT_TRUE((*writer)->Close().ok());
  ASSERT_TRUE((*output)->Close().ok());
}

}  // namespace

TEST(OrcArrowSourceTest, ReadsOrcAsOneTable) {
  auto path = MakeTempPath("input.orc");
  auto expected = BuildSampleTable();
  WriteOrcFile(path, expected);

  OrcArrowSource stage;
  EXPECT_EQ(stage.name(), "orc_arrow_source");
  ASSERT_TRUE(stage.configure(BuildPathConfig(path)));

  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));
  EXPECT_TRUE(ReadTableFromPayload(payload)->Equals(*expected));

  flowpipe::Payload again;
  EXPECT_FALSE(stage.produce(ctx, again)) << "the table is emitted once";
}

TEST(OrcArrowSourceTest, ReadsOrcAsRecordBatches) {
  auto path = MakeTempPath("batches.orc");
  auto expected = BuildSampleTable();
  WriteOrcFile(path, expected);

  OrcArrowSource stage;
  ASSERT_TRUE(
      stage.configure(ConfigFromJson(R"({"output_type": "OUTPUT_TYPE_RECORD_BATCH"})", path)));

  flowpipe::StageContext ctx;
  int64_t rows = 0;
  int batches = 0;
  flowpipe::Payload payload;
  while (stage.produce(ctx, payload)) {
    rows += ReadTableFromPayload(payload)->num_rows();
    ++batches;
  }
  EXPECT_GE(batches, 1);
  EXPECT_EQ(rows, expected->num_rows());
}

TEST(OrcArrowSourceTest, ConfigureFailures) {
  OrcArrowSource stage;
  EXPECT_FALSE(stage.configure(ConfigFromJson("{}"))) << "path is required";
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"path": "x.orc", "no_such_field": 1})")));
  EXPECT_FALSE(stage.configure(
      ConfigFromJson(R"({"path": "not-a-uri", "common": {"filesystem": "FILE_SYSTEM_S3"}})")))
      << "unresolvable filesystem";
  EXPECT_FALSE(stage.configure(BuildPathConfig(MakeTempPath("missing.orc")))) << "no such file";

  auto not_orc = MakeTempPath("not_orc.orc");
  std::ofstream(not_orc) << "id,name\n1,alpha\n";
  EXPECT_FALSE(stage.configure(BuildPathConfig(not_orc))) << "not an ORC file";
}

TEST(OrcArrowSourceTest, ProduceWithoutTableOrAfterStop) {
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  OrcArrowSource unconfigured;
  EXPECT_FALSE(unconfigured.produce(ctx, payload));

  auto path = MakeTempPath("stopped.orc");
  WriteOrcFile(path, BuildSampleTable());
  OrcArrowSource stage;
  ASSERT_TRUE(stage.configure(BuildPathConfig(path)));
  std::atomic<bool> stop_flag{true};  // a default StopToken has no flag to set
  flowpipe::StageContext stopped;
  stopped.stop = flowpipe::StopToken(&stop_flag);
  EXPECT_FALSE(stage.produce(stopped, payload));
}

TEST(OrcArrowSourceTest, PluginEntryPointsCreateAndDestroy) {
  flowpipe::IStage* stage = flowpipe_create_stage_orc_arrow_source();
  ASSERT_NE(stage, nullptr);
  EXPECT_EQ(stage->name(), "orc_arrow_source");
  flowpipe_destroy_stage_orc_arrow_source(stage);
}
