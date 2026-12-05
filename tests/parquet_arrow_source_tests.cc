#include <arrow/api.h>
#include <arrow/compute/api.h>
#include <arrow/dataset/dataset.h>
#include <arrow/dataset/file_parquet.h>
#include <arrow/dataset/partition.h>
#include <arrow/filesystem/api.h>
#include <parquet/arrow/writer.h>

#include <atomic>
#include <filesystem>
#include <fstream>
#include <unordered_map>

#include "arrow_stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_parquet_arrow_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_parquet_arrow_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_parquet_arrow_source
#include "stages/parquet_arrow_source/parquet_arrow_source.cc"
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

using flowpipe_stage_tests::BuildPathConfig;
using flowpipe_stage_tests::BuildSampleTable;
using flowpipe_stage_tests::ConfigFromJson;
using flowpipe_stage_tests::EnsureArrowComputeInitialized;
using flowpipe_stage_tests::MakeTempPath;
using flowpipe_stage_tests::ReadTableFromPayload;

namespace {
std::shared_ptr<arrow::Table> SortTable(const std::shared_ptr<arrow::Table>& table) {
  arrow::compute::SortOptions options(
      {arrow::compute::SortKey("id", arrow::compute::SortOrder::Ascending),
       arrow::compute::SortKey("name", arrow::compute::SortOrder::Ascending)});
  auto indices = arrow::compute::SortIndices(table, options).ValueOrDie();
  return arrow::compute::Take(table, indices).ValueOrDie().table();
}

void WriteHivePartitionedDataset(const std::filesystem::path& path,
                                 const std::shared_ptr<arrow::Table>& table) {
  std::filesystem::create_directories(path);
  auto combined_result = table->CombineChunks(arrow::default_memory_pool());
  ASSERT_TRUE(combined_result.ok());
  auto combined = *combined_result;

  auto id_column = combined->GetColumnByName("id");
  ASSERT_NE(id_column, nullptr);
  ASSERT_EQ(id_column->num_chunks(), 1);
  auto id_array = std::static_pointer_cast<arrow::Int64Array>(id_column->chunk(0));

  std::unordered_map<int64_t, std::vector<int64_t>> partitions;
  for (int64_t row = 0; row < combined->num_rows(); ++row) {
    if (!id_array->IsValid(row)) {
      continue;
    }
    partitions[id_array->Value(row)].push_back(row);
  }

  int partition_index = 0;
  for (const auto& [id_value, rows] : partitions) {
    arrow::Int64Builder indices_builder;
    ASSERT_TRUE(indices_builder.AppendValues(rows).ok());
    std::shared_ptr<arrow::Array> indices;
    ASSERT_TRUE(indices_builder.Finish(&indices).ok());

    auto take_result = arrow::compute::Take(combined, indices);
    ASSERT_TRUE(take_result.ok());
    auto partition_table = (*take_result).table();

    auto partition_path = path / ("id=" + std::to_string(id_value));
    std::filesystem::create_directories(partition_path);
    auto file_path = partition_path / ("part-" + std::to_string(partition_index) + ".parquet");

    auto output_result = arrow::io::FileOutputStream::Open(file_path.string());
    ASSERT_TRUE(output_result.ok());
    auto output_stream = *output_result;

    auto status = parquet::arrow::WriteTable(*partition_table, arrow::default_memory_pool(),
                                             output_stream, partition_table->num_rows());
    ASSERT_TRUE(status.ok());
    ASSERT_TRUE(output_stream->Close().ok());
    ++partition_index;
  }
}
}  // namespace

TEST(ParquetArrowSourceTest, ReadsParquetToArrowTable) {
  EnsureArrowComputeInitialized();
  auto path = MakeTempPath("input.parquet");
  auto expected = BuildSampleTable();

  auto output_result = arrow::io::FileOutputStream::Open(path.string());
  ASSERT_TRUE(output_result.ok());
  auto output_stream = *output_result;

  auto status = parquet::arrow::WriteTable(*expected, arrow::default_memory_pool(), output_stream,
                                           expected->num_rows());
  ASSERT_TRUE(status.ok());
  ASSERT_TRUE(output_stream->Close().ok());

  ParquetArrowSource stage;
  auto config = BuildPathConfig(path);

  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));

  auto table = ReadTableFromPayload(payload);
  EXPECT_TRUE(table->Equals(*expected));
}

TEST(ParquetArrowSourceTest, ReadsHivePartitionedParquetDataset) {
  EnsureArrowComputeInitialized();
  auto path = MakeTempPath("input_dataset");
  auto expected = BuildSampleTable();

  WriteHivePartitionedDataset(path, expected);

  ParquetArrowSource stage;
  auto config = BuildPathConfig(path);

  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));

  auto table = ReadTableFromPayload(payload);
  EXPECT_TRUE(SortTable(table)->Equals(*SortTable(expected)));
}

namespace {
void WriteParquetFile(const std::filesystem::path& path,
                      const std::shared_ptr<arrow::Table>& table) {
  auto output = arrow::io::FileOutputStream::Open(path.string());
  ASSERT_TRUE(output.ok()) << output.status().ToString();
  ASSERT_TRUE(
      parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *output, table->num_rows())
          .ok());
  ASSERT_TRUE((*output)->Close().ok());
}
}  // namespace

TEST(ParquetArrowSourceTest, EmitsRecordBatchesOfTheConfiguredSize) {
  auto path = MakeTempPath("batches.parquet");
  WriteParquetFile(path, BuildSampleTable());
  ParquetArrowSource stage;
  EXPECT_EQ(stage.name(), "parquet_arrow_source");
  ASSERT_TRUE(stage.configure(
      ConfigFromJson(R"({"output_type": "OUTPUT_TYPE_RECORD_BATCH", "batch_size": 1})", path)));
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  int batches = 0;
  while (stage.produce(ctx, payload)) {
    EXPECT_EQ(ReadTableFromPayload(payload)->num_rows(), 1);
    ++batches;
  }
  EXPECT_EQ(batches, 2);
}

TEST(ParquetArrowSourceTest, DirectoryWithOneFileSkipsOtherEntries) {
  auto dir = MakeTempPath("single_dir");
  std::filesystem::create_directories(dir / "nested");
  WriteParquetFile(dir / "nested" / "only.parquet", BuildSampleTable());
  std::ofstream(dir / "README.txt") << "not parquet";

  ParquetArrowSource stage;
  ASSERT_TRUE(stage.configure(BuildPathConfig(dir)));
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));
  EXPECT_TRUE(ReadTableFromPayload(payload)->Equals(*BuildSampleTable()));
  EXPECT_FALSE(stage.produce(ctx, payload)) << "the table is emitted once";
}

TEST(ParquetArrowSourceTest, ConfigureFailures) {
  ParquetArrowSource stage;
  EXPECT_FALSE(stage.configure(ConfigFromJson("{}"))) << "path is required";
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"path": "x.parquet", "no_such_field": 1})")));
  EXPECT_FALSE(stage.configure(
      ConfigFromJson(R"({"path": "not-a-uri", "common": {"filesystem": "FILE_SYSTEM_S3"}})")))
      << "unresolvable filesystem";
  EXPECT_FALSE(stage.configure(BuildPathConfig(MakeTempPath("missing.parquet"))))
      << "neither file nor directory";

  auto empty_dir = MakeTempPath("empty_dir");
  std::filesystem::create_directories(empty_dir);
  EXPECT_FALSE(stage.configure(BuildPathConfig(empty_dir))) << "no parquet files in directory";

  auto corrupt = MakeTempPath("corrupt.parquet");
  std::ofstream(corrupt) << "PAR1 but not really";
  EXPECT_FALSE(stage.configure(BuildPathConfig(corrupt))) << "not a parquet file";

  auto corrupt_dir = MakeTempPath("corrupt_dir");
  std::filesystem::create_directories(corrupt_dir);
  std::ofstream(corrupt_dir / "bad.parquet") << "not parquet";
  EXPECT_FALSE(stage.configure(BuildPathConfig(corrupt_dir))) << "a corrupt file in the directory";
}

TEST(ParquetArrowSourceTest, ProduceWithoutTableOrAfterStop) {
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ParquetArrowSource unconfigured;
  EXPECT_FALSE(unconfigured.produce(ctx, payload));

  auto path = MakeTempPath("stop.parquet");
  WriteParquetFile(path, BuildSampleTable());
  ParquetArrowSource stage;
  ASSERT_TRUE(stage.configure(BuildPathConfig(path)));
  std::atomic<bool> stop_flag{true};  // a default StopToken has no flag to set
  flowpipe::StageContext stopped;
  stopped.stop = flowpipe::StopToken(&stop_flag);
  EXPECT_FALSE(stage.produce(stopped, payload));
}

TEST(ParquetArrowSourceTest, PluginEntryPointsCreateAndDestroy) {
  flowpipe::IStage* stage = flowpipe_create_stage_parquet_arrow_source();
  ASSERT_NE(stage, nullptr);
  EXPECT_EQ(stage->name(), "parquet_arrow_source");
  flowpipe_destroy_stage_parquet_arrow_source(stage);
}

namespace {
std::shared_ptr<arrow::Table> BuildWideTable() {
  arrow::Int64Builder ids;
  arrow::StringBuilder names;
  arrow::DoubleBuilder scores;
  arrow::Int32Builder xs;
  arrow::StringBuilder ys;
  for (int64_t i = 0; i < 3; ++i) {
    EXPECT_TRUE(ids.Append(i).ok());
    EXPECT_TRUE(names.Append("n" + std::to_string(i)).ok());
    EXPECT_TRUE(scores.Append(static_cast<double>(i) / 2).ok());
    EXPECT_TRUE(xs.Append(static_cast<int32_t>(i * 10)).ok());
    EXPECT_TRUE(ys.Append("y" + std::to_string(i)).ok());
  }
  auto x = xs.Finish().ValueOrDie();
  auto y = ys.Finish().ValueOrDie();
  auto nested = arrow::StructArray::Make(
                    {x, y}, {arrow::field("x", arrow::int32()), arrow::field("y", arrow::utf8())})
                    .ValueOrDie();
  auto schema =
      arrow::schema({arrow::field("id", arrow::int64()), arrow::field("nested", nested->type()),
                     arrow::field("name", arrow::utf8()), arrow::field("score", arrow::float64())});
  return arrow::Table::Make(schema, {ids.Finish().ValueOrDie(), nested, names.Finish().ValueOrDie(),
                                     scores.Finish().ValueOrDie()});
}
}  // namespace

TEST(ParquetArrowSourceTest, ReadsOnlyTheListedColumnsInOrder) {
  auto path = MakeTempPath("wide.parquet");
  auto wide = BuildWideTable();
  WriteParquetFile(path, wide);

  ParquetArrowSource stage;
  ASSERT_TRUE(stage.configure(ConfigFromJson(R"({"columns": ["score", "nested", "id"]})", path)));
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));
  auto table = ReadTableFromPayload(payload);
  auto expected = wide->SelectColumns({3, 1, 0}).ValueOrDie();
  EXPECT_TRUE(table->Equals(*expected)) << table->ToString();
}

TEST(ParquetArrowSourceTest, ColumnsApplyToEveryFileOfADirectory) {
  auto dir = MakeTempPath("wide_dir");
  std::filesystem::create_directories(dir);
  auto wide = BuildWideTable();
  WriteParquetFile(dir / "a.parquet", wide->Slice(0, 2));
  WriteParquetFile(dir / "b.parquet", wide->Slice(2, 1));

  ParquetArrowSource stage;
  ASSERT_TRUE(stage.configure(
      ConfigFromJson(R"({"columns": ["name"], "output_type": "OUTPUT_TYPE_RECORD_BATCH"})", dir)));
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  int64_t rows = 0;
  while (stage.produce(ctx, payload)) {
    auto table = ReadTableFromPayload(payload);
    EXPECT_EQ(table->schema()->field_names(), std::vector<std::string>{"name"});
    rows += table->num_rows();
  }
  EXPECT_EQ(rows, 3);
}

TEST(ParquetArrowSourceTest, ColumnsMustExistAndBeUnique) {
  auto path = MakeTempPath("wide_errors.parquet");
  WriteParquetFile(path, BuildWideTable());
  ParquetArrowSource stage;
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"columns": ["id", "missing"]})", path)));
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"columns": ["id", "id"]})", path)));
  EXPECT_TRUE(stage.configure(ConfigFromJson(R"({"columns": []})", path))) << "empty reads all";
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));
  EXPECT_EQ(ReadTableFromPayload(payload)->num_columns(), 4);
}
