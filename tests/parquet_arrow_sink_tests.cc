#include <arrow/compute/api.h>
#include <arrow/dataset/dataset.h>
#include <arrow/dataset/file_parquet.h>
#include <arrow/dataset/partition.h>
#include <arrow/filesystem/api.h>
#include <arrow/json/from_string.h>
#include <parquet/arrow/reader.h>
#include <parquet/file_reader.h>
#include <parquet/metadata.h>

#include <atomic>
#include <filesystem>
#include <thread>

#include "arrow_stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_parquet_arrow_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_parquet_arrow_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_parquet_arrow_sink
#include "stages/parquet_arrow_sink/parquet_arrow_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

using flowpipe_stage_tests::AddParquetPartitionColumns;
using flowpipe_stage_tests::BuildPathConfig;
using flowpipe_stage_tests::BuildSampleTable;
using flowpipe_stage_tests::ConfigFromJson;
using flowpipe_stage_tests::EnsureArrowComputeInitialized;
using flowpipe_stage_tests::GarbagePayload;
using flowpipe_stage_tests::MakeTempPath;
using flowpipe_stage_tests::SerializeTablePayload;

namespace {
arrow::Result<std::shared_ptr<arrow::Table>> SortTable(
    const std::shared_ptr<arrow::Table>& table, const std::vector<arrow::compute::SortKey>& keys) {
  ARROW_ASSIGN_OR_RAISE(auto indices,
                        arrow::compute::SortIndices(table, arrow::compute::SortOptions(keys)));
  ARROW_ASSIGN_OR_RAISE(auto sorted, arrow::compute::Take(table, indices));
  return sorted.table();
}

arrow::Result<std::shared_ptr<arrow::Table>> CoerceTableToSchema(
    const std::shared_ptr<arrow::Table>& table, const std::shared_ptr<arrow::Schema>& schema) {
  std::vector<std::shared_ptr<arrow::ChunkedArray>> columns;
  columns.reserve(static_cast<size_t>(schema->num_fields()));

  for (const auto& field : schema->fields()) {
    const auto index = table->schema()->GetFieldIndex(field->name());
    if (index == -1) {
      return arrow::Status::Invalid("Missing column in dataset output: ", field->name());
    }
    auto column = table->column(index);
    if (!column->type()->Equals(field->type())) {
      arrow::compute::CastOptions cast_options;
      cast_options.to_type = field->type();
      ARROW_ASSIGN_OR_RAISE(auto casted, arrow::compute::Cast(column, cast_options));
      column = casted.chunked_array();
    }
    columns.push_back(column);
  }

  return arrow::Table::Make(schema, columns);
}
}  // namespace

TEST(ParquetArrowSinkTest, WritesArrowTableToParquet) {
  EnsureArrowComputeInitialized();
  auto path = MakeTempPath("output.parquet");
  auto expected = BuildSampleTable();

  {
    ParquetArrowSink stage;
    auto config = BuildPathConfig(path);

    ASSERT_TRUE(stage.configure(config));

    flowpipe::StageContext ctx;
    auto payload = SerializeTablePayload(expected);
    stage.consume(ctx, payload);
  }  // the destructor writes the footer

  auto input_result = arrow::io::ReadableFile::Open(path.string());
  ASSERT_TRUE(input_result.ok());

  auto reader_result = parquet::arrow::OpenFile(*input_result, arrow::default_memory_pool());
  ASSERT_TRUE(reader_result.ok());
  auto reader = std::move(reader_result).ValueOrDie();

  std::shared_ptr<arrow::Table> table;
  ASSERT_TRUE(reader->ReadTable(&table).ok());

  EXPECT_TRUE(table->Equals(*expected));
}

TEST(ParquetArrowSinkTest, WritesHivePartitionedParquetDataset) {
  EnsureArrowComputeInitialized();
  auto path = MakeTempPath("output_dataset");
  auto expected = BuildSampleTable();
  std::filesystem::create_directories(path);

  ParquetArrowSink stage;
  auto config = BuildPathConfig(path);
  AddParquetPartitionColumns(&config, {"id"});

  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  auto payload = SerializeTablePayload(expected);
  stage.consume(ctx, payload);

  auto filesystem = std::make_shared<arrow::fs::LocalFileSystem>();
  auto format = std::make_shared<arrow::dataset::ParquetFileFormat>();
  arrow::dataset::FileSystemFactoryOptions options;
  options.partitioning = arrow::dataset::HivePartitioning::MakeFactory();
  options.partition_base_dir = path.string();

  arrow::fs::FileSelector selector;
  selector.base_dir = path.string();
  selector.recursive = true;

  auto factory_result =
      arrow::dataset::FileSystemDatasetFactory::Make(filesystem, selector, format, options);
  ASSERT_TRUE(factory_result.ok());

  auto dataset_result = (*factory_result)->Finish();
  ASSERT_TRUE(dataset_result.ok());

  auto scanner_builder_result = (*dataset_result)->NewScan();
  ASSERT_TRUE(scanner_builder_result.ok());
  auto scanner_result = (*scanner_builder_result)->Finish();
  ASSERT_TRUE(scanner_result.ok());

  auto table_result = (*scanner_result)->ToTable();
  ASSERT_TRUE(table_result.ok());

  auto aligned_result = CoerceTableToSchema(*table_result, expected->schema());
  ASSERT_TRUE(aligned_result.ok()) << aligned_result.status().ToString();

  auto sorted_result = SortTable(
      *aligned_result, {arrow::compute::SortKey("id", arrow::compute::SortOrder::Ascending),
                        arrow::compute::SortKey("name", arrow::compute::SortOrder::Ascending)});
  ASSERT_TRUE(sorted_result.ok());

  auto sorted_expected =
      SortTable(expected, {arrow::compute::SortKey("id", arrow::compute::SortOrder::Ascending),
                           arrow::compute::SortKey("name", arrow::compute::SortOrder::Ascending)});
  ASSERT_TRUE(sorted_expected.ok());

  EXPECT_TRUE((*sorted_result)->Equals(**sorted_expected));
}

namespace {
std::unique_ptr<parquet::arrow::FileReader> OpenParquet(const std::filesystem::path& path) {
  auto input = arrow::io::ReadableFile::Open(path.string());
  EXPECT_TRUE(input.ok()) << input.status().ToString();
  if (!input.ok()) {
    return nullptr;
  }
  auto reader = parquet::arrow::OpenFile(*input, arrow::default_memory_pool());
  EXPECT_TRUE(reader.ok()) << reader.status().ToString();
  return reader.ok() ? std::move(*reader) : nullptr;
}

std::shared_ptr<arrow::Table> ReadParquet(const std::filesystem::path& path) {
  auto reader = OpenParquet(path);
  if (!reader) {
    return nullptr;
  }
  std::shared_ptr<arrow::Table> table;
  EXPECT_TRUE(reader->ReadTable(&table).ok());
  return table;
}
}  // namespace

TEST(ParquetArrowSinkTest, EnumMappingsCoverEveryValue) {
  using Config = ParquetArrowSinkConfig;
  namespace common = flowpipe::v1::arrow::common;
  const std::pair<common::Compression, parquet::Compression::type> compressions[] = {
      {common::COMPRESSION_AUTO, parquet::Compression::UNCOMPRESSED},
      {common::COMPRESSION_UNCOMPRESSED, parquet::Compression::UNCOMPRESSED},
      {common::COMPRESSION_SNAPPY, parquet::Compression::SNAPPY},
      {common::COMPRESSION_GZIP, parquet::Compression::GZIP},
      {common::COMPRESSION_BROTLI, parquet::Compression::BROTLI},
      {common::COMPRESSION_ZSTD, parquet::Compression::ZSTD},
      {common::COMPRESSION_LZ4, parquet::Compression::LZ4},
      {common::COMPRESSION_LZ4_FRAME, parquet::Compression::LZ4_FRAME},
      {common::COMPRESSION_LZO, parquet::Compression::LZO},
      {common::COMPRESSION_BZ2, parquet::Compression::BZ2},
  };
  for (const auto& [in, out] : compressions) {
    EXPECT_EQ(ResolveCompression(in), out) << common::Compression_Name(in);
  }

  const std::pair<Config::Encoding, parquet::Encoding::type> encodings[] = {
      {Config::ENCODING_UNSPECIFIED, parquet::Encoding::UNKNOWN},
      {Config::ENCODING_PLAIN, parquet::Encoding::PLAIN},
      {Config::ENCODING_PLAIN_DICTIONARY, parquet::Encoding::PLAIN_DICTIONARY},
      {Config::ENCODING_RLE, parquet::Encoding::RLE},
      {Config::ENCODING_BIT_PACKED, parquet::Encoding::BIT_PACKED},
      {Config::ENCODING_DELTA_BINARY_PACKED, parquet::Encoding::DELTA_BINARY_PACKED},
      {Config::ENCODING_DELTA_LENGTH_BYTE_ARRAY, parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY},
      {Config::ENCODING_DELTA_BYTE_ARRAY, parquet::Encoding::DELTA_BYTE_ARRAY},
      {Config::ENCODING_RLE_DICTIONARY, parquet::Encoding::RLE_DICTIONARY},
      {Config::ENCODING_BYTE_STREAM_SPLIT, parquet::Encoding::BYTE_STREAM_SPLIT},
  };
  for (const auto& [in, out] : encodings) {
    EXPECT_EQ(ResolveEncoding(in), out) << Config::Encoding_Name(in);
  }

  EXPECT_EQ(ResolveParquetVersion(Config::PARQUET_VERSION_1_0),
            parquet::ParquetVersion::PARQUET_1_0);
  EXPECT_EQ(ResolveParquetVersion(Config::PARQUET_VERSION_2_6),
            parquet::ParquetVersion::PARQUET_2_6);
  EXPECT_EQ(ResolveParquetVersion(Config::PARQUET_VERSION_UNSPECIFIED),
            parquet::ParquetVersion::PARQUET_2_6);

  EXPECT_EQ(ResolveDataPageVersion(Config::DATA_PAGE_VERSION_V2),
            parquet::ParquetDataPageVersion::V2);
  EXPECT_EQ(ResolveDataPageVersion(Config::DATA_PAGE_VERSION_V1),
            parquet::ParquetDataPageVersion::V1);
  EXPECT_EQ(ResolveDataPageVersion(Config::DATA_PAGE_VERSION_UNSPECIFIED),
            parquet::ParquetDataPageVersion::V1);

  EXPECT_EQ(ResolveSizeStatisticsLevel(Config::SIZE_STATISTICS_LEVEL_NONE),
            parquet::SizeStatisticsLevel::None);
  EXPECT_EQ(ResolveSizeStatisticsLevel(Config::SIZE_STATISTICS_LEVEL_COLUMN_CHUNK),
            parquet::SizeStatisticsLevel::ColumnChunk);
  EXPECT_EQ(ResolveSizeStatisticsLevel(Config::SIZE_STATISTICS_LEVEL_PAGE_AND_COLUMN_CHUNK),
            parquet::SizeStatisticsLevel::PageAndColumnChunk);
  EXPECT_EQ(ResolveSizeStatisticsLevel(Config::SIZE_STATISTICS_LEVEL_UNSPECIFIED),
            parquet::SizeStatisticsLevel::PageAndColumnChunk);
}

TEST(ParquetArrowSinkTest, AppliesEveryWriterPropertyEnabled) {
  auto path = MakeTempPath("enabled.parquet");
  {
    ParquetArrowSink stage;
    EXPECT_EQ(stage.name(), "parquet_arrow_sink");
    ASSERT_TRUE(stage.configure(ConfigFromJson(R"({
      "writer_properties": {
        "dictionary_page_size_limit": 1048576,
        "write_batch_size": 512,
        "max_row_group_length": 1,
        "data_page_size": 1048576,
        "max_rows_per_page": 1000,
        "data_page_version": "DATA_PAGE_VERSION_V2",
        "version": "PARQUET_VERSION_2_6",
        "created_by": "flowpipe-coverage-test",
        "store_decimal_as_integer": true,
        "page_checksum_enabled": true,
        "size_statistics_level": "SIZE_STATISTICS_LEVEL_COLUMN_CHUNK",
        "dictionary_enabled": true,
        "statistics_enabled": true,
        "page_index_enabled": true,
        "encoding": "ENCODING_PLAIN",
        "compression": "COMPRESSION_ZSTD",
        "compression_level": 3,
        "max_statistics_size": 4096,
        "sorting_columns": [{"column_index": 0, "descending": false, "nulls_first": true}],
        "column_properties": {
          "id": {
            "dictionary_enabled": false,
            "statistics_enabled": false,
            "page_index_enabled": false,
            "encoding": "ENCODING_DELTA_BINARY_PACKED",
            "compression": "COMPRESSION_GZIP",
            "compression_level": 1
          },
          "name": {"dictionary_enabled": true, "statistics_enabled": true, "page_index_enabled": true}
        }
      }
    })",
                                               path)));
    flowpipe::StageContext ctx;
    stage.consume(ctx, SerializeTablePayload(BuildSampleTable()));
  }

  auto reader = OpenParquet(path);
  ASSERT_NE(reader, nullptr);
  auto metadata = reader->parquet_reader()->metadata();
  EXPECT_EQ(metadata->created_by(), "flowpipe-coverage-test");
  EXPECT_EQ(metadata->num_row_groups(), 2) << "max_row_group_length 1 over two rows";
  std::shared_ptr<arrow::Table> table;
  ASSERT_TRUE(reader->ReadTable(&table).ok());
  EXPECT_TRUE(table->Equals(*BuildSampleTable())) << table->ToString();
}

TEST(ParquetArrowSinkTest, ContentDefinedChunkingOptions) {
  auto path = MakeTempPath("cdc.parquet");
  {
    ParquetArrowSink stage;
    ASSERT_TRUE(stage.configure(ConfigFromJson(R"({
      "writer_properties": {
        "content_defined_chunking_enabled": true,
        "content_defined_chunking_options": {"min_chunk_size": 262144, "max_chunk_size": 1048576, "norm_level": 1}
      }
    })",
                                               path)));
    flowpipe::StageContext ctx;
    stage.consume(ctx, SerializeTablePayload(BuildSampleTable()));
  }
  auto table = ReadParquet(path);
  ASSERT_NE(table, nullptr);
  EXPECT_EQ(table->num_rows(), 2);
}

TEST(ParquetArrowSinkTest, AppliesEveryWriterPropertyDisabled) {
  auto path = MakeTempPath("disabled.parquet");
  {
    ParquetArrowSink stage;
    ASSERT_TRUE(stage.configure(ConfigFromJson(R"({
      "row_group_size": 1,
      "common": {"compression": "COMPRESSION_GZIP"},
      "writer_properties": {
        "version": "PARQUET_VERSION_1_0",
        "data_page_version": "DATA_PAGE_VERSION_V1",
        "size_statistics_level": "SIZE_STATISTICS_LEVEL_NONE",
        "store_decimal_as_integer": false,
        "page_checksum_enabled": false,
        "dictionary_enabled": false,
        "statistics_enabled": false,
        "page_index_enabled": false,
        "content_defined_chunking_enabled": false
      }
    })",
                                               path)));
    flowpipe::StageContext ctx;
    stage.consume(ctx, SerializeTablePayload(BuildSampleTable()));
  }

  auto reader = OpenParquet(path);
  ASSERT_NE(reader, nullptr);
  auto metadata = reader->parquet_reader()->metadata();
  EXPECT_EQ(metadata->num_row_groups(), 2) << "row_group_size 1 over two rows";
  EXPECT_EQ(metadata->RowGroup(0)->ColumnChunk(0)->compression(), parquet::Compression::GZIP)
      << "no writer_properties.compression: common.compression applies";
  std::shared_ptr<arrow::Table> table;
  ASSERT_TRUE(reader->ReadTable(&table).ok());
  EXPECT_TRUE(table->Equals(*BuildSampleTable()));
}

TEST(ParquetArrowSinkTest, WritesHiveDatasetWithEveryWriteOpt) {
  EnsureArrowComputeInitialized();
  auto base = MakeTempPath("dataset_opts");
  ParquetArrowSink stage;
  ASSERT_TRUE(stage.configure(ConfigFromJson(R"({
    "write_opts": {
      "basename_template": "chunk-{i}.parquet",
      "max_rows_per_file": 10,
      "max_rows_per_group": 10,
      "max_partitions": 16,
      "partition_columns": ["id"]
    }
  })",
                                             base)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, SerializeTablePayload(BuildSampleTable()));

  int files = 0;
  for (const auto& entry : std::filesystem::recursive_directory_iterator(base)) {
    if (entry.is_regular_file()) {
      EXPECT_EQ(entry.path().filename().string().rfind("chunk-", 0), 0u) << entry.path();
      EXPECT_NE(entry.path().parent_path().filename().string().find("id="), std::string::npos);
      ++files;
    }
  }
  EXPECT_EQ(files, 2) << "one file per id partition";
}

TEST(ParquetArrowSinkTest, HivePartitioningNeedsKnownColumns) {
  EnsureArrowComputeInitialized();
  flowpipe::StageContext ctx;
  auto payload = SerializeTablePayload(BuildSampleTable());

  auto no_columns = MakeTempPath("no_columns");
  ParquetArrowSink empty;
  ASSERT_TRUE(
      empty.configure(ConfigFromJson(R"({"write_opts": {"basename_template": ""}})", no_columns)));
  empty.consume(ctx, payload);
  EXPECT_FALSE(std::filesystem::exists(no_columns)) << "partition_columns is required";

  auto unknown = MakeTempPath("unknown_column");
  ParquetArrowSink missing;
  ASSERT_TRUE(missing.configure(
      ConfigFromJson(R"({"write_opts": {"partition_columns": ["nope"]}})", unknown)));
  missing.consume(ctx, payload);
  EXPECT_FALSE(std::filesystem::exists(unknown)) << "the partition column must exist";
}

TEST(ParquetArrowSinkTest, ConfigureRejectsMissingPathAndUnknownFields) {
  ParquetArrowSink stage;
  EXPECT_FALSE(stage.configure(ConfigFromJson("{}")));
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"path": "x.parquet", "no_such_field": 1})")));
}

TEST(ParquetArrowSinkTest, SkipsWhenStoppedEmptyOrUnreadable) {
  auto path = MakeTempPath("skipped.parquet");
  ParquetArrowSink stage;
  ASSERT_TRUE(stage.configure(BuildPathConfig(path)));

  std::atomic<bool> stop_flag{true};  // a default StopToken has no flag to set
  flowpipe::StageContext stopped;
  stopped.stop = flowpipe::StopToken(&stop_flag);
  stage.consume(stopped, SerializeTablePayload(BuildSampleTable()));
  EXPECT_FALSE(std::filesystem::exists(path));

  flowpipe::StageContext ctx;
  stage.consume(ctx, flowpipe::Payload{});
  EXPECT_FALSE(std::filesystem::exists(path));
  EXPECT_THROW(stage.consume(ctx, GarbagePayload()), std::runtime_error)
      << "an unreadable payload fails the flow";
  EXPECT_FALSE(std::filesystem::exists(path));
}

TEST(ParquetArrowSinkTest, OpenAndWriteFailuresThrow) {
  flowpipe::StageContext ctx;
  auto payload = SerializeTablePayload(BuildSampleTable());

  ParquetArrowSink unresolvable;
  ASSERT_TRUE(unresolvable.configure(
      ConfigFromJson(R"({"path": "not-a-uri", "common": {"filesystem": "FILE_SYSTEM_S3"}})")));
  EXPECT_THROW(unresolvable.consume(ctx, payload), std::runtime_error);

  auto dir = MakeTempPath("a_directory");
  std::filesystem::create_directories(dir);
  ParquetArrowSink unopenable;
  ASSERT_TRUE(unopenable.configure(BuildPathConfig(dir)));
  EXPECT_THROW(unopenable.consume(ctx, payload), std::runtime_error);

  // Every write to /dev/full fails with ENOSPC.
  if (std::filesystem::exists("/dev/full")) {
    ParquetArrowSink full;
    ASSERT_TRUE(full.configure(BuildPathConfig("/dev/full")));
    EXPECT_THROW(full.consume(ctx, payload), std::runtime_error);
  }

  // Snappy takes no compression level: the column writer cannot be created.
  auto bad_level_path = MakeTempPath("bad_level.parquet");
  ParquetArrowSink unwritable;
  ASSERT_TRUE(unwritable.configure(ConfigFromJson(
      R"({"writer_properties": {"compression": "COMPRESSION_SNAPPY", "compression_level": 1}})",
      bad_level_path)));
  EXPECT_THROW(unwritable.consume(ctx, payload), std::runtime_error);
}

namespace {
std::shared_ptr<arrow::Table> MakeIdNameTable(int64_t first, int64_t count) {
  arrow::Int64Builder ids;
  arrow::StringBuilder names;
  for (int64_t i = first; i < first + count; ++i) {
    EXPECT_TRUE(ids.Append(i).ok());
    EXPECT_TRUE(names.Append("row-" + std::to_string(i)).ok());
  }
  auto schema =
      arrow::schema({arrow::field("id", arrow::int64()), arrow::field("name", arrow::utf8())});
  return arrow::Table::Make(schema, {ids.Finish().ValueOrDie(), names.Finish().ValueOrDie()});
}

flowpipe::Payload RecordBatchPayload(const std::shared_ptr<arrow::Table>& table) {
  auto batch = table->CombineChunksToBatch().ValueOrDie();
  return SerializeTablePayload(arrow::Table::FromRecordBatches({batch}).ValueOrDie());
}
}  // namespace

TEST(ParquetArrowSinkTest, AppendsEveryPayloadToOneFile) {
  auto path = MakeTempPath("appended.parquet");
  std::vector<std::shared_ptr<arrow::Table>> parts = {MakeIdNameTable(0, 3), MakeIdNameTable(3, 5),
                                                      MakeIdNameTable(8, 1), MakeIdNameTable(9, 4)};
  {
    ParquetArrowSink stage;
    ASSERT_TRUE(stage.configure(BuildPathConfig(path)));
    flowpipe::StageContext ctx;
    for (size_t i = 0; i < parts.size(); ++i) {
      // Alternate whole-table and record-batch payloads.
      stage.consume(ctx,
                    i % 2 == 0 ? SerializeTablePayload(parts[i]) : RecordBatchPayload(parts[i]));
    }
    stage.consume(ctx, flowpipe::Payload{});  // ignored
  }
  auto table = ReadParquet(path);
  ASSERT_NE(table, nullptr);
  auto expected = arrow::ConcatenateTables(parts).ValueOrDie();
  EXPECT_EQ(table->num_rows(), 13);
  EXPECT_TRUE(table->Equals(*expected)) << table->ToString();
}

TEST(ParquetArrowSinkTest, RowGroupsSpanPayloads) {
  auto path = MakeTempPath("row_groups.parquet");
  {
    ParquetArrowSink stage;
    ASSERT_TRUE(stage.configure(ConfigFromJson(R"({"row_group_size": 4})", path)));
    flowpipe::StageContext ctx;
    for (int64_t i = 0; i < 5; ++i) {
      stage.consume(ctx, SerializeTablePayload(MakeIdNameTable(i * 2, 2)));
    }
  }
  auto reader = OpenParquet(path);
  ASSERT_NE(reader, nullptr);
  auto metadata = reader->parquet_reader()->metadata();
  EXPECT_EQ(metadata->num_rows(), 10);
  EXPECT_EQ(metadata->num_row_groups(), 3) << "4 + 4 + 2 rows, not one row group per payload";
}

TEST(ParquetArrowSinkTest, SchemaMismatchThrows) {
  auto path = MakeTempPath("mismatch.parquet");
  {
    ParquetArrowSink stage;
    ASSERT_TRUE(stage.configure(BuildPathConfig(path)));
    flowpipe::StageContext ctx;
    stage.consume(ctx, SerializeTablePayload(MakeIdNameTable(0, 2)));
    auto other = arrow::Table::Make(
        arrow::schema({arrow::field("id", arrow::int32())}),
        {arrow::json::ArrayFromJSONString(arrow::int32(), "[1, 2]").ValueOrDie()});
    EXPECT_THROW(stage.consume(ctx, SerializeTablePayload(other)), std::runtime_error);
  }
  auto table = ReadParquet(path);
  ASSERT_NE(table, nullptr) << "the rows before the mismatch are still a valid file";
  EXPECT_EQ(table->num_rows(), 2);
}

TEST(ParquetArrowSinkTest, DestructorClosesAValidFile) {
  auto path = MakeTempPath("closed.parquet");
  auto* stage = new ParquetArrowSink();
  ASSERT_TRUE(stage->configure(BuildPathConfig(path)));
  flowpipe::StageContext ctx;
  stage->consume(ctx, SerializeTablePayload(MakeIdNameTable(0, 7)));
  {
    auto input = arrow::io::ReadableFile::Open(path.string());
    ASSERT_TRUE(input.ok());
    EXPECT_FALSE(parquet::arrow::OpenFile(*input, arrow::default_memory_pool()).ok())
        << "no footer before the stage is destroyed";
  }
  delete stage;
  auto table = ReadParquet(path);
  ASSERT_NE(table, nullptr);
  EXPECT_TRUE(table->Equals(*MakeIdNameTable(0, 7)));
}

TEST(ParquetArrowSinkTest, ReconfigureClosesTheOpenFile) {
  auto first = MakeTempPath("first.parquet");
  auto second = MakeTempPath("second.parquet");
  ParquetArrowSink stage;
  flowpipe::StageContext ctx;
  ASSERT_TRUE(stage.configure(BuildPathConfig(first)));
  stage.consume(ctx, SerializeTablePayload(MakeIdNameTable(0, 2)));
  ASSERT_TRUE(stage.configure(BuildPathConfig(second)));
  auto table = ReadParquet(first);
  ASSERT_NE(table, nullptr);
  EXPECT_EQ(table->num_rows(), 2);
}

TEST(ParquetArrowSinkTest, ConcurrentPayloadsShareTheWriter) {
  auto path = MakeTempPath("concurrent.parquet");
  {
    ParquetArrowSink stage;
    ASSERT_TRUE(stage.configure(BuildPathConfig(path)));
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
      threads.emplace_back([&stage, t]() {
        flowpipe::StageContext ctx;
        for (int i = 0; i < 25; ++i) {
          stage.consume(ctx, SerializeTablePayload(MakeIdNameTable((t * 25 + i) * 10, 10)));
        }
      });
    }
    for (auto& thread : threads) {
      thread.join();
    }
  }
  auto table = ReadParquet(path);
  ASSERT_NE(table, nullptr);
  ASSERT_EQ(table->num_rows(), 1000);
  auto sorted = SortTable(table, {arrow::compute::SortKey("id")}).ValueOrDie();
  EXPECT_TRUE(sorted->Equals(*MakeIdNameTable(0, 1000)));
}

TEST(ParquetArrowSinkTest, PluginEntryPointsCreateAndDestroy) {
  flowpipe::IStage* stage = flowpipe_create_stage_parquet_arrow_sink();
  ASSERT_NE(stage, nullptr);
  EXPECT_EQ(stage->name(), "parquet_arrow_sink");
  flowpipe_destroy_stage_parquet_arrow_sink(stage);
}
