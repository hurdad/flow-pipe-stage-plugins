#include <arrow/buffer.h>
#include <arrow/compute/initialize.h>
#include <arrow/dataset/dataset.h>
#include <arrow/dataset/file_base.h>
#include <arrow/dataset/file_parquet.h>
#include <arrow/dataset/partition.h>
#include <arrow/filesystem/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/scalar.h>
#include <arrow/table.h>
#include <arrow/util/config.h>
#include <google/protobuf/repeated_field.h>
#include <google/protobuf/struct.pb.h>
#include <parquet/arrow/writer.h>
#include <parquet/properties.h>

#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <vector>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "parquet_arrow_sink.pb.h"
#include "util/arrow.h"

using namespace flowpipe;

using ParquetArrowSinkConfig =
    flowpipe::v1::stages::parquet::arrow::sink::v1::ParquetArrowSinkConfig;

namespace {
parquet::Compression::type ResolveCompression(flowpipe_arrow::common::Compression compression) {
  switch (compression) {
    case flowpipe_arrow::common::COMPRESSION_SNAPPY:
      return parquet::Compression::SNAPPY;
    case flowpipe_arrow::common::COMPRESSION_GZIP:
      return parquet::Compression::GZIP;
    case flowpipe_arrow::common::COMPRESSION_BROTLI:
      return parquet::Compression::BROTLI;
    case flowpipe_arrow::common::COMPRESSION_ZSTD:
      return parquet::Compression::ZSTD;
    case flowpipe_arrow::common::COMPRESSION_LZ4:
      return parquet::Compression::LZ4;
    case flowpipe_arrow::common::COMPRESSION_LZ4_FRAME:
      return parquet::Compression::LZ4_FRAME;
    case flowpipe_arrow::common::COMPRESSION_LZO:
      return parquet::Compression::LZO;
    case flowpipe_arrow::common::COMPRESSION_BZ2:
      return parquet::Compression::BZ2;
    case flowpipe_arrow::common::COMPRESSION_UNCOMPRESSED:
    case flowpipe_arrow::common::COMPRESSION_AUTO:
    default:
      return parquet::Compression::UNCOMPRESSED;
  }
}

parquet::Encoding::type ResolveEncoding(ParquetArrowSinkConfig::Encoding encoding) {
  switch (encoding) {
    case ParquetArrowSinkConfig::ENCODING_PLAIN:
      return parquet::Encoding::PLAIN;
    case ParquetArrowSinkConfig::ENCODING_PLAIN_DICTIONARY:
      return parquet::Encoding::PLAIN_DICTIONARY;
    case ParquetArrowSinkConfig::ENCODING_RLE:
      return parquet::Encoding::RLE;
    case ParquetArrowSinkConfig::ENCODING_BIT_PACKED:
      return parquet::Encoding::BIT_PACKED;
    case ParquetArrowSinkConfig::ENCODING_DELTA_BINARY_PACKED:
      return parquet::Encoding::DELTA_BINARY_PACKED;
    case ParquetArrowSinkConfig::ENCODING_DELTA_LENGTH_BYTE_ARRAY:
      return parquet::Encoding::DELTA_LENGTH_BYTE_ARRAY;
    case ParquetArrowSinkConfig::ENCODING_DELTA_BYTE_ARRAY:
      return parquet::Encoding::DELTA_BYTE_ARRAY;
    case ParquetArrowSinkConfig::ENCODING_RLE_DICTIONARY:
      return parquet::Encoding::RLE_DICTIONARY;
    case ParquetArrowSinkConfig::ENCODING_BYTE_STREAM_SPLIT:
      return parquet::Encoding::BYTE_STREAM_SPLIT;
    case ParquetArrowSinkConfig::ENCODING_UNSPECIFIED:
    default:
      return parquet::Encoding::UNKNOWN;
  }
}

parquet::ParquetVersion::type ResolveParquetVersion(
    ParquetArrowSinkConfig::ParquetVersion version) {
  switch (version) {
    case ParquetArrowSinkConfig::PARQUET_VERSION_1_0:
      return parquet::ParquetVersion::PARQUET_1_0;
    case ParquetArrowSinkConfig::PARQUET_VERSION_2_6:
    case ParquetArrowSinkConfig::PARQUET_VERSION_UNSPECIFIED:
    default:
      return parquet::ParquetVersion::PARQUET_2_6;
  }
}

parquet::ParquetDataPageVersion ResolveDataPageVersion(
    ParquetArrowSinkConfig::DataPageVersion version) {
  switch (version) {
    case ParquetArrowSinkConfig::DATA_PAGE_VERSION_V2:
      return parquet::ParquetDataPageVersion::V2;
    case ParquetArrowSinkConfig::DATA_PAGE_VERSION_V1:
    case ParquetArrowSinkConfig::DATA_PAGE_VERSION_UNSPECIFIED:
    default:
      return parquet::ParquetDataPageVersion::V1;
  }
}

parquet::SizeStatisticsLevel ResolveSizeStatisticsLevel(
    ParquetArrowSinkConfig::SizeStatisticsLevel level) {
  switch (level) {
    case ParquetArrowSinkConfig::SIZE_STATISTICS_LEVEL_NONE:
      return parquet::SizeStatisticsLevel::None;
    case ParquetArrowSinkConfig::SIZE_STATISTICS_LEVEL_COLUMN_CHUNK:
      return parquet::SizeStatisticsLevel::ColumnChunk;
    case ParquetArrowSinkConfig::SIZE_STATISTICS_LEVEL_PAGE_AND_COLUMN_CHUNK:
      return parquet::SizeStatisticsLevel::PageAndColumnChunk;
    case ParquetArrowSinkConfig::SIZE_STATISTICS_LEVEL_UNSPECIFIED:
    default:
      return parquet::SizeStatisticsLevel::PageAndColumnChunk;
  }
}

parquet::CdcOptions ResolveCdcOptions(const ParquetArrowSinkConfig::CdcOptions& options) {
  parquet::CdcOptions resolved;
  if (options.min_chunk_size() > 0) {
    resolved.min_chunk_size = options.min_chunk_size();
  }
  if (options.max_chunk_size() > 0) {
    resolved.max_chunk_size = options.max_chunk_size();
  }
  resolved.norm_level = options.norm_level();
  return resolved;
}

void ApplyColumnProperties(const ParquetArrowSinkConfig::WriterProperties& config,
                           parquet::WriterProperties::Builder* builder) {
  for (const auto& [path, column] : config.column_properties()) {
    if (column.has_dictionary_enabled()) {
      if (column.dictionary_enabled()) {
        builder->enable_dictionary(path);
      } else {
        builder->disable_dictionary(path);
      }
    }

    if (column.has_statistics_enabled()) {
      if (column.statistics_enabled()) {
        builder->enable_statistics(path);
      } else {
        builder->disable_statistics(path);
      }
    }

    if (column.has_page_index_enabled()) {
      if (column.page_index_enabled()) {
        builder->enable_write_page_index(path);
      } else {
        builder->disable_write_page_index(path);
      }
    }

    if (column.has_encoding()) {
      builder->encoding(path, ResolveEncoding(column.encoding()));
    }

    if (column.has_compression()) {
      builder->compression(path, ResolveCompression(column.compression()));
    }

    if (column.has_compression_level()) {
      builder->compression_level(path, column.compression_level());
    }
  }
}

void ApplyWriterProperties(const ParquetArrowSinkConfig& config,
                           parquet::WriterProperties::Builder* builder) {
  const auto& properties = config.writer_properties();

  if (properties.has_dictionary_page_size_limit()) {
    builder->dictionary_pagesize_limit(properties.dictionary_page_size_limit());
  }
  if (properties.has_write_batch_size()) {
    builder->write_batch_size(properties.write_batch_size());
  }
  if (properties.has_max_row_group_length()) {
    builder->max_row_group_length(properties.max_row_group_length());
  }
  if (properties.has_data_page_size()) {
    builder->data_pagesize(properties.data_page_size());
  }
  if (properties.has_max_rows_per_page()) {
    builder->max_rows_per_page(properties.max_rows_per_page());
  }
  if (properties.has_data_page_version()) {
    builder->data_page_version(ResolveDataPageVersion(properties.data_page_version()));
  }
  if (properties.has_version()) {
    builder->version(ResolveParquetVersion(properties.version()));
  }
  if (properties.has_created_by()) {
    builder->created_by(properties.created_by());
  }
  if (properties.has_store_decimal_as_integer()) {
    if (properties.store_decimal_as_integer()) {
      builder->enable_store_decimal_as_integer();
    } else {
      builder->disable_store_decimal_as_integer();
    }
  }
  if (properties.has_page_checksum_enabled()) {
    if (properties.page_checksum_enabled()) {
      builder->enable_page_checksum();
    } else {
      builder->disable_page_checksum();
    }
  }
  if (properties.has_size_statistics_level()) {
    builder->set_size_statistics_level(
        ResolveSizeStatisticsLevel(properties.size_statistics_level()));
  }
  if (properties.has_dictionary_enabled()) {
    if (properties.dictionary_enabled()) {
      builder->enable_dictionary();
    } else {
      builder->disable_dictionary();
    }
  }
  if (properties.has_statistics_enabled()) {
    if (properties.statistics_enabled()) {
      builder->enable_statistics();
    } else {
      builder->disable_statistics();
    }
  }
  if (properties.has_page_index_enabled()) {
    if (properties.page_index_enabled()) {
      builder->enable_write_page_index();
    } else {
      builder->disable_write_page_index();
    }
  }
  if (properties.has_encoding()) {
    builder->encoding(ResolveEncoding(properties.encoding()));
  }
  if (properties.has_compression()) {
    builder->compression(ResolveCompression(properties.compression()));
  } else {
    builder->compression(ResolveCompression(config.common().compression()));
  }
  if (properties.has_compression_level()) {
    builder->compression_level(properties.compression_level());
  }
  if (properties.has_max_statistics_size()) {
    builder->max_statistics_size(properties.max_statistics_size());
  }
  if (properties.has_content_defined_chunking_enabled()) {
    if (properties.content_defined_chunking_enabled()) {
      builder->enable_content_defined_chunking();
    } else {
      builder->disable_content_defined_chunking();
    }
  }
  if (properties.has_content_defined_chunking_options()) {
    builder->content_defined_chunking_options(
        ResolveCdcOptions(properties.content_defined_chunking_options()));
  }

  if (!properties.sorting_columns().empty()) {
    std::vector<parquet::SortingColumn> sorting_columns;
    sorting_columns.reserve(properties.sorting_columns().size());
    for (const auto& column : properties.sorting_columns()) {
      sorting_columns.push_back(
          parquet::SortingColumn{column.column_index(), column.descending(), column.nulls_first()});
    }
    builder->set_sorting_columns(std::move(sorting_columns));
  }

  ApplyColumnProperties(properties, builder);
}

arrow::Result<std::shared_ptr<arrow::Table>> ReadTableFromPayload(const Payload& payload) {
  auto buffer = arrow::Buffer::Wrap(payload.data(), static_cast<int64_t>(payload.size));
  auto reader = std::make_shared<arrow::io::BufferReader>(buffer);

  ARROW_ASSIGN_OR_RAISE(auto stream_reader, arrow::ipc::RecordBatchStreamReader::Open(reader));

  std::vector<std::shared_ptr<arrow::RecordBatch>> batches;
  while (true) {
    ARROW_ASSIGN_OR_RAISE(auto batch, stream_reader->Next());
    if (!batch) {
      break;
    }
    batches.push_back(batch);
  }

  return arrow::Table::FromRecordBatches(stream_reader->schema(), batches);
}

arrow::Result<std::shared_ptr<arrow::dataset::Partitioning>> BuildHivePartitioning(
    const std::shared_ptr<arrow::Schema>& schema,
    const google::protobuf::RepeatedPtrField<std::string>& partition_columns) {
  if (partition_columns.empty()) {
    return arrow::Status::Invalid(
        "parquet_arrow_sink write_opts.partition_columns is required for hive partitioning");
  }

  std::vector<std::shared_ptr<arrow::Field>> fields;
  fields.reserve(static_cast<size_t>(partition_columns.size()));
  for (const auto& name : partition_columns) {
    auto field = schema->GetFieldByName(name);
    if (!field) {
      return arrow::Status::Invalid("parquet_arrow_sink missing partition column: ", name);
    }
    fields.push_back(field);
  }

  auto partition_schema = arrow::schema(fields);
  auto factory = arrow::dataset::HivePartitioning::MakeFactory();
  return factory->Finish(partition_schema);
}

arrow::Status WriteHivePartitionedDataset(
    const ParquetArrowSinkConfig& config, const std::shared_ptr<arrow::fs::FileSystem>& filesystem,
    const std::string& base_dir, const std::shared_ptr<arrow::Table>& table,
    const std::shared_ptr<parquet::WriterProperties>& properties) {
  // The dataset writer calls compute functions (make_struct, ...), whose
  // kernels Arrow 21+ registers only in arrow::compute::Initialize(). Nothing
  // else in a flow_runtime process does that, so hive writes failed with "No
  // function registered with name: make_struct".
  static const arrow::Status compute_initialized = arrow::compute::Initialize();
  ARROW_RETURN_NOT_OK(compute_initialized);

  const auto& write_opts = config.write_opts();
  ARROW_ASSIGN_OR_RAISE(auto partitioning,
                        BuildHivePartitioning(table->schema(), write_opts.partition_columns()));

  auto format = std::make_shared<arrow::dataset::ParquetFileFormat>();
  auto file_write_options = format->DefaultWriteOptions();
  auto parquet_write_options =
      std::dynamic_pointer_cast<arrow::dataset::ParquetFileWriteOptions>(file_write_options);
  if (parquet_write_options) {
    parquet_write_options->writer_properties = properties;
  }

  arrow::dataset::FileSystemDatasetWriteOptions write_options;
  write_options.filesystem = filesystem;
  write_options.base_dir = base_dir;
  write_options.partitioning = partitioning;
  write_options.file_write_options = file_write_options;
  if (write_opts.has_basename_template() && !write_opts.basename_template().empty()) {
    write_options.basename_template = write_opts.basename_template();
  } else {
    write_options.basename_template = "part-{i}.parquet";
  }
  if (write_opts.has_max_rows_per_file() && write_opts.max_rows_per_file() > 0) {
    write_options.max_rows_per_file = write_opts.max_rows_per_file();
  }
  if (write_opts.has_max_rows_per_group() && write_opts.max_rows_per_group() > 0) {
    write_options.max_rows_per_group = write_opts.max_rows_per_group();
  }
  if (write_opts.has_max_partitions() && write_opts.max_partitions() > 0) {
    write_options.max_partitions = write_opts.max_partitions();
  }

  auto dataset = std::make_shared<arrow::dataset::InMemoryDataset>(table);
  ARROW_ASSIGN_OR_RAISE(auto scanner_builder, dataset->NewScan());
  ARROW_ASSIGN_OR_RAISE(auto scanner, scanner_builder->Finish());
  return arrow::dataset::FileSystemDataset::Write(write_options, scanner);
}
}  // namespace

// ============================================================
// ParquetArrowSink
// ============================================================
class ParquetArrowSink final : public ISinkStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "parquet_arrow_sink";
  }

  ParquetArrowSink() {
    FP_LOG_INFO("parquet_arrow_sink constructed");
  }

  // Writes the footer: until then the file is not readable Parquet.
  ~ParquetArrowSink() override {
    CloseWriter();
    FP_LOG_INFO("parquet_arrow_sink destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    ParquetArrowSinkConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<ParquetArrowSinkConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("parquet_arrow_sink invalid config: " + error);
      return false;
    }

    if (cfg.path().empty()) {
      FP_LOG_ERROR("parquet_arrow_sink requires path");
      return false;
    }

    CloseWriter();
    config_ = std::move(cfg);
    FP_LOG_INFO("parquet_arrow_sink configured");
    return true;
  }

  // ------------------------------------------------------------
  // ISinkStage
  // ------------------------------------------------------------
  // Single-file mode: every payload is appended to one Parquet file, opened
  // on the first payload with its schema and closed when the stage is
  // destroyed. Payloads must all have that schema. With threads > 1 the
  // writer is shared under a mutex, so row groups follow arrival order.
  void consume(StageContext& ctx, const Payload& payload) override {
    if (ctx.stop.stop_requested()) {
      FP_LOG_DEBUG("parquet_arrow_sink stop requested, skipping payload");
      return;
    }

    if (payload.empty()) {
      FP_LOG_DEBUG("parquet_arrow_sink received empty payload");
      return;
    }

    auto table_result = ReadTableFromPayload(payload);
    if (!table_result.ok()) {
      throw std::runtime_error("parquet_arrow_sink failed to read arrow payload: " +
                               table_result.status().ToString());
    }
    const auto& table = *table_result;

    if (config_.has_write_opts()) {
      WriteDataset(table);
      return;
    }

    std::lock_guard<std::mutex> lock(writer_mutex_);
    if (!writer_) {
      OpenWriter(table->schema());
    } else if (!writer_->schema()->Equals(*table->schema(), /*check_metadata=*/false)) {
      throw std::runtime_error(
          "parquet_arrow_sink payload schema differs from the file's (set by the first "
          "payload): expected {" +
          writer_->schema()->ToString() + "}, got {" + table->schema()->ToString() + "}");
    }

    arrow::TableBatchReader reader(*table);
    std::shared_ptr<arrow::RecordBatch> batch;
    while (true) {
      auto status = reader.ReadNext(&batch);
      if (status.ok() && batch) {
        status = writer_->WriteRecordBatch(*batch);
      }
      if (!status.ok()) {
        throw std::runtime_error("parquet_arrow_sink failed to write parquet: " +
                                 status.ToString());
      }
      if (!batch) {
        break;
      }
    }
    rows_written_ += table->num_rows();
    FP_LOG_DEBUG("parquet_arrow_sink wrote arrow payload to parquet");
  }

 private:
  std::shared_ptr<parquet::WriterProperties> BuildProperties() const {
    parquet::WriterProperties::Builder builder;
    if (config_.has_writer_properties()) {
      ApplyWriterProperties(config_, &builder);
    } else {
      builder.compression(ResolveCompression(config_.common().compression()));
    }
    if (config_.has_row_group_size() && config_.row_group_size() > 0) {
      builder.max_row_group_length(config_.row_group_size());
    }
    return builder.build();
  }

  // Called with writer_mutex_ held.
  void OpenWriter(const std::shared_ptr<arrow::Schema>& schema) {
    auto fs_result = ResolveFileSystem(config_.path(), config_.common());
    if (!fs_result.ok()) {
      throw std::runtime_error("parquet_arrow_sink failed to resolve filesystem: " +
                               fs_result.status().ToString());
    }
    auto output_result = fs_result->first->OpenOutputStream(fs_result->second);
    if (!output_result.ok()) {
      throw std::runtime_error("parquet_arrow_sink failed to open file: " +
                               output_result.status().ToString());
    }
    auto writer_result = parquet::arrow::FileWriter::Open(*schema, arrow::default_memory_pool(),
                                                          *output_result, BuildProperties());
    if (!writer_result.ok()) {
      (void)(*output_result)->Close();
      throw std::runtime_error("parquet_arrow_sink failed to start parquet file: " +
                               writer_result.status().ToString());
    }
    output_ = *output_result;
    writer_ = std::move(*writer_result);
    rows_written_ = 0;
  }

  void CloseWriter() {
    std::lock_guard<std::mutex> lock(writer_mutex_);
    if (!writer_) {
      return;
    }
    auto status = writer_->Close();
    if (status.ok()) {
      status = output_->Close();
    }
    if (status.ok()) {
      FP_LOG_INFO("parquet_arrow_sink closed " + config_.path() + " (" +
                  std::to_string(rows_written_) + " rows)");
    } else {
      // A destructor cannot fail the flow; the error is all that is left.
      FP_LOG_ERROR("parquet_arrow_sink failed to close parquet file " + config_.path() + ": " +
                   status.ToString());
    }
    writer_.reset();
    output_.reset();
  }

  // Hive-partitioned dataset mode (write_opts), one dataset write per payload.
  void WriteDataset(const std::shared_ptr<arrow::Table>& table) {
    auto fs_result = ResolveFileSystem(config_.path(), config_.common());
    if (!fs_result.ok()) {
      FP_LOG_ERROR("parquet_arrow_sink failed to resolve filesystem: " +
                   fs_result.status().ToString());
      return;
    }
    auto status = WriteHivePartitionedDataset(config_, fs_result->first, fs_result->second, table,
                                              BuildProperties());
    if (!status.ok()) {
      FP_LOG_ERROR("parquet_arrow_sink failed to write parquet dataset: " + status.ToString());
      return;
    }
    FP_LOG_DEBUG("parquet_arrow_sink wrote arrow payload to parquet dataset");
  }

  ParquetArrowSinkConfig config_{};
  std::mutex writer_mutex_;
  std::shared_ptr<arrow::io::OutputStream> output_{};
  std::unique_ptr<parquet::arrow::FileWriter> writer_{};
  int64_t rows_written_{0};
};

// ============================================================
// Plugin entry points
// ============================================================
// Plugin ABI version; the runtime refuses plugins without it.
FLOWPIPE_DECLARE_STAGE_ABI();

extern "C" {

FLOWPIPE_PLUGIN_API
IStage* flowpipe_create_stage() {
  FP_LOG_INFO("creating parquet_arrow_sink stage");
  return new ParquetArrowSink();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying parquet_arrow_sink stage");
  delete stage;
}

}  // extern "C"
