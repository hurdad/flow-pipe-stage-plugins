#include <arrow/buffer.h>
#include <arrow/filesystem/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/table.h>
#include <google/protobuf/struct.pb.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/schema.h>

#include <cstring>
#include <filesystem>
#include <memory>
#include <set>
#include <string>
#include <vector>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "parquet_arrow_source.pb.h"
#include "util/arrow.h"

using namespace flowpipe;

using ParquetArrowSourceConfig =
    flowpipe::v1::stages::parquet::arrow::source::v1::ParquetArrowSourceConfig;

namespace {
bool HasParquetExtension(const std::string& path) {
  return std::filesystem::path(path).extension() == ".parquet";
}

arrow::Result<std::shared_ptr<arrow::Buffer>> SerializeTable(
    const std::shared_ptr<arrow::Table>& table) {
  ARROW_ASSIGN_OR_RAISE(auto buffer_output, arrow::io::BufferOutputStream::Create());
  ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeStreamWriter(buffer_output, table->schema()));

  arrow::TableBatchReader reader(*table);
  std::shared_ptr<arrow::RecordBatch> batch;
  while (true) {
    ARROW_RETURN_NOT_OK(reader.ReadNext(&batch));
    if (!batch) {
      break;
    }
    ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(*batch));
  }

  ARROW_RETURN_NOT_OK(writer->Close());
  return buffer_output->Finish();
}

arrow::Result<std::shared_ptr<arrow::Buffer>> SerializeRecordBatch(
    const std::shared_ptr<arrow::RecordBatch>& batch) {
  ARROW_ASSIGN_OR_RAISE(auto buffer_output, arrow::io::BufferOutputStream::Create());
  ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeStreamWriter(buffer_output, batch->schema()));
  ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(*batch));
  ARROW_RETURN_NOT_OK(writer->Close());
  return buffer_output->Finish();
}

void CollectLeafColumns(const parquet::arrow::SchemaField& field, std::vector<int>* out) {
  if (field.children.empty()) {
    out->push_back(field.column_index);
    return;
  }
  for (const auto& child : field.children) {
    CollectLeafColumns(child, out);
  }
}

// One Parquet file; only `columns` (in that order) unless it is empty.
arrow::Result<std::shared_ptr<arrow::Table>> ReadParquetFile(
    const std::shared_ptr<arrow::fs::FileSystem>& filesystem, const std::string& path,
    const std::vector<std::string>& columns) {
  ARROW_ASSIGN_OR_RAISE(auto input, filesystem->OpenInputFile(path));
  ARROW_ASSIGN_OR_RAISE(auto reader, parquet::arrow::OpenFile(input, arrow::default_memory_pool()));
  if (columns.empty()) {
    return reader->ReadTable();
  }
  std::shared_ptr<arrow::Schema> schema;
  ARROW_RETURN_NOT_OK(reader->GetSchema(&schema));
  // ReadTable takes leaf (Parquet column) indices: a nested field has several.
  std::vector<int> leaves;
  for (const auto& name : columns) {
    const int index = schema->GetFieldIndex(name);
    if (index < 0) {
      return arrow::Status::Invalid("column '", name, "' not found in ", path);
    }
    CollectLeafColumns(reader->manifest().schema_fields[static_cast<size_t>(index)], &leaves);
  }
  ARROW_ASSIGN_OR_RAISE(auto table, reader->ReadTable(leaves));
  // ReadTable keeps the file's column order; return the requested one.
  std::vector<int> order;
  for (const auto& name : columns) {
    order.push_back(table->schema()->GetFieldIndex(name));
  }
  return table->SelectColumns(order);
}

arrow::Result<std::shared_ptr<arrow::Table>> ReadParquetTable(
    const std::shared_ptr<arrow::fs::FileSystem>& filesystem, const std::string& path,
    const std::vector<std::string>& columns) {
  ARROW_ASSIGN_OR_RAISE(auto info, filesystem->GetFileInfo(path));

  if (info.type() == arrow::fs::FileType::File) {
    return ReadParquetFile(filesystem, info.path(), columns);
  }

  if (info.type() == arrow::fs::FileType::Directory) {
    arrow::fs::FileSelector selector;
    selector.base_dir = info.path();
    selector.recursive = true;
    ARROW_ASSIGN_OR_RAISE(auto entries, filesystem->GetFileInfo(selector));

    std::vector<std::shared_ptr<arrow::Table>> tables;
    for (const auto& entry : entries) {
      if (entry.type() != arrow::fs::FileType::File) {
        continue;
      }
      if (!HasParquetExtension(entry.path())) {
        continue;
      }
      ARROW_ASSIGN_OR_RAISE(auto table, ReadParquetFile(filesystem, entry.path(), columns));
      tables.push_back(table);
    }

    if (tables.empty()) {
      return arrow::Status::Invalid("No parquet files found in directory: ", path);
    }

    if (tables.size() == 1) {
      return tables.front();
    }

    return arrow::ConcatenateTables(tables);
  }

  return arrow::Status::Invalid("Unsupported parquet path: ", path);
}
}  // namespace

// ============================================================
// ParquetArrowSource
// ============================================================
class ParquetArrowSource final : public ISourceStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "parquet_arrow_source";
  }

  ParquetArrowSource() {
    FP_LOG_INFO("parquet_arrow_source constructed");
  }

  ~ParquetArrowSource() override {
    FP_LOG_INFO("parquet_arrow_source destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    ParquetArrowSourceConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<ParquetArrowSourceConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("parquet_arrow_source invalid config: " + error);
      return false;
    }

    if (cfg.path().empty()) {
      FP_LOG_ERROR("parquet_arrow_source requires path");
      return false;
    }

    std::vector<std::string> columns(cfg.columns().begin(), cfg.columns().end());
    if (std::set<std::string>(columns.begin(), columns.end()).size() != columns.size()) {
      FP_LOG_ERROR("parquet_arrow_source columns lists a column twice");
      return false;
    }

    config_ = std::move(cfg);
    record_batches_.clear();
    table_.reset();
    batch_index_ = 0;
    table_emitted_ = false;

    auto fs_result = ResolveFileSystem(config_.path(), config_.common());
    if (!fs_result.ok()) {
      FP_LOG_ERROR("parquet_arrow_source failed to resolve filesystem: " +
                   fs_result.status().ToString());
      return false;
    }

    auto fs_and_path = *fs_result;
    auto table_result = ReadParquetTable(fs_and_path.first, fs_and_path.second, columns);
    if (!table_result.ok()) {
      FP_LOG_ERROR("parquet_arrow_source failed to read parquet: " +
                   table_result.status().ToString());
      return false;
    }

    table_ = *table_result;

    if (config_.output_type() == flowpipe_arrow::common::OUTPUT_TYPE_RECORD_BATCH) {
      arrow::TableBatchReader reader(*table_);
      if (config_.has_batch_size() && config_.batch_size() > 0) {
        reader.set_chunksize(static_cast<int64_t>(config_.batch_size()));
      }
      std::shared_ptr<arrow::RecordBatch> batch;
      while (true) {
        auto status = reader.ReadNext(&batch);
        if (!status.ok()) {
          FP_LOG_ERROR("parquet_arrow_source failed reading batches: " + status.ToString());
          return false;
        }
        if (!batch) {
          break;
        }
        record_batches_.push_back(batch);
      }
    }

    FP_LOG_INFO("parquet_arrow_source configured");
    return true;
  }

  // ------------------------------------------------------------
  // ISourceStage
  // ------------------------------------------------------------
  bool produce(StageContext& ctx, Payload& payload) override {
    if (ctx.stop.stop_requested()) {
      FP_LOG_DEBUG("parquet_arrow_source stop requested, skipping produce");
      return false;
    }

    if (!table_) {
      FP_LOG_ERROR("parquet_arrow_source table not loaded");
      return false;
    }

    std::shared_ptr<arrow::Buffer> buffer;
    if (config_.output_type() == flowpipe_arrow::common::OUTPUT_TYPE_RECORD_BATCH) {
      if (batch_index_ >= record_batches_.size()) {
        FP_LOG_DEBUG("parquet_arrow_source finished record batches");
        return false;
      }

      auto buffer_result = SerializeRecordBatch(record_batches_[batch_index_]);
      if (!buffer_result.ok()) {
        FP_LOG_ERROR("parquet_arrow_source failed to serialize record batch: " +
                     buffer_result.status().ToString());
        return false;
      }
      buffer = *buffer_result;
      ++batch_index_;
    } else {
      if (table_emitted_) {
        FP_LOG_DEBUG("parquet_arrow_source table already emitted");
        return false;
      }

      auto buffer_result = SerializeTable(table_);
      if (!buffer_result.ok()) {
        FP_LOG_ERROR("parquet_arrow_source failed to serialize table: " +
                     buffer_result.status().ToString());
        return false;
      }
      buffer = *buffer_result;
      table_emitted_ = true;
    }

    auto payload_buffer = AllocatePayloadBuffer(buffer->size());
    if (!payload_buffer) {
      FP_LOG_ERROR("parquet_arrow_source failed to allocate payload");
      return false;
    }

    if (buffer->size() > 0) {
      std::memcpy(payload_buffer.get(), buffer->data(), buffer->size());
    }

    payload = Payload(std::move(payload_buffer), buffer->size());
    FP_LOG_DEBUG("parquet_arrow_source produced payload");
    return true;
  }

 private:
  ParquetArrowSourceConfig config_{};
  std::shared_ptr<arrow::Table> table_{};
  std::vector<std::shared_ptr<arrow::RecordBatch>> record_batches_{};
  size_t batch_index_{0};
  bool table_emitted_{false};
};

// ============================================================
// Plugin entry points
// ============================================================
// Plugin ABI version; the runtime refuses plugins without it.
FLOWPIPE_DECLARE_STAGE_ABI();

extern "C" {

FLOWPIPE_PLUGIN_API
IStage* flowpipe_create_stage() {
  FP_LOG_INFO("creating parquet_arrow_source stage");
  return new ParquetArrowSource();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying parquet_arrow_source stage");
  delete stage;
}

}  // extern "C"
