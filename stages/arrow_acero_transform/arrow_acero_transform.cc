#include <arrow/acero/exec_plan.h>
#include <arrow/acero/options.h>
#include <arrow/api.h>
#include <arrow/buffer.h>
#include <arrow/compute/api.h>
#include <arrow/compute/initialize.h>
#include <arrow/filesystem/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <google/protobuf/struct.pb.h>
#include <parquet/arrow/reader.h>
#include <parquet/arrow/schema.h>

#include <cstring>
#include <filesystem>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <variant>
#include <vector>

#include "acero_expression.h"
#include "arrow_acero_transform.pb.h"
#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "util/arrow.h"

using namespace flowpipe;

namespace acero_v1 = flowpipe::v1::stages::arrow::acero::transform::v1;
using ArrowAceroTransformConfig = acero_v1::ArrowAceroTransformConfig;

namespace {

namespace ac = arrow::acero;
namespace cp = arrow::compute;

constexpr int64_t kDefaultBatchSize = 64 * 1024;

// ------------------------------------------------------------
// Payload <-> table (the same IPC stream format as the other Arrow stages)
// ------------------------------------------------------------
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

arrow::Result<std::shared_ptr<arrow::Buffer>> SerializeResult(
    const std::shared_ptr<arrow::Table>& table, flowpipe_arrow::common::OutputType output_type) {
  ARROW_ASSIGN_OR_RAISE(auto buffer_output, arrow::io::BufferOutputStream::Create());
  ARROW_ASSIGN_OR_RAISE(auto writer, arrow::ipc::MakeStreamWriter(buffer_output, table->schema()));
  if (output_type == flowpipe_arrow::common::OUTPUT_TYPE_RECORD_BATCH) {
    ARROW_ASSIGN_OR_RAISE(auto batch, table->CombineChunksToBatch());
    ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(*batch));
  } else {
    arrow::TableBatchReader reader(*table);
    std::shared_ptr<arrow::RecordBatch> batch;
    while (true) {
      ARROW_RETURN_NOT_OK(reader.ReadNext(&batch));
      if (!batch) {
        break;
      }
      ARROW_RETURN_NOT_OK(writer->WriteRecordBatch(*batch));
    }
  }
  ARROW_RETURN_NOT_OK(writer->Close());
  return buffer_output->Finish();
}

// ------------------------------------------------------------
// Side tables (Parquet, read like parquet_arrow_source)
// ------------------------------------------------------------
void CollectLeafColumns(const parquet::arrow::SchemaField& field, std::vector<int>* out) {
  if (field.children.empty()) {
    out->push_back(field.column_index);
    return;
  }
  for (const auto& child : field.children) {
    CollectLeafColumns(child, out);
  }
}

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
  std::vector<int> leaves;
  for (const auto& name : columns) {
    const int index = schema->GetFieldIndex(name);
    if (index < 0) {
      return arrow::Status::Invalid("column '", name, "' not found in ", path);
    }
    CollectLeafColumns(reader->manifest().schema_fields[static_cast<size_t>(index)], &leaves);
  }
  ARROW_ASSIGN_OR_RAISE(auto table, reader->ReadTable(leaves));
  // ReadTable returns the file's column order; return the requested one.
  std::vector<int> order;
  for (const auto& name : columns) {
    order.push_back(table->schema()->GetFieldIndex(name));
  }
  return table->SelectColumns(order);
}

arrow::Result<std::shared_ptr<arrow::Table>> ReadSideTable(const acero_v1::SideTable& side) {
  std::vector<std::string> columns(side.columns().begin(), side.columns().end());
  std::set<std::string> unique(columns.begin(), columns.end());
  if (unique.size() != columns.size()) {
    return arrow::Status::Invalid("columns lists a column twice");
  }
  ARROW_ASSIGN_OR_RAISE(auto fs_and_path, ResolveFileSystem(side.path(), side.common()));
  const auto& [filesystem, path] = fs_and_path;
  ARROW_ASSIGN_OR_RAISE(auto info, filesystem->GetFileInfo(path));
  if (info.type() == arrow::fs::FileType::File) {
    return ReadParquetFile(filesystem, info.path(), columns);
  }
  if (info.type() != arrow::fs::FileType::Directory) {
    return arrow::Status::Invalid("side table not found: ", side.path());
  }
  arrow::fs::FileSelector selector;
  selector.base_dir = info.path();
  selector.recursive = true;
  ARROW_ASSIGN_OR_RAISE(auto entries, filesystem->GetFileInfo(selector));
  std::vector<std::shared_ptr<arrow::Table>> tables;
  for (const auto& entry : entries) {
    if (entry.type() == arrow::fs::FileType::File &&
        std::filesystem::path(entry.path()).extension() == ".parquet") {
      ARROW_ASSIGN_OR_RAISE(auto table, ReadParquetFile(filesystem, entry.path(), columns));
      tables.push_back(std::move(table));
    }
  }
  if (tables.empty()) {
    return arrow::Status::Invalid("no parquet files in side table directory: ", side.path());
  }
  return arrow::ConcatenateTables(tables);
}

// ------------------------------------------------------------
// Plan
// ------------------------------------------------------------
struct FilterPlan {
  cp::Expression expr;
};

struct ProjectPlan {
  std::vector<cp::Expression> exprs;
  std::vector<std::string> names;
};

struct AggregatePlan {
  std::vector<std::string> keys;
  // Columns fed to the aggregate node: the keys, then one per aggregate input.
  std::vector<cp::Expression> pre_exprs;
  std::vector<std::string> pre_names;
  std::vector<cp::Aggregate> aggregates;
};

struct JoinPlan {
  std::shared_ptr<arrow::Table> right;
  ac::HashJoinNodeOptions options;
};

struct OrderByPlan {
  cp::Ordering ordering;
};

struct LimitPlan {
  int64_t offset;
  int64_t count;
};

using StepPlan =
    std::variant<FilterPlan, ProjectPlan, AggregatePlan, JoinPlan, OrderByPlan, LimitPlan>;

struct Plan {
  std::vector<StepPlan> steps;
  flowpipe_arrow::common::OutputType output_type = flowpipe_arrow::common::OUTPUT_TYPE_TABLE;
  bool use_threads = true;
  int64_t batch_size = kDefaultBatchSize;
};

struct AggregateFunction {
  const char* name;
  const char* function;  // scalar function; the grouped one is "hash_" + this
  enum Options { kScalar, kCount, kVariance0, kVariance1, kNone } options;
};

constexpr AggregateFunction kAggregateFunctions[] = {
    {"sum", "sum", AggregateFunction::kScalar},
    {"mean", "mean", AggregateFunction::kScalar},
    {"avg", "mean", AggregateFunction::kScalar},
    {"min", "min", AggregateFunction::kScalar},
    {"max", "max", AggregateFunction::kScalar},
    {"product", "product", AggregateFunction::kScalar},
    {"count", "count", AggregateFunction::kCount},
    {"count_distinct", "count_distinct", AggregateFunction::kCount},
    {"count_all", "count_all", AggregateFunction::kNone},
    {"stddev", "stddev", AggregateFunction::kVariance1},
    {"stddev_samp", "stddev", AggregateFunction::kVariance1},
    {"stddev_pop", "stddev", AggregateFunction::kVariance0},
    {"variance", "variance", AggregateFunction::kVariance1},
    {"var_samp", "variance", AggregateFunction::kVariance1},
    {"var_pop", "variance", AggregateFunction::kVariance0},
    {"approximate_median", "approximate_median", AggregateFunction::kScalar},
};

std::shared_ptr<cp::FunctionOptions> AggregateOptions(AggregateFunction::Options options) {
  switch (options) {
    case AggregateFunction::kScalar:
      return std::make_shared<cp::ScalarAggregateOptions>();
    case AggregateFunction::kCount:
      return std::make_shared<cp::CountOptions>(cp::CountOptions::ONLY_VALID);
    case AggregateFunction::kVariance0:
      return std::make_shared<cp::VarianceOptions>(0);
    case AggregateFunction::kVariance1:
      return std::make_shared<cp::VarianceOptions>(1);
    case AggregateFunction::kNone:
      break;
  }
  return nullptr;
}

arrow::Result<cp::Expression> Parse(const std::string& what, const std::string& text,
                                    const flowpipe_acero::ExpressionBindings* bindings = nullptr) {
  if (text.empty()) {
    return arrow::Status::Invalid(what, " is empty");
  }
  auto result = flowpipe_acero::ParseExpression(text, bindings);
  if (!result.ok()) {
    return arrow::Status::Invalid(what, ": ", result.status().message());
  }
  return result;
}

arrow::Result<StepPlan> BuildFilter(const acero_v1::FilterStep& step) {
  ARROW_ASSIGN_OR_RAISE(auto expr, Parse("expr", step.expr()));
  return FilterPlan{std::move(expr)};
}

arrow::Result<StepPlan> BuildProject(const acero_v1::ProjectStep& step) {
  if (step.columns().empty()) {
    return arrow::Status::Invalid("columns is empty");
  }
  ProjectPlan plan;
  flowpipe_acero::ExpressionBindings bindings;
  std::set<std::string> names;
  for (int i = 0; i < step.columns_size(); ++i) {
    const auto& column = step.columns(i);
    const std::string what = "columns[" + std::to_string(i) + "]";
    ARROW_ASSIGN_OR_RAISE(auto expr, Parse(what + ".expr", column.expr(), &bindings));
    std::string name = column.name();
    if (name.empty()) {
      const auto* ref = expr.field_ref();
      if (ref == nullptr || ref->name() == nullptr) {
        return arrow::Status::Invalid(what,
                                      ".name is required for an expression that is not a "
                                      "bare column name");
      }
      name = *ref->name();
    }
    if (!names.insert(name).second) {
      return arrow::Status::Invalid(what, ": duplicate column name '", name, "'");
    }
    bindings[name] = expr;
    plan.exprs.push_back(std::move(expr));
    plan.names.push_back(std::move(name));
  }
  return plan;
}

arrow::Result<StepPlan> BuildAggregate(const acero_v1::AggregateStep& step) {
  if (step.keys().empty() && step.aggregates().empty()) {
    return arrow::Status::Invalid("needs keys or aggregates");
  }
  AggregatePlan plan;
  std::set<std::string> names;
  for (const auto& key : step.keys()) {
    if (key.empty()) {
      return arrow::Status::Invalid("keys has an empty name");
    }
    if (!names.insert(key).second) {
      return arrow::Status::Invalid("duplicate key '", key, "'");
    }
    plan.keys.push_back(key);
    plan.pre_exprs.push_back(cp::field_ref(key));
    plan.pre_names.push_back(key);
  }
  const bool grouped = !plan.keys.empty();
  for (int i = 0; i < step.aggregates_size(); ++i) {
    const auto& aggregate = step.aggregates(i);
    const std::string what = "aggregates[" + std::to_string(i) + "]";
    const auto function_name = flowpipe_acero::detail::Lower(aggregate.function());
    const AggregateFunction* function = nullptr;
    for (const auto& candidate : kAggregateFunctions) {
      if (function_name == candidate.name) {
        function = &candidate;
      }
    }
    if (function == nullptr) {
      return arrow::Status::Invalid(what, ": unknown aggregate function '", aggregate.function(),
                                    "'");
    }
    if (aggregate.name().empty()) {
      return arrow::Status::Invalid(what, ".name is required");
    }
    if (!names.insert(aggregate.name()).second) {
      return arrow::Status::Invalid(what, ": duplicate output name '", aggregate.name(), "'");
    }
    const std::string arrow_function =
        (grouped ? std::string("hash_") : std::string()) + function->function;
    if (function->options == AggregateFunction::kNone) {
      if (!aggregate.expr().empty()) {
        return arrow::Status::Invalid(what, ": count_all takes no expr");
      }
      plan.aggregates.emplace_back(arrow_function, nullptr, std::vector<arrow::FieldRef>{},
                                   aggregate.name());
      continue;
    }
    if (aggregate.expr().empty()) {
      return arrow::Status::Invalid(what, ": ", function_name,
                                    " needs an expr (count_all counts rows)");
    }
    ARROW_ASSIGN_OR_RAISE(auto expr, Parse(what + ".expr", aggregate.expr()));
    const std::string input = "__fp_agg_" + std::to_string(i);
    plan.pre_exprs.push_back(std::move(expr));
    plan.pre_names.push_back(input);
    plan.aggregates.emplace_back(arrow_function, AggregateOptions(function->options),
                                 arrow::FieldRef(input), aggregate.name());
  }
  return plan;
}

arrow::Result<StepPlan> BuildJoin(const acero_v1::JoinStep& step) {
  if (step.table().path().empty()) {
    return arrow::Status::Invalid("table.path is required");
  }
  if (step.left_keys().empty() || step.left_keys_size() != step.right_keys_size()) {
    return arrow::Status::Invalid("left_keys and right_keys must be non-empty and the same length");
  }
  auto right = ReadSideTable(step.table());
  if (!right.ok()) {
    return arrow::Status::Invalid("cannot load side table ", step.table().path(), ": ",
                                  right.status().message());
  }
  std::vector<arrow::FieldRef> left_keys;
  std::vector<arrow::FieldRef> right_keys;
  for (const auto& key : step.left_keys()) {
    left_keys.emplace_back(key);
  }
  for (const auto& key : step.right_keys()) {
    if ((*right)->schema()->GetFieldIndex(key) < 0) {
      return arrow::Status::Invalid("right key '", key, "' is not a column of the side table");
    }
    right_keys.emplace_back(key);
  }
  ac::JoinType type = ac::JoinType::INNER;
  switch (step.type()) {
    case acero_v1::JOIN_TYPE_LEFT_OUTER:
      type = ac::JoinType::LEFT_OUTER;
      break;
    case acero_v1::JOIN_TYPE_RIGHT_OUTER:
      type = ac::JoinType::RIGHT_OUTER;
      break;
    case acero_v1::JOIN_TYPE_FULL_OUTER:
      type = ac::JoinType::FULL_OUTER;
      break;
    case acero_v1::JOIN_TYPE_LEFT_SEMI:
      type = ac::JoinType::LEFT_SEMI;
      break;
    case acero_v1::JOIN_TYPE_LEFT_ANTI:
      type = ac::JoinType::LEFT_ANTI;
      break;
    case acero_v1::JOIN_TYPE_RIGHT_SEMI:
      type = ac::JoinType::RIGHT_SEMI;
      break;
    case acero_v1::JOIN_TYPE_RIGHT_ANTI:
      type = ac::JoinType::RIGHT_ANTI;
      break;
    default:
      break;
  }
  ac::HashJoinNodeOptions options(type, std::move(left_keys), std::move(right_keys),
                                  cp::literal(true),
                                  step.has_left_suffix() ? step.left_suffix() : "",
                                  step.has_right_suffix() ? step.right_suffix() : "_right");
  return JoinPlan{*right, std::move(options)};
}

arrow::Result<StepPlan> BuildOrderBy(const acero_v1::OrderByStep& step) {
  if (step.keys().empty()) {
    return arrow::Status::Invalid("keys is empty");
  }
  std::vector<cp::SortKey> keys;
  for (const auto& key : step.keys()) {
    if (key.field().empty()) {
      return arrow::Status::Invalid("a sort key has no field");
    }
    keys.emplace_back(key.field(),
                      key.descending() ? cp::SortOrder::Descending : cp::SortOrder::Ascending,
                      key.nulls_first() ? cp::NullPlacement::AtStart : cp::NullPlacement::AtEnd);
  }
  return OrderByPlan{cp::Ordering(std::move(keys))};
}

arrow::Result<StepPlan> BuildLimit(const acero_v1::LimitStep& step, bool ordered) {
  if (step.count() < 0 || step.offset() < 0) {
    return arrow::Status::Invalid("count and offset must be >= 0");
  }
  if (!ordered) {
    return arrow::Status::Invalid(
        "needs a defined row order: put an order_by step before it (aggregate and join steps do "
        "not keep row order)");
  }
  return LimitPlan{step.offset(), step.count()};
}

arrow::Result<Plan> BuildPlan(const ArrowAceroTransformConfig& config) {
  static const arrow::Status compute_initialized = cp::Initialize();
  ARROW_RETURN_NOT_OK(compute_initialized);

  if (config.steps().empty()) {
    return arrow::Status::Invalid("steps is empty");
  }
  if (config.has_batch_size() && config.batch_size() <= 0) {
    return arrow::Status::Invalid("batch_size must be > 0");
  }
  Plan plan;
  plan.output_type = config.output_type();
  plan.use_threads = !config.has_use_threads() || config.use_threads();
  plan.batch_size = config.has_batch_size() ? config.batch_size() : kDefaultBatchSize;

  bool ordered = true;  // a table source has an implicit order
  for (int i = 0; i < config.steps_size(); ++i) {
    const auto& step = config.steps(i);
    arrow::Result<StepPlan> built = arrow::Status::Invalid("no step type set");
    std::string kind = "step";
    switch (step.step_case()) {
      case acero_v1::Step::kFilter:
        kind = "filter";
        built = BuildFilter(step.filter());
        break;
      case acero_v1::Step::kProject:
        kind = "project";
        built = BuildProject(step.project());
        break;
      case acero_v1::Step::kAggregate:
        kind = "aggregate";
        built = BuildAggregate(step.aggregate());
        ordered = false;
        break;
      case acero_v1::Step::kJoin:
        kind = "join";
        built = BuildJoin(step.join());
        ordered = false;
        break;
      case acero_v1::Step::kOrderBy:
        kind = "order_by";
        built = BuildOrderBy(step.order_by());
        ordered = true;
        break;
      case acero_v1::Step::kLimit:
        kind = "limit";
        built = BuildLimit(step.limit(), ordered);
        break;
      case acero_v1::Step::STEP_NOT_SET:
        break;
    }
    if (!built.ok()) {
      return arrow::Status::Invalid("steps[", i, "] (", kind, "): ", built.status().message());
    }
    plan.steps.push_back(std::move(*built));
  }
  return plan;
}

// Expressions for the rows `decl` produces (see AdaptLiteralsToDecimals).
arrow::Result<std::vector<cp::Expression>> Adapt(const ac::Declaration& decl,
                                                 const std::vector<cp::Expression>& exprs) {
  ARROW_ASSIGN_OR_RAISE(auto schema, ac::DeclarationToSchema(decl));
  std::vector<cp::Expression> adapted;
  adapted.reserve(exprs.size());
  for (const auto& expr : exprs) {
    adapted.push_back(flowpipe_acero::AdaptLiteralsToDecimals(expr, *schema));
  }
  return adapted;
}

arrow::Result<ac::Declaration> ToDeclaration(const Plan& plan,
                                             std::shared_ptr<arrow::Table> input) {
  ac::Declaration decl{"table_source",
                       ac::TableSourceNodeOptions(std::move(input), plan.batch_size)};
  for (const auto& step : plan.steps) {
    if (const auto* filter = std::get_if<FilterPlan>(&step)) {
      ARROW_ASSIGN_OR_RAISE(auto exprs, Adapt(decl, {filter->expr}));
      decl = ac::Declaration{"filter", {std::move(decl)}, ac::FilterNodeOptions(exprs[0])};
    } else if (const auto* project = std::get_if<ProjectPlan>(&step)) {
      ARROW_ASSIGN_OR_RAISE(auto exprs, Adapt(decl, project->exprs));
      decl = ac::Declaration{
          "project", {std::move(decl)}, ac::ProjectNodeOptions(std::move(exprs), project->names)};
    } else if (const auto* aggregate = std::get_if<AggregatePlan>(&step)) {
      ARROW_ASSIGN_OR_RAISE(auto exprs, Adapt(decl, aggregate->pre_exprs));
      decl = ac::Declaration{"project",
                             {std::move(decl)},
                             ac::ProjectNodeOptions(std::move(exprs), aggregate->pre_names)};
      std::vector<arrow::FieldRef> keys(aggregate->keys.begin(), aggregate->keys.end());
      decl = ac::Declaration{"aggregate",
                             {std::move(decl)},
                             ac::AggregateNodeOptions(aggregate->aggregates, std::move(keys))};
    } else if (const auto* join = std::get_if<JoinPlan>(&step)) {
      ac::Declaration right{"table_source",
                            ac::TableSourceNodeOptions(join->right, plan.batch_size)};
      decl = ac::Declaration{"hashjoin", {std::move(decl), std::move(right)}, join->options};
    } else if (const auto* order_by = std::get_if<OrderByPlan>(&step)) {
      decl = ac::Declaration{
          "order_by", {std::move(decl)}, ac::OrderByNodeOptions(order_by->ordering)};
    } else {
      const auto& limit = std::get<LimitPlan>(step);
      decl = ac::Declaration{
          "fetch", {std::move(decl)}, ac::FetchNodeOptions(limit.offset, limit.count)};
    }
  }
  return decl;
}

arrow::Result<std::shared_ptr<arrow::Table>> RunPlan(const Plan& plan,
                                                     std::shared_ptr<arrow::Table> input) {
  ARROW_ASSIGN_OR_RAISE(auto decl, ToDeclaration(plan, std::move(input)));
  return ac::DeclarationToTable(std::move(decl), plan.use_threads);
}

// ============================================================
// ArrowAceroTransform
// ============================================================
// In the anonymous namespace, with the plan types it holds.
class ArrowAceroTransform final : public ITransformStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "arrow_acero_transform";
  }

  ArrowAceroTransform() {
    FP_LOG_INFO("arrow_acero_transform constructed");
  }

  ~ArrowAceroTransform() override {
    FP_LOG_INFO("arrow_acero_transform destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    ArrowAceroTransformConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<ArrowAceroTransformConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("arrow_acero_transform invalid config: " + error);
      return false;
    }
    auto plan = BuildPlan(cfg);
    if (!plan.ok()) {
      FP_LOG_ERROR("arrow_acero_transform invalid config: " + plan.status().message());
      return false;
    }
    plan_ = std::make_shared<const Plan>(std::move(*plan));
    FP_LOG_INFO("arrow_acero_transform configured");
    return true;
  }

  // ------------------------------------------------------------
  // ITransformStage
  // ------------------------------------------------------------
  // The whole plan runs once per input payload. Safe to call concurrently
  // (threads > 1): the plan is immutable and each call builds its own Acero
  // plan.
  void process(StageContext& ctx, const Payload& input, Payload& output) override {
    if (ctx.stop.stop_requested()) {
      FP_LOG_DEBUG("arrow_acero_transform stop requested, skipping payload");
      return;
    }
    if (!plan_) {
      throw std::runtime_error("arrow_acero_transform is not configured");
    }
    if (input.empty()) {
      FP_LOG_DEBUG("arrow_acero_transform received empty payload");
      return;
    }

    auto table = ReadTableFromPayload(input);
    if (!table.ok()) {
      throw std::runtime_error(
          "arrow_acero_transform cannot read the input as an Arrow IPC "
          "stream: " +
          table.status().ToString());
    }
    auto result = RunPlan(*plan_, *table);
    if (!result.ok()) {
      throw std::runtime_error("arrow_acero_transform query failed: " + result.status().ToString());
    }
    auto buffer = SerializeResult(*result, plan_->output_type);
    if (!buffer.ok()) {
      throw std::runtime_error("arrow_acero_transform cannot serialize the result: " +
                               buffer.status().ToString());
    }

    const auto size = static_cast<size_t>((*buffer)->size());
    auto payload_buffer = AllocatePayloadBuffer(size);
    if (!payload_buffer) {
      throw std::runtime_error("arrow_acero_transform failed to allocate the output payload");
    }
    if (size > 0) {
      std::memcpy(payload_buffer.get(), (*buffer)->data(), size);
    }
    // Keep output.meta (the runtime copies the input's trace context there).
    output.buffer = std::move(payload_buffer);
    output.size = size;
    FP_LOG_DEBUG("arrow_acero_transform produced payload");
  }

 private:
  std::shared_ptr<const Plan> plan_{};
};

}  // namespace

// ============================================================
// Plugin entry points
// ============================================================
// Plugin ABI version; the runtime refuses plugins without it.
FLOWPIPE_DECLARE_STAGE_ABI();

extern "C" {

FLOWPIPE_PLUGIN_API
IStage* flowpipe_create_stage() {
  FP_LOG_INFO("creating arrow_acero_transform stage");
  return new ArrowAceroTransform();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying arrow_acero_transform stage");
  delete stage;
}

}  // extern "C"
