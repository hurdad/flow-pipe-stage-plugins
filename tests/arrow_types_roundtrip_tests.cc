// Every Arrow data type through every Arrow file format the stages support.
//
// For each (format, type) pair a one-column table (nulls and edge values in
// every column) is written by the format's sink stage and read back by the
// matching source stage, both loaded with dlopen() the way flow_runtime loads
// them. json_arrow_source is checked from a JSON-lines file the test writes,
// for the types JSON can express. The outcome is compared with kExpected
// below, so a failure names the format and the type:
//
//   exact          same type, same values
//   as:<type>      read back as <type>, values preserved (documented conversion)
//   sink-error     the sink logged an error and wrote nothing readable; it does
//                  not throw, so under flow_runtime the job still exits 0
//   sink-throws    the sink threw, failing the flow (parquet_arrow_sink)
//   source-error   the sink wrote a file, the source refuses it
//   json-reject    json_arrow_source refuses the JSON for this type
//   n/a            the format cannot express the type at all (JSON only)
//   differ:...     values changed silently (a bug)
//   crash:<sig>, hang
//
// Each case runs in a forked child process, so a crash or hang in one stage
// fails only that case. The parent never touches Arrow itself.

#include <arrow/api.h>
#include <arrow/compute/api.h>
#include <arrow/io/api.h>
#include <arrow/ipc/api.h>
#include <arrow/json/from_string.h>
#include <arrow/util/float16.h>
#include <dlfcn.h>
#include <fcntl.h>
#include <google/protobuf/struct.pb.h>
#include <google/protobuf/util/json_util.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <functional>
#include <iterator>
#include <limits>
#include <map>
#include <optional>
#include <sstream>
#include <string>
#include <vector>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/local_logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/stage.h"

namespace {

using ArrayPtr = std::shared_ptr<arrow::Array>;
using MakeFn = std::function<arrow::Result<ArrayPtr>()>;

// ------------------------------------------------------------
// Test data: one array per type
// ------------------------------------------------------------
arrow::Result<ArrayPtr> FromJson(const std::shared_ptr<arrow::DataType>& type,
                                 const std::string& json) {
  return arrow::json::ArrayFromJSONString(type, json);
}

template <typename Builder, typename T>
arrow::Result<ArrayPtr> Floats(const std::vector<std::optional<T>>& values) {
  Builder builder;
  for (const auto& v : values) {
    ARROW_RETURN_NOT_OK(v ? builder.Append(*v) : builder.AppendNull());
  }
  return builder.Finish();
}

arrow::Result<ArrayPtr> HalfFloats() {
  arrow::HalfFloatBuilder builder;
  for (float f : {1.5f, -2.25f, 65504.0f, -0.0f}) {
    ARROW_RETURN_NOT_OK(builder.Append(arrow::util::Float16(f).bits()));
  }
  ARROW_RETURN_NOT_OK(builder.Append(arrow::util::Float16(INFINITY).bits()));
  ARROW_RETURN_NOT_OK(builder.AppendNull());
  return builder.Finish();
}

template <typename Builder>
arrow::Result<ArrayPtr> Binaries(Builder builder) {
  const std::string weird("\x00\xff\x80 bytes", 9);
  ARROW_RETURN_NOT_OK(builder.Append(""));
  ARROW_RETURN_NOT_OK(builder.Append(weird));
  ARROW_RETURN_NOT_OK(builder.Append("plain"));
  ARROW_RETURN_NOT_OK(builder.AppendNull());
  return builder.Finish();
}

arrow::Result<ArrayPtr> Cast(const arrow::Result<ArrayPtr>& input,
                             const std::shared_ptr<arrow::DataType>& type) {
  ARROW_ASSIGN_OR_RAISE(auto array, input);
  return arrow::compute::Cast(*array, type);
}

const char* kStrings =
    R"(["", "plain", "ünïcödé ✓ 😀", "with,comma \"quote\"", "line\nbreak", null])";
const double kInf = std::numeric_limits<double>::infinity();
const double kNaN = std::numeric_limits<double>::quiet_NaN();

struct TypeCase {
  std::string name;
  MakeFn make;
  // Values for JSON: NaN and infinities have no JSON spelling.
  MakeFn make_json = nullptr;
};

std::vector<TypeCase> MakeAllTypes() {
  using arrow::int16;
  using arrow::int32;
  using arrow::utf8;
  std::vector<TypeCase> t;
  t.push_back({"null", [] { return arrow::MakeArrayOfNull(arrow::null(), 4); }});
  t.push_back({"bool", [] { return FromJson(arrow::boolean(), "[true, false, null, true]"); }});
  t.push_back({"int8", [] { return FromJson(arrow::int8(), "[-128, 127, 0, null]"); }});
  t.push_back({"int16", [] { return FromJson(int16(), "[-32768, 32767, 0, null]"); }});
  t.push_back({"int32", [] { return FromJson(int32(), "[-2147483648, 2147483647, 0, null]"); }});
  t.push_back({"int64", [] {
                 return FromJson(arrow::int64(),
                                 "[-9223372036854775808, 9223372036854775807, 0, null]");
               }});
  t.push_back({"uint8", [] { return FromJson(arrow::uint8(), "[0, 255, 1, null]"); }});
  t.push_back({"uint16", [] { return FromJson(arrow::uint16(), "[0, 65535, 1, null]"); }});
  t.push_back({"uint32", [] { return FromJson(arrow::uint32(), "[0, 4294967295, 1, null]"); }});
  t.push_back(
      {"uint64", [] { return FromJson(arrow::uint64(), "[0, 18446744073709551615, 1, null]"); }});
  t.push_back({"float16", HalfFloats,
               [] { return FromJson(arrow::float16(), "[1.5, -2.25, 65504, null]"); }});
  t.push_back(
      {"float32",
       [] {
         return Floats<arrow::FloatBuilder, float>(
             {1.5f, -0.0f, std::numeric_limits<float>::max(),
              std::numeric_limits<float>::denorm_min(), static_cast<float>(kNaN),
              static_cast<float>(kInf), static_cast<float>(-kInf), std::nullopt});
       },
       [] { return FromJson(arrow::float32(), "[1.5, -0.0, 3.4028234663852886e38, null]"); }});
  t.push_back({"float64",
               [] {
                 return Floats<arrow::DoubleBuilder, double>(
                     {1.5, -0.0, std::numeric_limits<double>::max(),
                      std::numeric_limits<double>::denorm_min(), kNaN, kInf, -kInf, std::nullopt});
               },
               [] {
                 return FromJson(arrow::float64(),
                                 "[1.5, -0.0, 1.7976931348623157e308, 5e-324, null]");
               }});
  t.push_back({"decimal32(9,2)", [] {
                 return FromJson(arrow::decimal32(9, 2),
                                 R"(["1234567.89", "-0.01", "0.00", null])");
               }});
  t.push_back({"decimal64(18,4)", [] {
                 return FromJson(arrow::decimal64(18, 4),
                                 R"(["99999999999999.9999", "-1.0000", null])");
               }});
  t.push_back({"decimal128(38,10)", [] {
                 return FromJson(
                     arrow::decimal128(38, 10),
                     R"(["9999999999999999999999999999.9999999999", "-0.0000000001", null])");
               }});
  t.push_back({"decimal128(5,0)",
               [] { return FromJson(arrow::decimal128(5, 0), R"(["99999", "-99999", null])"); }});
  t.push_back(
      {"decimal256(76,20)", [] {
         return FromJson(
             arrow::decimal256(76, 20),
             R"(["12345678901234567890123456789012345678901234567890123456.12345678901234567890", "-1.50000000000000000000", null])");
       }});
  t.push_back({"string", [] { return FromJson(utf8(), kStrings); }});
  t.push_back({"large_string", [] { return FromJson(arrow::large_utf8(), kStrings); }});
  t.push_back({"string_view", [] { return Cast(FromJson(utf8(), kStrings), arrow::utf8_view()); }});
  t.push_back({"binary", [] { return Binaries(arrow::BinaryBuilder()); }});
  t.push_back({"large_binary", [] { return Binaries(arrow::LargeBinaryBuilder()); }});
  t.push_back({"binary_view", [] { return Binaries(arrow::BinaryViewBuilder()); }});
  t.push_back({"fixed_size_binary(3)", []() -> arrow::Result<ArrayPtr> {
                 arrow::FixedSizeBinaryBuilder builder(arrow::fixed_size_binary(3));
                 ARROW_RETURN_NOT_OK(builder.Append(std::string("\x00\x01\xff", 3)));
                 ARROW_RETURN_NOT_OK(builder.Append(std::string("abc")));
                 ARROW_RETURN_NOT_OK(builder.AppendNull());
                 return builder.Finish();
               }});
  // 0001-01-01, 1969-12-31, epoch, 9999-12-31.
  t.push_back(
      {"date32", [] { return FromJson(arrow::date32(), "[-719162, -1, 0, 2932896, null]"); }});
  t.push_back({"date64", [] {
                 return FromJson(arrow::date64(),
                                 "[-62135596800000, -86400000, 0, 253402214400000, null]");
               }});
  t.push_back({"time32[s]", [] {
                 return FromJson(arrow::time32(arrow::TimeUnit::SECOND), "[0, 86399, null]");
               }});
  t.push_back({"time32[ms]", [] {
                 return FromJson(arrow::time32(arrow::TimeUnit::MILLI), "[0, 86399999, 1, null]");
               }});
  t.push_back({"time64[us]", [] {
                 return FromJson(arrow::time64(arrow::TimeUnit::MICRO),
                                 "[0, 86399999999, 1, null]");
               }});
  t.push_back({"time64[ns]", [] {
                 return FromJson(arrow::time64(arrow::TimeUnit::NANO),
                                 "[0, 86399999999999, 1, null]");
               }});
  struct Ts {
    const char* name;
    arrow::TimeUnit::type unit;
    const char* tz;
    const char* values;
  };
  // 0001-01-01T00:00:00, 1969-12-31T23:59:59, epoch, 9999-12-31T23:59:59
  // (nanoseconds: 1900-01-01 .. 2262-04-11).
  const char* s = "[-62135596800, -1, 0, 253402300799, null]";
  const char* ms = "[-62135596800000, -1, 0, 253402300799999, null]";
  const char* us = "[-62135596800000000, -1, 0, 253402300799999999, null]";
  const char* ns = "[-2208988800000000000, -1, 0, 9223372036854775807, null]";
  for (const Ts& ts : std::vector<Ts>{
           {"timestamp[s]", arrow::TimeUnit::SECOND, "", s},
           {"timestamp[ms]", arrow::TimeUnit::MILLI, "", ms},
           {"timestamp[us]", arrow::TimeUnit::MICRO, "", us},
           {"timestamp[ns]", arrow::TimeUnit::NANO, "", ns},
           {"timestamp[s,UTC]", arrow::TimeUnit::SECOND, "UTC", s},
           {"timestamp[ms,UTC]", arrow::TimeUnit::MILLI, "UTC", ms},
           {"timestamp[us,UTC]", arrow::TimeUnit::MICRO, "UTC", us},
           {"timestamp[ns,UTC]", arrow::TimeUnit::NANO, "UTC", ns},
           {"timestamp[us,Asia/Kolkata]", arrow::TimeUnit::MICRO, "Asia/Kolkata", us}}) {
    const auto type = arrow::timestamp(ts.unit, ts.tz);
    const std::string values = ts.values;
    t.push_back({ts.name, [type, values] { return FromJson(type, values); }});
  }
  // Within the nanosecond range (1677..2262), which ORC's reader needs.
  t.push_back({"timestamp[us] (1900..2200)", [] {
                 return FromJson(arrow::timestamp(arrow::TimeUnit::MICRO),
                                 "[-2208988800000000, -1, 0, 7258118400000000, null]");
               }});
  t.push_back({"timestamp[ms,UTC] (1900..2200)", [] {
                 return FromJson(arrow::timestamp(arrow::TimeUnit::MILLI, "UTC"),
                                 "[-2208988800000, -1, 0, 7258118400000, null]");
               }});
  for (auto [name, unit] : std::vector<std::pair<const char*, arrow::TimeUnit::type>>{
           {"duration[s]", arrow::TimeUnit::SECOND},
           {"duration[ms]", arrow::TimeUnit::MILLI},
           {"duration[us]", arrow::TimeUnit::MICRO},
           {"duration[ns]", arrow::TimeUnit::NANO}}) {
    const auto type = arrow::duration(unit);
    t.push_back({name, [type] {
                   return FromJson(type, "[-9223372036854775807, 0, 9223372036854775807, null]");
                 }});
  }
  t.push_back(
      {"interval[month]", [] { return FromJson(arrow::month_interval(), "[1, -12, 0, null]"); }});
  t.push_back({"interval[day_time]",
               [] { return FromJson(arrow::day_time_interval(), "[[1, 1000], [-1, -1], null]"); }});
  t.push_back({"interval[month_day_nano]", [] {
                 return FromJson(arrow::month_day_nano_interval(),
                                 "[[1, 2, 3000000000], [-1, -1, -1], null]");
               }});
  t.push_back({"list<int32>",
               [] { return FromJson(arrow::list(int32()), "[[1, 2], [], null, [null, 3]]"); }});
  t.push_back({"large_list<string>", [] {
                 return FromJson(arrow::large_list(utf8()), R"([["a", ""], [], null, [null]])");
               }});
  t.push_back({"list_view<int32>", [] {
                 return FromJson(arrow::list_view(int32()), "[[1, 2], [], null, [null, 3]]");
               }});
  t.push_back({"fixed_size_list<int16,2>", [] {
                 return FromJson(arrow::fixed_size_list(int16(), 2), "[[1, 2], null, [3, null]]");
               }});
  t.push_back({"struct<a,b<c,d>>", [] {
                 auto inner = arrow::struct_(
                     {arrow::field("c", utf8()), arrow::field("d", arrow::list(arrow::float64()))});
                 auto type = arrow::struct_({arrow::field("a", int32()), arrow::field("b", inner)});
                 return FromJson(type,
                                 R"([{"a": 1, "b": {"c": "x", "d": [1.5, null]}},
                                     {"a": null, "b": null}, null,
                                     {"a": -1, "b": {"c": null, "d": []}}])");
               }});
  t.push_back({"map<string,int32>", [] {
                 return FromJson(arrow::map(utf8(), int32()),
                                 R"([[["a", 1], ["b", null]], [], null, [["c", 3]]])");
               }});
  t.push_back({"dense_union<int32,string>", [] {
                 auto type =
                     arrow::dense_union({arrow::field("i", int32()), arrow::field("s", utf8())});
                 return FromJson(type, R"([[0, 5], [1, "x"], [0, null], [1, ""]])");
               }});
  t.push_back({"sparse_union<int32,string>", [] {
                 auto type =
                     arrow::sparse_union({arrow::field("i", int32()), arrow::field("s", utf8())});
                 return FromJson(type, R"([[0, 5], [1, "x"], [0, null], [1, ""]])");
               }});
  t.push_back({"dictionary<int32,string>", [] {
                 return arrow::json::DictArrayFromJSONString(arrow::dictionary(int32(), utf8()),
                                                             "[0, 1, null, 0, 2]",
                                                             R"(["alpha", "", "ünï"])");
               }});
  t.push_back({"run_end_encoded<int32,string>", []() -> arrow::Result<ArrayPtr> {
                 ARROW_ASSIGN_OR_RAISE(auto plain,
                                       FromJson(utf8(), R"(["a", "a", "b", null, null, "c"])"));
                 ARROW_ASSIGN_OR_RAISE(auto encoded, arrow::compute::RunEndEncode(plain));
                 return encoded.make_array();
               }});
  return t;
}

const std::vector<TypeCase>& AllTypes() {
  static const std::vector<TypeCase> types = MakeAllTypes();
  return types;
}

// ------------------------------------------------------------
// Expected outcomes
// ------------------------------------------------------------
enum class Format { kParquet, kOrc, kCsv, kJson };

const char* FormatName(Format f) {
  switch (f) {
    case Format::kParquet:
      return "parquet";
    case Format::kOrc:
      return "orc";
    case Format::kCsv:
      return "csv";
    case Format::kJson:
      return "json";
  }
  return "?";
}

// type -> {parquet, orc, csv, json}. Generated from observed behaviour of
// Arrow 26 through the stages; see the support matrix in
// proto/arrow/README.md. "BUG:" marks outcomes that are reported but not
// failed (silent data changes the stages do not detect).
const std::map<std::string, std::vector<std::string>>& Expected();

// ------------------------------------------------------------
// Plugin loading (as flow_runtime's StageFactory does)
// ------------------------------------------------------------
struct Plugin {
  flowpipe::IStage* stage = nullptr;
  flowpipe::DestroyStageFn destroy = nullptr;
  ~Plugin() {
    if (stage != nullptr && destroy != nullptr) {
      destroy(stage);
    }
  }
};

// ':'-separated plugin paths from the build (tests/CMakeLists.txt).
std::string PluginPath(const std::string& type) {
  std::stringstream all(ARROW_PLUGIN_PATHS);
  std::string path;
  while (std::getline(all, path, ':')) {
    if (std::filesystem::path(path).stem() == "libstage_" + type) {
      return path;
    }
  }
  return "libstage_" + type + ".so";
}

bool Load(const std::string& type, Plugin& plugin, std::string& error) {
  const std::string path = PluginPath(type);
  void* handle = dlopen(path.c_str(), RTLD_NOW | RTLD_LOCAL | RTLD_NODELETE);
  if (handle == nullptr) {
    error = std::string("dlopen ") + path + ": " + dlerror();
    return false;
  }
  auto create = reinterpret_cast<flowpipe::CreateStageFn>(
      dlsym(handle, flowpipe::FLOWPIPE_CREATE_STAGE_SYMBOL));
  plugin.destroy = reinterpret_cast<flowpipe::DestroyStageFn>(
      dlsym(handle, flowpipe::FLOWPIPE_DESTROY_STAGE_SYMBOL));
  if (create == nullptr || plugin.destroy == nullptr) {
    error = "missing entry points in " + path;
    return false;
  }
  plugin.stage = create();
  return plugin.stage != nullptr;
}

google::protobuf::Struct Config(const std::string& json) {
  google::protobuf::Struct config;
  auto status = google::protobuf::util::JsonStringToMessage(json, &config);
  if (!status.ok()) {
    std::fprintf(stderr, "bad config %s: %s\n", json.c_str(), status.ToString().c_str());
  }
  return config;
}

std::string JsonString(const std::string& s) {
  std::string out = "\"";
  for (unsigned char c : s) {
    switch (c) {
      case '"':
        out += "\\\"";
        break;
      case '\\':
        out += "\\\\";
        break;
      case '\n':
        out += "\\n";
        break;
      default:
        if (c < 0x20) {
          char buf[8];
          std::snprintf(buf, sizeof(buf), "\\u%04x", c);
          out += buf;
        } else {
          out += static_cast<char>(c);
        }
    }
  }
  return out + "\"";
}

// ColumnType (proto/arrow/arrow_schema.proto) for an explicit CSV/JSON
// schema, as a JSON object; nullopt when it cannot express the type.
std::optional<std::string> ColumnTypeJson(const arrow::DataType& type) {
  auto unit = [](arrow::TimeUnit::type u) -> std::string {
    switch (u) {
      case arrow::TimeUnit::SECOND:
        return "TIME_UNIT_SECOND";
      case arrow::TimeUnit::MILLI:
        return "TIME_UNIT_MILLI";
      case arrow::TimeUnit::MICRO:
        return "TIME_UNIT_MICRO";
      case arrow::TimeUnit::NANO:
        return "TIME_UNIT_NANO";
    }
    return "";
  };
  auto simple = [](const std::string& t) { return R"({"type":"DATA_TYPE_)" + t + "\"}"; };
  switch (type.id()) {
    case arrow::Type::NA:
      return simple("NULL");
    case arrow::Type::BOOL:
      return simple("BOOL");
    case arrow::Type::INT8:
      return simple("INT8");
    case arrow::Type::INT16:
      return simple("INT16");
    case arrow::Type::INT32:
      return simple("INT32");
    case arrow::Type::INT64:
      return simple("INT64");
    case arrow::Type::UINT8:
      return simple("UINT8");
    case arrow::Type::UINT16:
      return simple("UINT16");
    case arrow::Type::UINT32:
      return simple("UINT32");
    case arrow::Type::UINT64:
      return simple("UINT64");
    case arrow::Type::HALF_FLOAT:
      return simple("FLOAT16");
    case arrow::Type::FLOAT:
      return simple("FLOAT32");
    case arrow::Type::DOUBLE:
      return simple("FLOAT64");
    case arrow::Type::STRING:
      return simple("STRING");
    case arrow::Type::LARGE_STRING:
      return simple("LARGE_STRING");
    case arrow::Type::BINARY:
      return simple("BINARY");
    case arrow::Type::LARGE_BINARY:
      return simple("LARGE_BINARY");
    case arrow::Type::DATE32:
      return simple("DATE32");
    case arrow::Type::DATE64:
      return simple("DATE64");
    case arrow::Type::TIMESTAMP: {
      const auto& ts = static_cast<const arrow::TimestampType&>(type);
      if (!ts.timezone().empty()) {
        return std::nullopt;  // ColumnType has no time zone
      }
      return R"({"type":"DATA_TYPE_TIMESTAMP","time_unit":")" + unit(ts.unit()) + "\"}";
    }
    case arrow::Type::TIME32:
      return R"({"type":"DATA_TYPE_TIME32","time_unit":")" +
             unit(static_cast<const arrow::Time32Type&>(type).unit()) + "\"}";
    case arrow::Type::TIME64:
      return R"({"type":"DATA_TYPE_TIME64","time_unit":")" +
             unit(static_cast<const arrow::Time64Type&>(type).unit()) + "\"}";
    case arrow::Type::DURATION:
      return R"({"type":"DATA_TYPE_DURATION","time_unit":")" +
             unit(static_cast<const arrow::DurationType&>(type).unit()) + "\"}";
    case arrow::Type::DECIMAL128:
    case arrow::Type::DECIMAL256: {
      const auto& d = static_cast<const arrow::DecimalType&>(type);
      return std::string(R"({"type":"DATA_TYPE_)") +
             (type.id() == arrow::Type::DECIMAL128 ? "DECIMAL128" : "DECIMAL256") +
             R"(","decimal_precision":)" + std::to_string(d.precision()) + R"(,"decimal_scale":)" +
             std::to_string(d.scale()) + "}";
    }
    case arrow::Type::FIXED_SIZE_BINARY:
      return R"({"type":"DATA_TYPE_FIXED_SIZE_BINARY","fixed_size_binary_length":)" +
             std::to_string(static_cast<const arrow::FixedSizeBinaryType&>(type).byte_width()) +
             "}";
    default:
      return std::nullopt;
  }
}

// One value as JSON; false when JSON cannot express it.
bool JsonValue(const arrow::Array& array, int64_t i, std::string& out) {
  if (array.IsNull(i)) {
    out += "null";
    return true;
  }
  auto scalar_result = array.GetScalar(i);
  if (!scalar_result.ok()) {
    return false;
  }
  const auto& scalar = **scalar_result;
  switch (array.type_id()) {
    case arrow::Type::BOOL:
    case arrow::Type::INT8:
    case arrow::Type::INT16:
    case arrow::Type::INT32:
    case arrow::Type::INT64:
    case arrow::Type::UINT8:
    case arrow::Type::UINT16:
    case arrow::Type::UINT32:
    case arrow::Type::UINT64:
    case arrow::Type::HALF_FLOAT:
    case arrow::Type::FLOAT:
    case arrow::Type::DOUBLE:
      out += scalar.ToString();
      return true;
    case arrow::Type::STRING:
    case arrow::Type::LARGE_STRING:
      out += JsonString(scalar.ToString());
      return true;
    case arrow::Type::DECIMAL128:
    case arrow::Type::DECIMAL256:
    case arrow::Type::TIMESTAMP:  // ISO 8601 text
      out += JsonString(scalar.ToString());
      return true;
    case arrow::Type::DATE32:  // days
    case arrow::Type::TIME32:
      out += std::to_string(
          static_cast<const arrow::Int32Scalar&>(*scalar.CastTo(arrow::int32()).ValueOrDie())
              .value);
      return true;
    case arrow::Type::DATE64:  // milliseconds
    case arrow::Type::TIME64:
      out += std::to_string(
          static_cast<const arrow::Int64Scalar&>(*scalar.CastTo(arrow::int64()).ValueOrDie())
              .value);
      return true;
    case arrow::Type::DURATION:
      out += std::to_string(static_cast<const arrow::DurationScalar&>(scalar).value);
      return true;
    case arrow::Type::LIST:
    case arrow::Type::LARGE_LIST:
    case arrow::Type::FIXED_SIZE_LIST: {
      const auto& list = static_cast<const arrow::BaseListScalar&>(scalar);
      out += "[";
      for (int64_t j = 0; j < list.value->length(); ++j) {
        if (j > 0) {
          out += ",";
        }
        if (!JsonValue(*list.value, j, out)) {
          return false;
        }
      }
      out += "]";
      return true;
    }
    case arrow::Type::STRUCT: {
      const auto& st = static_cast<const arrow::StructArray&>(array);
      out += "{";
      for (int f = 0; f < st.num_fields(); ++f) {
        if (f > 0) {
          out += ",";
        }
        out += JsonString(st.type()->field(f)->name()) + ":";
        if (!JsonValue(*st.field(f), i, out)) {
          return false;
        }
      }
      out += "}";
      return true;
    }
    default:
      return false;
  }
}

// ------------------------------------------------------------
// Comparison
// ------------------------------------------------------------
// Dictionary, run-end encoded and view layouts compare by their values.
arrow::Result<ArrayPtr> Plain(const ArrayPtr& array) {
  switch (array->type_id()) {
    case arrow::Type::DICTIONARY: {
      const auto& dict = static_cast<const arrow::DictionaryType&>(*array->type());
      return arrow::compute::Cast(*array, dict.value_type());
    }
    case arrow::Type::RUN_END_ENCODED: {
      ARROW_ASSIGN_OR_RAISE(auto decoded, arrow::compute::RunEndDecode(array));
      return decoded.make_array();
    }
    case arrow::Type::STRING_VIEW:
      return arrow::compute::Cast(*array, arrow::utf8());
    case arrow::Type::BINARY_VIEW:
      return arrow::compute::Cast(*array, arrow::binary());
    case arrow::Type::LIST_VIEW: {
      ARROW_ASSIGN_OR_RAISE(auto list, arrow::ListArray::FromListView(
                                           static_cast<const arrow::ListViewArray&>(*array),
                                           arrow::default_memory_pool()));
      return list;
    }
    default:
      return array;
  }
}

bool SameValues(const arrow::Array& a, const arrow::Array& b) {
  return a.Equals(b, arrow::EqualOptions::Defaults().nans_equal(true).signed_zeros_equal(false));
}

std::string FirstDifference(const arrow::Array& want, const arrow::Array& got) {
  for (int64_t i = 0; i < want.length() && i < got.length(); ++i) {
    auto w = want.GetScalar(i);
    auto g = got.GetScalar(i);
    if (w.ok() && g.ok() && !(*w)->Equals(**g, arrow::EqualOptions().nans_equal(true))) {
      return "row " + std::to_string(i) + " got " + (*g)->ToString() + " want " + (*w)->ToString();
    }
  }
  return "length " + std::to_string(got.length()) + " vs " + std::to_string(want.length());
}

// Unions compare row by row: same child index, same child value (field names
// and dense/sparse layout may change).
bool SameUnionValues(const arrow::Array& want, const arrow::Array& got) {
  for (int64_t i = 0; i < want.length(); ++i) {
    auto w = want.GetScalar(i);
    auto g = got.GetScalar(i);
    if (!w.ok() || !g.ok()) {
      return false;
    }
    const auto& wu = static_cast<const arrow::UnionScalar&>(**w);
    const auto& gu = static_cast<const arrow::UnionScalar&>(**g);
    if (wu.type_code != gu.type_code || wu.is_valid != gu.is_valid ||
        !wu.child_value()->Equals(*gu.child_value())) {
      return false;
    }
  }
  return true;
}

std::string Compare(const ArrayPtr& want, const ArrayPtr& got) {
  if (got->length() != want->length()) {
    return "differ:rows " + std::to_string(got->length()) + " want " +
           std::to_string(want->length());
  }
  if (got->type()->Equals(want->type()) && SameValues(*got, *want)) {
    return "exact";
  }
  const std::string as = "as:" + got->type()->ToString();
  if (arrow::is_union(want->type_id()) && arrow::is_union(got->type_id())) {
    return SameUnionValues(*want, *got) ? as : "differ:" + as;
  }
  auto plain_want = Plain(want);
  auto plain_got = Plain(got);
  if (!plain_want.ok() || !plain_got.ok()) {
    return "differ:cannot compare " + got->type()->ToString();
  }
  // Read-back cast to the original type, or the original cast to the
  // read-back type: either way the values must survive unchanged.
  auto back = arrow::compute::Cast(**plain_got, (*plain_want)->type());
  if (back.ok() && SameValues(**back, **plain_want)) {
    return as;
  }
  auto fwd = arrow::compute::Cast(**plain_want, (*plain_got)->type());
  if (fwd.ok() && SameValues(**fwd, **plain_got)) {
    return as;
  }
  if (back.ok()) {
    return "differ:" + as + " " + FirstDifference(**plain_want, **back);
  }
  if (fwd.ok()) {
    return "differ:" + as + " " + FirstDifference(**fwd, **plain_got);
  }
  return "differ:" + as + " (no cast)";
}

// ------------------------------------------------------------
// One case (runs in the child)
// ------------------------------------------------------------
flowpipe::Payload ToPayload(const std::shared_ptr<arrow::Table>& table) {
  auto sink = arrow::io::BufferOutputStream::Create().ValueOrDie();
  auto writer = arrow::ipc::MakeStreamWriter(sink, table->schema()).ValueOrDie();
  (void)writer->WriteTable(*table);
  (void)writer->Close();
  auto buffer = sink->Finish().ValueOrDie();
  auto payload = flowpipe::AllocatePayloadBuffer(static_cast<size_t>(buffer->size()));
  std::memcpy(payload.get(), buffer->data(), static_cast<size_t>(buffer->size()));
  return flowpipe::Payload(std::move(payload), static_cast<size_t>(buffer->size()));
}

arrow::Result<ArrayPtr> FromPayload(const flowpipe::Payload& payload) {
  auto buffer = arrow::Buffer::Wrap(payload.data(), static_cast<int64_t>(payload.size));
  ARROW_ASSIGN_OR_RAISE(auto reader, arrow::ipc::RecordBatchStreamReader::Open(
                                         std::make_shared<arrow::io::BufferReader>(buffer)));
  ARROW_ASSIGN_OR_RAISE(auto table, reader->ToTable());
  ARROW_ASSIGN_OR_RAISE(auto combined, table->CombineChunks());
  auto column = combined->GetColumnByName("c");
  if (column == nullptr) {
    return arrow::Status::Invalid("no column c in ", table->schema()->ToString());
  }
  if (column->num_chunks() == 0) {
    return arrow::MakeArrayOfNull(column->type(), 0);
  }
  return column->chunk(0);
}

std::string FirstError(const std::string& log_path) {
  std::ifstream in(log_path);
  std::string line;
  while (std::getline(in, line)) {
    const auto pos = line.find("[error] ");
    if (pos != std::string::npos) {
      return line.substr(pos + 8, 300);
    }
  }
  return "";
}

bool StderrHasError(const std::string& log_path) {
  std::ifstream in(log_path);
  std::string text((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
  return text.find("[error]") != std::string::npos;
}

std::string RunCase(Format format, const TypeCase& tc, const std::filesystem::path& dir) {
  if (!arrow::compute::Initialize().ok()) {
    return "setup:compute";
  }
  const std::string log_path = (dir / "stage.log").string();
  // Stage logs (flow-pipe's local logging: spdlog to stdout, as under
  // flow_runtime) go to a file the case inspects.
  int log_fd = open(log_path.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
  dup2(log_fd, STDOUT_FILENO);
  dup2(log_fd, STDERR_FILENO);
  close(log_fd);
  flowpipe::observability::InitLocalLogging(/*debug=*/false);

  auto array_result = (format == Format::kJson && tc.make_json) ? tc.make_json() : tc.make();
  if (!array_result.ok()) {
    return "setup:" + array_result.status().ToString();
  }
  ArrayPtr want = *array_result;
  // A non-null key column next to the tested one: with a single column, an
  // all-null CSV row is an empty line, which CSV readers skip.
  arrow::Int64Builder keys;
  for (int64_t i = 0; i < want->length(); ++i) {
    (void)keys.Append(i);
  }
  ArrayPtr key_array = keys.Finish().ValueOrDie();
  auto table = arrow::Table::Make(
      arrow::schema({arrow::field("k", arrow::int64()), arrow::field("c", want->type())}),
      {key_array, want});

  std::string error;
  std::string source_type;
  std::string source_config;
  const std::string column_type = ColumnTypeJson(*want->type()).value_or("");

  if (format == Format::kJson) {
    std::string lines;
    for (int64_t i = 0; i < want->length(); ++i) {
      std::string value;
      if (!JsonValue(*want, i, value)) {
        return "n/a";
      }
      lines += "{\"k\":" + std::to_string(i) + ",\"c\":" + value + "}\n";
    }
    const auto path = dir / "input.jsonl";
    std::ofstream(path) << lines;
    source_type = "json_arrow_source";
    source_config = R"({"path":")" + path.string() + "\"";
    if (!column_type.empty()) {
      source_config += R"(,"parse_options":{"explicit_schema":{"c":)" + column_type + "}}";
    }
    source_config += "}";
  } else {
    const std::string ext = FormatName(format);
    const auto path = dir / ("output." + ext);
    Plugin sink;
    if (!Load(ext + "_arrow_sink", sink, error)) {
      return "setup:" + error;
    }
    auto* configurable = dynamic_cast<flowpipe::ConfigurableStage*>(sink.stage);
    auto* sink_stage = dynamic_cast<flowpipe::ISinkStage*>(sink.stage);
    if (configurable == nullptr || sink_stage == nullptr ||
        !configurable->configure(Config(R"({"path":")" + path.string() + "\"}"))) {
      return "setup:sink configure";
    }
    flowpipe::StageContext ctx;
    try {
      sink_stage->consume(ctx, ToPayload(table));
    } catch (const std::exception& e) {
      return "sink-throws";
    }
    if (StderrHasError(log_path)) {
      // Logged, not thrown: flow_runtime would carry on and exit 0.
      return "sink-error\t" + FirstError(log_path);
    }
    source_type = ext + "_arrow_source";
    source_config = R"({"path":")" + path.string() + "\"";
    if (format == Format::kCsv) {
      // Keep empty strings and nulls apart (the writer quotes strings and
      // leaves nulls empty), and accept the line break in a quoted value.
      source_config +=
          R"(,"parse_options":{"newlines_in_values":true},"convert_options":{"null_values":[""],)"
          R"("strings_can_be_null":true,"quoted_strings_can_be_null":false)";
      if (!column_type.empty()) {
        source_config += R"(,"column_types":{"c":)" + column_type + "}";
      }
      source_config += "}";
    }
    source_config += "}";
  }

  Plugin source;
  if (!Load(source_type, source, error)) {
    return "setup:" + error;
  }
  auto* configurable = dynamic_cast<flowpipe::ConfigurableStage*>(source.stage);
  auto* source_stage = dynamic_cast<flowpipe::ISourceStage*>(source.stage);
  if (configurable == nullptr || source_stage == nullptr) {
    return "setup:source cast";
  }
  const char* fail = format == Format::kJson ? "json-reject" : "source-error";
  if (!configurable->configure(Config(source_config))) {
    return std::string(fail) + "\t" + FirstError(log_path);
  }
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  try {
    if (!source_stage->produce(ctx, payload)) {
      return std::string(fail) + ":no payload";
    }
  } catch (const std::exception& e) {
    return std::string(fail) + "\t" + e.what();
  }
  auto got = FromPayload(payload);
  if (!got.ok()) {
    return std::string(fail) + ":" + got.status().ToString();
  }
  return Compare(want, *got);
}

// Forks, runs the case in the child and returns its outcome (or crash/hang).
std::string RunIsolated(Format format, const TypeCase& tc,
                        const std::map<std::string, std::string>& env = {}) {
  static int counter = 0;
  const auto dir = std::filesystem::temp_directory_path() / "flowpipe_arrow_types" /
                   (std::to_string(getpid()) + "-" + std::to_string(counter++));
  std::filesystem::create_directories(dir);
  if (std::getenv("FLOWPIPE_TYPES_NO_FORK") != nullptr) {  // debugging aid
    return RunCase(format, tc, dir);
  }
  int fds[2];
  if (pipe(fds) != 0) {
    return "setup:pipe";
  }
  std::fflush(stdout);
  std::fflush(stderr);
  const pid_t pid = fork();
  if (pid == 0) {
    close(fds[0]);
    for (const auto& [k, v] : env) {
      setenv(k.c_str(), v.c_str(), 1);
    }
    std::string outcome;
    try {
      outcome = RunCase(format, tc, dir);
    } catch (const std::exception& e) {
      outcome = std::string("exception:") + e.what();
    }
    (void)!write(fds[1], outcome.data(), outcome.size());
    close(fds[1]);
    _exit(0);
  }
  close(fds[1]);
  std::string outcome;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
  bool hung = false;
  while (true) {
    const auto left = std::chrono::duration_cast<std::chrono::milliseconds>(
                          deadline - std::chrono::steady_clock::now())
                          .count();
    if (left <= 0) {
      hung = true;
      break;
    }
    pollfd p{fds[0], POLLIN, 0};
    if (poll(&p, 1, static_cast<int>(left)) <= 0) {
      continue;
    }
    char buf[4096];
    const ssize_t n = read(fds[0], buf, sizeof(buf));
    if (n <= 0) {
      break;
    }
    outcome.append(buf, static_cast<size_t>(n));
  }
  close(fds[0]);
  if (hung) {
    kill(pid, SIGKILL);
  }
  int status = 0;
  waitpid(pid, &status, 0);
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
  if (hung) {
    return "hang";
  }
  if (WIFSIGNALED(status)) {
    return "crash:" + std::string(strsignal(WTERMSIG(status)));
  }
  return outcome;
}

// ------------------------------------------------------------
// Tests
// ------------------------------------------------------------
struct Param {
  Format format;
  size_t type_index;
};

std::string ParamName(const testing::TestParamInfo<Param>& info) {
  std::string name =
      std::string(FormatName(info.param.format)) + "_" + AllTypes()[info.param.type_index].name;
  for (char& c : name) {
    if (!std::isalnum(static_cast<unsigned char>(c))) {
      c = '_';
    }
  }
  return name;
}

std::vector<Param> AllParams() {
  std::vector<Param> params;
  const size_t n = AllTypes().size();
  for (Format f : {Format::kParquet, Format::kOrc, Format::kCsv, Format::kJson}) {
    for (size_t i = 0; i < n; ++i) {
      params.push_back({f, i});
    }
  }
  return params;
}

class ArrowTypesRoundTrip : public testing::TestWithParam<Param> {};

TEST_P(ArrowTypesRoundTrip, MatchesSupportMatrix) {
  const auto& tc = AllTypes()[GetParam().type_index];
  const Format format = GetParam().format;
  std::string outcome = RunIsolated(format, tc);
  std::string detail;
  if (const auto tab = outcome.find('\t'); tab != std::string::npos) {
    detail = outcome.substr(tab + 1);
    outcome.resize(tab);
  }
  // Machine-readable line for regenerating the matrix.
  std::printf("MATRIX|%s|%s|%s|%s\n", tc.name.c_str(), FormatName(format), outcome.c_str(),
              detail.c_str());

  const auto it = Expected().find(tc.name);
  ASSERT_NE(it, Expected().end()) << "no expectation for " << tc.name;
  std::string expected = it->second[static_cast<size_t>(format)];
  if (expected.rfind("BUG:", 0) == 0) {
    expected = expected.substr(4);
    std::printf("KNOWN BUG %s via %s: %s\n", tc.name.c_str(), FormatName(format), outcome.c_str());
  }
  // The matrix assumes the time zone database is installed. Without it (the
  // Dockerfile's dev stage, the plugin runtime image) the time-zone-dependent
  // cells fail with "Time zone file ... does not exist" / "discover_tz_dir";
  // OrcTimestampWithoutTzdataIsLoggedNotRaised covers that case.
  if (outcome != expected && (detail.find("Time zone file") != std::string::npos ||
                              detail.find("zoneinfo") != std::string::npos)) {
    GTEST_SKIP() << FormatName(format) << " x " << tc.name
                 << " needs tzdata, which is not installed: " << detail;
  }
  // "differ:..." details are long; the expectation names only the prefix.
  if (expected.back() == '*') {
    EXPECT_EQ(outcome.rfind(expected.substr(0, expected.size() - 1), 0), 0u)
        << FormatName(format) << " x " << tc.name << ": got " << outcome;
  } else {
    EXPECT_EQ(outcome, expected) << FormatName(format) << " x " << tc.name;
  }
  EXPECT_EQ(outcome.rfind("crash", 0), std::string::npos) << FormatName(format) << " x " << tc.name;
  EXPECT_NE(outcome, "hang") << FormatName(format) << " x " << tc.name;
}

INSTANTIATE_TEST_SUITE_P(AllTypes, ArrowTypesRoundTrip, testing::ValuesIn(AllParams()), ParamName);

// The plugin runtime image has no tzdata. ORC's writer needs the time zone
// database for timestamp columns; without it orc_arrow_sink only logs the
// error (it never throws), so a job "succeeds" with an empty file.
TEST(ArrowTypesRoundTripEnv, OrcTimestampWithoutTzdataIsLoggedNotRaised) {
  TypeCase tc{"timestamp[us]",
              [] { return FromJson(arrow::timestamp(arrow::TimeUnit::MICRO), "[0, null]"); }};
  const std::string outcome =
      RunIsolated(Format::kOrc, tc, {{"TZDIR", "/nonexistent-tzdata"}, {"TZ", "UTC"}});
  std::printf("MATRIX|timestamp[us] (no tzdata)|orc|%s\n", outcome.c_str());
  EXPECT_EQ(outcome.rfind("sink-error", 0), 0u) << outcome;
}

}  // namespace

namespace {
const std::map<std::string, std::vector<std::string>>& Expected() {
  // EXPECTED-BEGIN
  // {type, {parquet, orc, csv, json}}
  static const std::map<std::string, std::vector<std::string>> expected = {
      {"null", {"exact", "sink-error", "exact", "exact"}},
      {"bool", {"exact", "exact", "exact", "exact"}},
      {"int8", {"exact", "exact", "exact", "exact"}},
      {"int16", {"exact", "exact", "exact", "exact"}},
      {"int32", {"exact", "exact", "exact", "exact"}},
      {"int64", {"exact", "exact", "exact", "exact"}},
      {"uint8", {"exact", "sink-error", "exact", "exact"}},
      {"uint16", {"exact", "sink-error", "exact", "exact"}},
      {"uint32", {"exact", "sink-error", "exact", "exact"}},
      {"uint64", {"exact", "sink-error", "exact", "exact"}},
      {"float16", {"exact", "sink-error", "source-error", "json-reject"}},
      {"float32", {"exact", "exact", "exact", "exact"}},
      {"float64", {"exact", "exact", "exact", "exact"}},
      {"decimal32(9,2)", {"as:decimal128(9, 2)", "sink-error", "as:double", "n/a"}},
      {"decimal64(18,4)", {"as:decimal128(18, 4)", "sink-error", "as:double", "n/a"}},
      {"decimal128(38,10)", {"exact", "exact", "exact", "exact"}},
      {"decimal128(5,0)", {"exact", "exact", "exact", "exact"}},
      {"decimal256(76,20)", {"exact", "sink-error", "source-error", "exact"}},
      {"string", {"exact", "exact", "exact", "exact"}},
      {"large_string", {"as:string", "as:string", "exact", "exact"}},
      {"string_view", {"as:string", "sink-error", "sink-error", "n/a"}},
      {"binary", {"exact", "exact", "sink-error", "n/a"}},
      {"large_binary", {"as:binary", "as:binary", "sink-error", "n/a"}},
      {"binary_view", {"as:binary", "sink-error", "sink-error", "n/a"}},
      {"fixed_size_binary(3)", {"exact", "as:binary", "sink-error", "n/a"}},
      {"date32", {"exact", "exact", "exact", "exact"}},
      {"date64", {"as:date32[day]", "source-error", "exact", "exact"}},
      {"time32[s]", {"as:time32[ms]", "sink-error", "exact", "exact"}},
      {"time32[ms]", {"exact", "sink-error", "exact", "exact"}},
      {"time64[us]", {"exact", "sink-error", "exact", "exact"}},
      {"time64[ns]", {"exact", "sink-error", "exact", "exact"}},
      {"timestamp[s]", {"as:timestamp[ms]", "source-error", "exact", "exact"}},
      {"timestamp[ms]", {"exact", "source-error", "exact", "exact"}},
      {"timestamp[us]", {"exact", "source-error", "exact", "exact"}},
      {"timestamp[ns]", {"exact", "exact", "exact", "exact"}},
      {"timestamp[s,UTC]",
       {"as:timestamp[ms, tz=UTC]", "source-error", "exact", "as:timestamp[s]"}},
      {"timestamp[ms,UTC]", {"exact", "source-error", "as:string", "as:string"}},
      {"timestamp[us,UTC]", {"exact", "source-error", "as:string", "as:string"}},
      {"timestamp[ns,UTC]", {"exact", "exact", "exact", "as:string"}},
      {"timestamp[us,Asia/Kolkata]",
       {"as:timestamp[us, tz=UTC]", "source-error", "as:string", "as:string"}},
      {"timestamp[us] (1900..2200)", {"exact", "as:timestamp[ns]", "exact", "exact"}},
      {"timestamp[ms,UTC] (1900..2200)",
       {"exact", "as:timestamp[ns, tz=UTC]", "as:timestamp[ns, tz=UTC]", "as:string"}},
      {"duration[s]", {"as:int64", "sink-error", "exact", "json-reject"}},
      {"duration[ms]", {"as:int64", "sink-error", "exact", "json-reject"}},
      {"duration[us]", {"as:int64", "sink-error", "exact", "json-reject"}},
      {"duration[ns]", {"as:int64", "sink-error", "exact", "json-reject"}},
      {"interval[month]", {"sink-throws", "sink-error", "sink-error", "n/a"}},
      {"interval[day_time]", {"sink-throws", "sink-error", "sink-error", "n/a"}},
      {"interval[month_day_nano]", {"sink-throws", "sink-error", "sink-error", "n/a"}},
      {"list<int32>", {"exact", "exact", "sink-error", "as:list<item: int64>"}},
      {"large_list<string>",
       {"as:list<element: string>", "as:list<item: string>", "sink-error",
        "as:list<item: string>"}},
      {"list_view<int32>", {"as:list<element: int32>", "sink-error", "sink-error", "n/a"}},
      {"fixed_size_list<int16,2>",
       {"as:list<element: int16>", "as:list<item: int16>", "sink-error", "as:list<item: int64>"}},
      {"struct<a,b<c,d>>",
       {"exact", "exact", "sink-error",
        "as:struct<a: int64, b: struct<c: string, d: list<item: double>>>"}},
      {"map<string,int32>", {"exact", "exact", "sink-error", "n/a"}},
      {"dense_union<int32,string>",
       {"sink-throws", "as:sparse_union<_union_0: int32=0, _union_1: string=1>", "sink-error",
        "n/a"}},
      {"sparse_union<int32,string>",
       {"sink-throws", "as:sparse_union<_union_0: int32=0, _union_1: string=1>", "sink-error",
        "n/a"}},
      {"dictionary<int32,string>", {"as:string", "sink-error", "as:string", "n/a"}},
      {"run_end_encoded<int32,string>", {"sink-throws", "sink-error", "sink-error", "n/a"}},
  };
  // EXPECTED-END
  return expected;
}
}  // namespace
