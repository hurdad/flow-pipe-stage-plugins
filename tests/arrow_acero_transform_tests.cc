#include <arrow/api.h>
#include <arrow/compute/api.h>
#include <arrow/io/api.h>
#include <arrow/json/from_string.h>
#include <google/protobuf/util/json_util.h>
#include <parquet/arrow/writer.h>

#include <algorithm>
#include <atomic>
#include <cmath>
#include <filesystem>
#include <fstream>
#include <functional>
#include <map>
#include <random>
#include <string>
#include <tuple>
#include <vector>

#include "arrow_stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_arrow_acero_transform
#define flowpipe_destroy_stage flowpipe_destroy_stage_arrow_acero_transform
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_arrow_acero_transform
#include "stages/arrow_acero_transform/arrow_acero_transform.cc"
#undef flowpipe_create_stage
#undef flowpipe_destroy_stage
#undef flowpipe_stage_abi_version

using flowpipe_stage_tests::ConfigFromJson;
using flowpipe_stage_tests::GarbagePayload;
using flowpipe_stage_tests::MakeTempPath;
using flowpipe_stage_tests::SerializeTablePayload;

namespace {

// ------------------------------------------------------------
// Helpers
// ------------------------------------------------------------
std::shared_ptr<arrow::Array> Json(const std::shared_ptr<arrow::DataType>& type,
                                   const std::string& json) {
  return arrow::json::ArrayFromJSONString(type, json).ValueOrDie();
}

void WriteParquet(const std::filesystem::path& path, const std::shared_ptr<arrow::Table>& table) {
  auto output = arrow::io::FileOutputStream::Open(path.string());
  ASSERT_TRUE(output.ok()) << output.status().ToString();
  ASSERT_TRUE(
      parquet::arrow::WriteTable(*table, arrow::default_memory_pool(), *output, 1 << 20).ok());
  ASSERT_TRUE((*output)->Close().ok());
}

// Configures a stage from JSON, runs one payload through it, returns the result.
std::shared_ptr<arrow::Table> RunQuery(const std::string& json,
                                       const std::shared_ptr<arrow::Table>& input) {
  ArrowAceroTransform stage;
  EXPECT_TRUE(stage.configure(ConfigFromJson(json))) << json;
  flowpipe::StageContext ctx;
  flowpipe::Payload output;
  stage.process(ctx, SerializeTablePayload(input), output);
  EXPECT_FALSE(output.empty());
  if (output.empty()) {
    return nullptr;
  }
  return flowpipe_stage_tests::ReadTableFromPayload(output);
}

// The configure-time error for a config (empty when it is valid).
std::string PlanError(const std::string& json) {
  ArrowAceroTransformConfig config;
  auto parsed = google::protobuf::util::JsonStringToMessage(json, &config);
  EXPECT_TRUE(parsed.ok()) << json << ": " << parsed.ToString();
  auto plan = BuildPlan(config);
  return plan.ok() ? std::string() : plan.status().message();
}

std::string ParseError(const std::string& expr) {
  auto parsed = flowpipe_acero::ParseExpression(expr);
  EXPECT_FALSE(parsed.ok()) << expr << " parsed as " << parsed->ToString();
  return parsed.ok() ? std::string() : parsed.status().message();
}

// Rows used by the expression tests.
std::shared_ptr<arrow::Table> ExprTable() {
  auto schema = arrow::schema({
      arrow::field("i", arrow::int64()),
      arrow::field("j", arrow::int32()),
      arrow::field("d", arrow::float64()),
      arrow::field("s", arrow::utf8()),
      arrow::field("b", arrow::boolean()),
      arrow::field("dt", arrow::date32()),
      arrow::field("dec", arrow::decimal128(10, 2)),
      arrow::field("select", arrow::int64()),
  });
  return arrow::Table::Make(
      schema, {
                  Json(arrow::int64(), "[1, 2, 3, null, 5]"),
                  Json(arrow::int32(), "[10, 20, 30, 40, null]"),
                  Json(arrow::float64(), "[1.5, 2.5, null, 4.0, -1.0]"),
                  Json(arrow::utf8(), R"(["apple", "banana", null, "Apricot", "cherry"])"),
                  Json(arrow::boolean(), "[true, false, null, true, false]"),
                  // 1994-01-01, 1995-01-01, null, 1995-09-01, 1998-09-02
                  Json(arrow::date32(), "[8766, 9131, null, 9374, 10471]"),
                  Json(arrow::decimal128(10, 2), R"(["1.50", "2.25", null, "4.00", "-1.00"])"),
                  Json(arrow::int64(), "[7, 7, 7, 7, 7]"),
              });
}

// Evaluates `expr` over ExprTable() as one projected column.
std::shared_ptr<arrow::ChunkedArray> Eval(const std::string& expr) {
  ArrowAceroTransformConfig config;
  auto* column = config.add_steps()->mutable_project()->add_columns();
  column->set_name("v");
  column->set_expr(expr);
  std::string json;
  EXPECT_TRUE(google::protobuf::util::MessageToJsonString(config, &json).ok());
  auto table = RunQuery(json, ExprTable());
  if (!table) {
    return nullptr;
  }
  return table->GetColumnByName("v");
}

void ExpectEval(const std::string& expr, const std::shared_ptr<arrow::DataType>& type,
                const std::string& json) {
  auto actual = Eval(expr);
  ASSERT_NE(actual, nullptr) << expr;
  auto expected = arrow::ChunkedArray(Json(type, json));
  EXPECT_TRUE(actual->Equals(expected))
      << expr << "\n  expected " << expected.ToString() << "\n  got " << actual->ToString();
}

void ExpectColumn(const std::shared_ptr<arrow::Table>& table, const std::string& name,
                  const std::shared_ptr<arrow::DataType>& type, const std::string& json) {
  ASSERT_NE(table, nullptr);
  auto actual = table->GetColumnByName(name);
  ASSERT_NE(actual, nullptr) << name << " not in " << table->schema()->ToString();
  auto expected = arrow::ChunkedArray(Json(type, json));
  EXPECT_TRUE(actual->Equals(expected))
      << name << "\n  expected " << expected.ToString() << "\n  got " << actual->ToString();
}

// ExpectColumn after casting the column to `type`.
void ExpectColumnAs(const std::shared_ptr<arrow::Table>& table, const std::string& name,
                    const std::shared_ptr<arrow::DataType>& type, const std::string& json) {
  ASSERT_NE(table, nullptr);
  auto column = table->GetColumnByName(name);
  ASSERT_NE(column, nullptr) << name;
  auto cast = arrow::compute::Cast(column, type).ValueOrDie().chunked_array();
  auto expected = arrow::ChunkedArray(Json(type, json));
  EXPECT_TRUE(cast->Equals(expected))
      << name << "\n  expected " << expected.ToString() << "\n  got " << cast->ToString();
}

}  // namespace

// ============================================================
// Expression parser
// ============================================================
TEST(AceroExpressionTest, Literals) {
  ExpectEval("42", arrow::int64(), "[42, 42, 42, 42, 42]");
  ExpectEval("-42", arrow::int64(), "[-42, -42, -42, -42, -42]");
  ExpectEval("2.5", arrow::float64(), "[2.5, 2.5, 2.5, 2.5, 2.5]");
  ExpectEval(".5", arrow::float64(), "[0.5, 0.5, 0.5, 0.5, 0.5]");
  ExpectEval("1e2", arrow::float64(), "[100, 100, 100, 100, 100]");
  ExpectEval("1.5E-1", arrow::float64(), "[0.15, 0.15, 0.15, 0.15, 0.15]");
  ExpectEval("'it''s'", arrow::utf8(), R"(["it's", "it's", "it's", "it's", "it's"])");
  ExpectEval("DATE '1995-09-01'", arrow::date32(), "[9374, 9374, 9374, 9374, 9374]");
  ExpectEval("date '1969-12-31'", arrow::date32(), "[-1, -1, -1, -1, -1]");
  ExpectEval("true", arrow::boolean(), "[true, true, true, true, true]");
  ExpectEval("FALSE", arrow::boolean(), "[false, false, false, false, false]");
  ExpectEval("null", arrow::null(), "[null, null, null, null, null]");
}

TEST(AceroExpressionTest, ColumnsAndQuotedNames) {
  ExpectEval("i", arrow::int64(), "[1, 2, 3, null, 5]");
  ExpectEval("\"i\"", arrow::int64(), "[1, 2, 3, null, 5]");
  ExpectEval("\"select\" + 1", arrow::int64(), "[8, 8, 8, 8, 8]");
}

TEST(AceroExpressionTest, ArithmeticAndPrecedence) {
  ExpectEval("1 + 2 * 3", arrow::int64(), "[7, 7, 7, 7, 7]");
  ExpectEval("(1 + 2) * 3", arrow::int64(), "[9, 9, 9, 9, 9]");
  ExpectEval("10 - 4 - 3", arrow::int64(), "[3, 3, 3, 3, 3]");
  ExpectEval("i * 10 / 4", arrow::int64(), "[2, 5, 7, null, 12]");
  ExpectEval("-i", arrow::int64(), "[-1, -2, -3, null, -5]");
  ExpectEval("-(i)", arrow::int64(), "[-1, -2, -3, null, -5]");
  ExpectEval("+i", arrow::int64(), "[1, 2, 3, null, 5]");
  ExpectEval("- -i", arrow::int64(), "[1, 2, 3, null, 5]");
  // int32 + int64 and int + double widen implicitly.
  ExpectEval("j + i", arrow::int64(), "[11, 22, 33, null, null]");
  ExpectEval("i + d", arrow::float64(), "[2.5, 4.5, null, null, 4.0]");
  ExpectEval("d * (1 - 0.5)", arrow::float64(), "[0.75, 1.25, null, 2.0, -0.5]");
  ExpectEval("d / 2", arrow::float64(), "[0.75, 1.25, null, 2.0, -0.5]");
  ExpectEval("1 - d", arrow::float64(), "[-0.5, -1.5, null, -3.0, 2.0]");
}

TEST(AceroExpressionTest, DecimalArithmetic) {
  ExpectEval("cast(dec * 2 as double)", arrow::float64(), "[3.0, 4.5, null, 8.0, -2.0]");
  ExpectEval("cast(dec + dec as double)", arrow::float64(), "[3.0, 4.5, null, 8.0, -2.0]");
  ExpectEval("cast(dec - 1 as decimal(12, 2))", arrow::decimal128(12, 2),
             R"(["0.50", "1.25", null, "3.00", "-2.00"])");
  ExpectEval("dec + 0.5", arrow::float64(), "[2.0, 2.75, null, 4.5, -0.5]");
  ExpectEval("dec > 2", arrow::boolean(), "[false, true, null, true, false]");
  ExpectEval("dec >= 2.25", arrow::boolean(), "[false, true, null, true, false]");
}

TEST(AceroExpressionTest, IntegerLiteralsAdaptToDecimalOperands) {
  // Without the adaptation Arrow refuses all of these ("Precision is not
  // great enough for the result").
  ExpectEval("cast(1 - dec as varchar)", arrow::utf8(),
             R"(["-0.50", "-1.25", null, "-3.00", "2.00"])");
  ExpectEval("cast(dec * (1 - dec) as double)", arrow::float64(),
             "[-0.75, -2.8125, null, -12.0, -2.0]");
  ExpectEval("dec / 2 > 1", arrow::boolean(), "[false, true, null, true, false]");
  ExpectEval("dec BETWEEN 2 AND 4", arrow::boolean(), "[false, true, null, true, false]");
  // 123456789012 does not fit decimal(10, 2): same scale, more precision.
  ExpectEval("dec < 123456789012", arrow::boolean(), "[true, true, null, true, true]");
  ExpectEval("cast(CASE WHEN dec > 2 THEN dec ELSE 0 END as varchar)", arrow::utf8(),
             R"(["0.00", "2.25", "0.00", "4.00", "0.00"])");
  ExpectEval("dec IN (4, 1.5, 1.555, 99999999999)", arrow::boolean(),
             "[true, false, null, true, false]");
  ExpectEval("cast(dec as decimal(38, 2)) > 2", arrow::boolean(),
             "[false, true, null, true, false]");
  ExpectEval("cast(dec as decimal(40, 2)) > 2", arrow::boolean(),
             "[false, true, null, true, false]");
}

TEST(AceroExpressionTest, Comparisons) {
  ExpectEval("i = 2", arrow::boolean(), "[false, true, false, null, false]");
  ExpectEval("i <> 2", arrow::boolean(), "[true, false, true, null, true]");
  ExpectEval("i != 2", arrow::boolean(), "[true, false, true, null, true]");
  ExpectEval("i < 3", arrow::boolean(), "[true, true, false, null, false]");
  ExpectEval("i <= 3", arrow::boolean(), "[true, true, true, null, false]");
  ExpectEval("i > 3", arrow::boolean(), "[false, false, false, null, true]");
  ExpectEval("i >= 3", arrow::boolean(), "[false, false, true, null, true]");
  ExpectEval("s = 'apple'", arrow::boolean(), "[true, false, null, false, false]");
  ExpectEval("dt <= date '1995-01-01'", arrow::boolean(), "[true, true, null, false, false]");
  ExpectEval("d < 2", arrow::boolean(), "[true, false, null, false, true]");
}

TEST(AceroExpressionTest, LogicUsesSqlNullSemantics) {
  ExpectEval("b AND i > 1", arrow::boolean(), "[false, false, null, null, false]");
  ExpectEval("b OR i > 1", arrow::boolean(), "[true, true, true, true, true]");
  ExpectEval("NOT b", arrow::boolean(), "[false, true, null, false, true]");
  ExpectEval("not i = 1 and b", arrow::boolean(), "[false, false, null, null, false]");
  ExpectEval("i = 1 OR i = 5 AND b", arrow::boolean(), "[true, false, false, null, false]");
}

TEST(AceroExpressionTest, Between) {
  ExpectEval("i BETWEEN 2 AND 4", arrow::boolean(), "[false, true, true, null, false]");
  ExpectEval("i NOT BETWEEN 2 AND 4", arrow::boolean(), "[true, false, false, null, true]");
  ExpectEval("dt between date '1995-01-01' and date '1995-12-31'", arrow::boolean(),
             "[false, true, null, true, false]");
  ExpectEval("d between 1 + 0.5 and 2.5 and true", arrow::boolean(),
             "[true, true, null, false, false]");
}

TEST(AceroExpressionTest, InLists) {
  ExpectEval("i IN (1, 3, 5)", arrow::boolean(), "[true, false, true, null, true]");
  // int32 column, int64 list
  ExpectEval("j IN (10, 40)", arrow::boolean(), "[true, false, false, true, null]");
  // mixed int and float literals
  ExpectEval("d IN (1.5, 4)", arrow::boolean(), "[true, false, null, true, false]");
  ExpectEval("s IN ('apple', 'cherry')", arrow::boolean(), "[true, false, null, false, true]");
  ExpectEval("i NOT IN (1, 3)", arrow::boolean(), "[false, true, false, null, true]");
  ExpectEval("i IN (2, null)", arrow::boolean(), "[false, true, false, null, false]");
  ExpectEval("dt IN (date '1995-01-01', date '1998-09-02')", arrow::boolean(),
             "[false, true, null, false, true]");
  ExpectEval("i IN (-1, 1)", arrow::boolean(), "[true, false, false, null, false]");
  ExpectEval("b IN (true)", arrow::boolean(), "[true, false, null, true, false]");
}

TEST(AceroExpressionTest, Like) {
  ExpectEval("s LIKE 'ap%'", arrow::boolean(), "[true, false, null, false, false]");
  ExpectEval("s LIKE '%na'", arrow::boolean(), "[false, true, null, false, false]");
  ExpectEval("s LIKE '%an%'", arrow::boolean(), "[false, true, null, false, false]");
  ExpectEval("s LIKE 'a_ple'", arrow::boolean(), "[true, false, null, false, false]");
  ExpectEval("s LIKE 'a%e'", arrow::boolean(), "[true, false, null, false, false]");
  ExpectEval("s LIKE 'cherry'", arrow::boolean(), "[false, false, null, false, true]");
  ExpectEval("s LIKE '%'", arrow::boolean(), "[true, true, null, true, true]");
  ExpectEval("s NOT LIKE 'ap%'", arrow::boolean(), "[false, true, null, true, true]");
  ExpectEval("s ILIKE 'AP%'", arrow::boolean(), "[true, false, null, true, false]");
  ExpectEval("s ILIKE 'APPLE'", arrow::boolean(), "[true, false, null, false, false]");
  ExpectEval("s NOT ILIKE '%E%'", arrow::boolean(), "[false, true, null, true, false]");
}

TEST(AceroExpressionTest, IsNull) {
  ExpectEval("i IS NULL", arrow::boolean(), "[false, false, false, true, false]");
  ExpectEval("i is not null", arrow::boolean(), "[true, true, true, false, true]");
  ExpectEval("d + i IS NULL", arrow::boolean(), "[false, false, true, true, false]");
}

TEST(AceroExpressionTest, Case) {
  ExpectEval("CASE WHEN i < 2 THEN 'low' WHEN i < 4 THEN 'mid' ELSE 'high' END", arrow::utf8(),
             R"(["low", "mid", "mid", "high", "high"])");
  ExpectEval("case when i < 2 then 1 end", arrow::int64(), "[1, null, null, null, null]");
  ExpectEval("CASE i WHEN 1 THEN 'one' WHEN 2 THEN 'two' ELSE 'many' END", arrow::utf8(),
             R"(["one", "two", "many", "many", "many"])");
  // Mixed double/int branches widen to double (TPC-H Q14's "else 0").
  ExpectEval("CASE WHEN s LIKE 'a%' THEN d * 2 ELSE 0 END", arrow::float64(),
             "[3.0, 0.0, 0.0, 0.0, 0.0]");
}

TEST(AceroExpressionTest, Casts) {
  ExpectEval("CAST(i AS double) / 2", arrow::float64(), "[0.5, 1.0, 1.5, null, 2.5]");
  ExpectEval("cast(d * 2 as bigint)", arrow::int64(), "[3, 5, null, 8, -2]");
}

TEST(AceroExpressionTest, CastTypes) {
  ExpectEval("cast(j as integer)", arrow::int32(), "[10, 20, 30, 40, null]");
  ExpectEval("cast(j as smallint)", arrow::int16(), "[10, 20, 30, 40, null]");
  ExpectEval("cast(j as tinyint)", arrow::int8(), "[10, 20, 30, 40, null]");
  ExpectEval("cast(j as uint16)", arrow::uint16(), "[10, 20, 30, 40, null]");
  ExpectEval("cast(j as real)", arrow::float32(), "[10, 20, 30, 40, null]");
  ExpectEval("cast(i as varchar)", arrow::utf8(), R"(["1", "2", "3", null, "5"])");
  ExpectEval("cast('1995-09-01' as date)", arrow::date32(), "[9374, 9374, 9374, 9374, 9374]");
  ExpectEval("cast(i as boolean)", arrow::boolean(), "[true, true, true, null, true]");
  // Arrow only casts int64 to a decimal with room for any int64 (19 digits).
  ExpectEval("cast(i as decimal(20, 1))", arrow::decimal128(20, 1),
             R"(["1.0", "2.0", "3.0", null, "5.0"])");
  ExpectEval("cast(i as numeric(40))", arrow::decimal256(40, 0), R"(["1", "2", "3", null, "5"])");
  ExpectEval("cast(dt as timestamp)", arrow::timestamp(arrow::TimeUnit::MICRO),
             "[757382400000000, 788918400000000, null, 809913600000000, 904694400000000]");
}

TEST(AceroExpressionTest, FunctionCalls) {
  ExpectEval("abs(-i)", arrow::int64(), "[1, 2, 3, null, 5]");
  ExpectEval("upper(s)", arrow::utf8(), R"(["APPLE", "BANANA", null, "APRICOT", "CHERRY"])");
  ExpectEval("LENGTH(s)", arrow::int32(), "[5, 6, null, 7, 6]");
  ExpectEval("coalesce(i, 0)", arrow::int64(), "[1, 2, 3, 0, 5]");
  ExpectEval("year(dt)", arrow::int64(), "[1994, 1995, null, 1995, 1998]");
  ExpectEval("lower(s)", arrow::utf8(), R"(["apple", "banana", null, "apricot", "cherry"])");
  ExpectEval("char_length(trim('  ab '))", arrow::int32(), "[2, 2, 2, 2, 2]");
  ExpectEval("utf8_lower('AB')", arrow::utf8(), R"(["ab", "ab", "ab", "ab", "ab"])");
}

TEST(AceroExpressionTest, ParseErrorsCarryPositions) {
  EXPECT_NE(ParseError("").find("empty expression"), std::string::npos);
  EXPECT_NE(ParseError("   ").find("empty expression"), std::string::npos);
  EXPECT_NE(ParseError("a = 'abc").find("at position 5: unterminated string literal"),
            std::string::npos);
  EXPECT_NE(ParseError("\"abc").find("unterminated quoted name"), std::string::npos);
  EXPECT_NE(ParseError("\"\" = 1").find("empty quoted name"), std::string::npos);
  EXPECT_NE(ParseError("a # b").find("at position 3: unexpected character '#'"), std::string::npos);
  EXPECT_NE(ParseError("1e").find("malformed number '1e'"), std::string::npos);
  EXPECT_NE(ParseError("1e+").find("malformed number"), std::string::npos);
  EXPECT_NE(ParseError("12abc").find("malformed number '12a'"), std::string::npos);
  EXPECT_NE(ParseError("99999999999999999999").find("does not fit in int64"), std::string::npos);
  EXPECT_NE(ParseError("1e999").find("out of range"), std::string::npos);
  EXPECT_NE(ParseError("date '1998-02-30'").find("invalid date '1998-02-30'"), std::string::npos);
  EXPECT_NE(ParseError("date '1998-2-03'").find("expected YYYY-MM-DD"), std::string::npos);
  EXPECT_NE(ParseError("date '1998-0x-03'").find("invalid date"), std::string::npos);
  EXPECT_NE(ParseError("date '1998/02/03'").find("invalid date"), std::string::npos);
  EXPECT_NE(ParseError("a b").find("at position 3: unexpected 'b' after a complete expression"),
            std::string::npos);
  EXPECT_NE(ParseError("(a + 1").find("expected ')', got end of expression"), std::string::npos);
  EXPECT_NE(ParseError("a +").find("unexpected end of expression"), std::string::npos);
  EXPECT_NE(ParseError("a + )").find("at position 5: expected an expression, got ')'"),
            std::string::npos);
  EXPECT_NE(ParseError("when = 1").find("unexpected keyword 'when'"), std::string::npos);
  EXPECT_NE(ParseError("a = 'x' 'y'").find("unexpected string 'y'"), std::string::npos);
  EXPECT_NE(ParseError("a = \"x\" \"y\"").find("unexpected name \"y\""), std::string::npos);
  EXPECT_NE(ParseError("a IS 1").find("expected null, got '1'"), std::string::npos);
  EXPECT_NE(ParseError("a BETWEEN 1 OR 2").find("expected and"), std::string::npos);
  EXPECT_NE(ParseError("a IN (b, 1)").find("at position 7: IN list entries must be literals"),
            std::string::npos);
  EXPECT_NE(ParseError("a IN 1").find("expected '('"), std::string::npos);
  EXPECT_NE(ParseError("a IN (1, 'x')").find("IN list mixes int64 and string"), std::string::npos);
  EXPECT_NE(ParseError("a IN (null)").find("at least one non-NULL"), std::string::npos);
  EXPECT_NE(ParseError("a LIKE b").find("LIKE needs a string pattern"), std::string::npos);
  EXPECT_NE(ParseError("CASE ELSE 1 END").find("CASE needs at least one WHEN"), std::string::npos);
  EXPECT_NE(ParseError("CASE WHEN a THEN 1").find("expected end"), std::string::npos);
  EXPECT_NE(ParseError("CASE WHEN a 1 END").find("expected then"), std::string::npos);
  EXPECT_NE(ParseError("CAST(a AS blob)").find("unknown type 'blob'"), std::string::npos);
  EXPECT_NE(ParseError("CAST(a AS 1)").find("expected a type name"), std::string::npos);
  EXPECT_NE(ParseError("CAST(a AS decimal(0, 0))").find("invalid decimal(0, 0)"),
            std::string::npos);
  EXPECT_NE(ParseError("CAST(a AS decimal(5, 6))").find("invalid decimal(5, 6)"),
            std::string::npos);
  EXPECT_NE(ParseError("CAST(a AS decimal(x))").find("expected a small integer"),
            std::string::npos);
  EXPECT_NE(ParseError("CAST(a AS decimal(1000))").find("expected a small integer"),
            std::string::npos);
  EXPECT_NE(ParseError("no_such_fn(a)").find("unknown function 'no_such_fn'"), std::string::npos);
  EXPECT_NE(ParseError("sum(a)").find("aggregate functions belong in an aggregate step"),
            std::string::npos);
  EXPECT_NE(ParseError("sort_indices(a)").find("'sort_indices' is not a scalar function"),
            std::string::npos);
  EXPECT_NE(ParseError("abs(a, b)").find("'abs' takes 1 argument(s), got 2"), std::string::npos);
  EXPECT_NE(ParseError("coalesce()").find("takes at least 1 argument(s), got 0"),
            std::string::npos);
}

TEST(AceroExpressionTest, ParsesEveryConstructIntoArrowCalls) {
  auto parsed = flowpipe_acero::ParseExpression(
      "a > 1 AND b <= 2.5 OR NOT c LIKE 'x%' AND d IS NOT NULL AND e IN (1, 2)");
  ASSERT_TRUE(parsed.ok()) << parsed.status().ToString();
  const auto text = parsed->ToString();
  // Expression::ToString prints and_kleene/or_kleene and comparisons infix.
  for (const char* function :
       {" or ", " and ", "a > 1", "b <= 2.5", "invert(", "starts_with(", "is_valid(", "is_in("}) {
    EXPECT_NE(text.find(function), std::string::npos) << function << " in " << text;
  }
}

// ============================================================
// Steps
// ============================================================
namespace {
std::shared_ptr<arrow::Table> SalesTable() {
  auto schema = arrow::schema({
      arrow::field("region", arrow::utf8()),
      arrow::field("product", arrow::utf8()),
      arrow::field("qty", arrow::int64()),
      arrow::field("price", arrow::float64()),
      arrow::field("amount", arrow::decimal128(12, 2)),
      arrow::field("day", arrow::date32()),
  });
  return arrow::Table::Make(
      schema,
      {
          Json(arrow::utf8(), R"(["east", "west", "east", "west", "east", "north"])"),
          Json(arrow::utf8(), R"(["a", "b", "b", "a", "a", null])"),
          Json(arrow::int64(), "[1, 2, 3, 4, null, 6]"),
          Json(arrow::float64(), "[10.0, 20.0, 30.0, 40.0, 50.0, 60.0]"),
          Json(arrow::decimal128(12, 2), R"(["1.10", "2.20", "3.30", "4.40", "5.50", null])"),
          Json(arrow::date32(), "[9131, 9132, 9133, 9134, 9135, 9136]"),
      });
}
}  // namespace

TEST(ArrowAceroTransformTest, FilterKeepsRowsWhereTrue) {
  auto result = RunQuery(R"({"steps": [{"filter": {"expr": "qty >= 2 and region <> 'north'"}}]})",
                         SalesTable());
  ExpectColumn(result, "qty", arrow::int64(), "[2, 3, 4]");
  ExpectColumn(result, "region", arrow::utf8(), R"(["west", "east", "west"])");
  EXPECT_EQ(result->num_columns(), 6);
}

TEST(ArrowAceroTransformTest, FilterDropsNullConditions) {
  auto result = RunQuery(R"({"steps": [{"filter": {"expr": "qty > 0"}}]})", SalesTable());
  ExpectColumn(result, "qty", arrow::int64(), "[1, 2, 3, 4, 6]");
}

TEST(ArrowAceroTransformTest, ProjectComputesAndRenames) {
  auto result = RunQuery(R"({"steps": [{"project": {"columns": [
      {"expr": "region"},
      {"name": "total", "expr": "qty * price"},
      {"name": "taxed", "expr": "total * 2"},
      {"name": "r", "expr": "\"region\""}
    ]}}]})",
                         SalesTable());
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->schema()->field_names(),
            (std::vector<std::string>{"region", "total", "taxed", "r"}));
  ExpectColumn(result, "total", arrow::float64(), "[10, 40, 90, 160, null, 360]");
  // A later column may use an earlier one.
  ExpectColumn(result, "taxed", arrow::float64(), "[20, 80, 180, 320, null, 720]");
}

TEST(ArrowAceroTransformTest, GroupedAggregates) {
  auto result = RunQuery(R"({"steps": [
      {"aggregate": {"keys": ["region"], "aggregates": [
        {"function": "sum", "expr": "qty", "name": "sum_qty"},
        {"function": "avg", "expr": "price", "name": "avg_price"},
        {"function": "mean", "expr": "qty", "name": "mean_qty"},
        {"function": "min", "expr": "price", "name": "min_price"},
        {"function": "MAX", "expr": "price", "name": "max_price"},
        {"function": "count", "expr": "qty", "name": "n_qty"},
        {"function": "count_all", "name": "n"},
        {"function": "count_distinct", "expr": "product", "name": "n_products"},
        {"function": "product", "expr": "qty", "name": "prod_qty"},
        {"function": "sum", "expr": "amount", "name": "sum_amount"},
        {"function": "sum", "expr": "qty * price", "name": "revenue"}
      ]}},
      {"order_by": {"keys": [{"field": "region"}]}}
    ]})",
                         SalesTable());
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->schema()->field(0)->name(), "region") << "keys come first";
  ExpectColumn(result, "region", arrow::utf8(), R"(["east", "north", "west"])");
  ExpectColumn(result, "sum_qty", arrow::int64(), "[4, 6, 6]");
  ExpectColumn(result, "avg_price", arrow::float64(), "[30, 60, 30]");
  ExpectColumn(result, "mean_qty", arrow::float64(), "[2, 6, 3]");
  ExpectColumn(result, "min_price", arrow::float64(), "[10, 60, 20]");
  ExpectColumn(result, "max_price", arrow::float64(), "[50, 60, 40]");
  ExpectColumn(result, "n_qty", arrow::int64(), "[2, 1, 2]");
  ExpectColumn(result, "n", arrow::int64(), "[3, 1, 2]");
  ExpectColumn(result, "n_products", arrow::int64(), "[2, 0, 2]");
  ExpectColumn(result, "prod_qty", arrow::int64(), "[3, 6, 8]");
  ASSERT_TRUE(arrow::is_decimal(result->GetColumnByName("sum_amount")->type()->id()));
  ExpectColumnAs(result, "sum_amount", arrow::utf8(), R"(["9.90", null, "6.60"])");
  ExpectColumn(result, "revenue", arrow::float64(), "[100, 360, 200]");
}

TEST(ArrowAceroTransformTest, ScalarAggregatesAndStatistics) {
  auto result = RunQuery(R"({"steps": [
      {"filter": {"expr": "qty is not null"}},
      {"aggregate": {"aggregates": [
        {"function": "sum", "expr": "qty", "name": "sum_qty"},
        {"function": "count_all", "name": "n"},
        {"function": "count_distinct", "expr": "region", "name": "regions"},
        {"function": "stddev", "expr": "qty", "name": "sd"},
        {"function": "stddev_samp", "expr": "qty", "name": "sd_samp"},
        {"function": "stddev_pop", "expr": "qty", "name": "sd_pop"},
        {"function": "variance", "expr": "qty", "name": "var"},
        {"function": "var_samp", "expr": "qty", "name": "var_samp"},
        {"function": "var_pop", "expr": "qty", "name": "var_pop"},
        {"function": "approximate_median", "expr": "qty", "name": "median"}
      ]}}
    ]})",
                         SalesTable());
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->num_rows(), 1);
  ExpectColumn(result, "sum_qty", arrow::int64(), "[16]");
  ExpectColumn(result, "n", arrow::int64(), "[5]");
  ExpectColumn(result, "regions", arrow::int64(), "[3]");
  ExpectColumn(result, "median", arrow::float64(), "[3]");
  // qty = 1, 2, 3, 4, 6: mean 3.2, sum of squared deviations 14.8.
  auto value = [&](const std::string& name) {
    return std::static_pointer_cast<arrow::DoubleArray>(result->GetColumnByName(name)->chunk(0))
        ->Value(0);
  };
  EXPECT_NEAR(value("var"), 14.8 / 4, 1e-12);
  EXPECT_NEAR(value("var_samp"), 14.8 / 4, 1e-12);
  EXPECT_NEAR(value("var_pop"), 14.8 / 5, 1e-12);
  EXPECT_NEAR(value("sd"), std::sqrt(14.8 / 4), 1e-12);
  EXPECT_NEAR(value("sd_samp"), std::sqrt(14.8 / 4), 1e-12);
  EXPECT_NEAR(value("sd_pop"), std::sqrt(14.8 / 5), 1e-12);
}

TEST(ArrowAceroTransformTest, ScalarAggregateOverNoRows) {
  auto result = RunQuery(R"({"steps": [
      {"filter": {"expr": "false"}},
      {"aggregate": {"aggregates": [
        {"function": "sum", "expr": "qty", "name": "s"},
        {"function": "count_all", "name": "n"}
      ]}}
    ]})",
                         SalesTable());
  ExpectColumn(result, "s", arrow::int64(), "[null]");
  ExpectColumn(result, "n", arrow::int64(), "[0]");
}

TEST(ArrowAceroTransformTest, KeysOnlyAggregateIsDistinct) {
  auto result = RunQuery(R"({"steps": [
      {"aggregate": {"keys": ["region", "product"]}},
      {"order_by": {"keys": [{"field": "region"}, {"field": "product", "descending": true}]}}
    ]})",
                         SalesTable());
  ExpectColumn(result, "region", arrow::utf8(), R"(["east", "east", "north", "west", "west"])");
  ExpectColumn(result, "product", arrow::utf8(), R"(["b", "a", null, "b", "a"])");
}

TEST(ArrowAceroTransformTest, OrderByDirectionsAndNulls) {
  auto result = RunQuery(R"({"steps": [
      {"order_by": {"keys": [{"field": "qty", "descending": true}]}}
    ]})",
                         SalesTable());
  ExpectColumn(result, "qty", arrow::int64(), "[6, 4, 3, 2, 1, null]");
  result = RunQuery(R"({"steps": [
      {"order_by": {"keys": [{"field": "qty", "nulls_first": true}]}}
    ]})",
                    SalesTable());
  ExpectColumn(result, "qty", arrow::int64(), "[null, 1, 2, 3, 4, 6]");
}

TEST(ArrowAceroTransformTest, LimitAfterOrderByAndInInputOrder) {
  auto result = RunQuery(R"({"steps": [
      {"order_by": {"keys": [{"field": "price", "descending": true}]}},
      {"limit": {"count": 2, "offset": 1}}
    ]})",
                         SalesTable());
  ExpectColumn(result, "price", arrow::float64(), "[50, 40]");
  result = RunQuery(R"({"steps": [
      {"filter": {"expr": "price > 15"}},
      {"limit": {"count": 2}}
    ]})",
                    SalesTable());
  ExpectColumn(result, "price", arrow::float64(), "[20, 30]");  // input order is kept
}

TEST(ArrowAceroTransformTest, LargeInputIsSortedAcrossBatchesAndThreads) {
  std::mt19937_64 rng(7);
  std::uniform_int_distribution<int64_t> dist(0, 1'000'000);
  arrow::Int64Builder builder;
  std::vector<int64_t> values;
  for (int i = 0; i < 200'000; ++i) {
    values.push_back(dist(rng));
    ASSERT_TRUE(builder.Append(values.back()).ok());
  }
  auto table = arrow::Table::Make(arrow::schema({arrow::field("v", arrow::int64())}),
                                  {builder.Finish().ValueOrDie()});
  std::sort(values.begin(), values.end(), std::greater<>());

  auto sorted = RunQuery(R"({"batch_size": 1000, "use_threads": true, "steps": [
      {"filter": {"expr": "v >= 0"}},
      {"order_by": {"keys": [{"field": "v", "descending": true}]}}
    ]})",
                         table);
  ASSERT_NE(sorted, nullptr);
  ASSERT_EQ(sorted->num_rows(), static_cast<int64_t>(values.size()));
  auto column = sorted->GetColumnByName("v");
  int64_t row = 0;
  bool in_order = true;
  for (const auto& chunk : column->chunks()) {
    auto array = std::static_pointer_cast<arrow::Int64Array>(chunk);
    for (int64_t i = 0; i < array->length(); ++i, ++row) {
      in_order = in_order && array->Value(i) == values[static_cast<size_t>(row)];
    }
  }
  EXPECT_TRUE(in_order);

  auto top = RunQuery(R"({"batch_size": 1000, "steps": [
      {"order_by": {"keys": [{"field": "v", "descending": true}]}},
      {"limit": {"count": 3}}
    ]})",
                      table);
  ExpectColumn(top, "v", arrow::int64(),
               "[" + std::to_string(values[0]) + ", " + std::to_string(values[1]) + ", " +
                   std::to_string(values[2]) + "]");

  auto single_threaded = RunQuery(R"({"use_threads": false, "steps": [
      {"aggregate": {"aggregates": [{"function": "count_all", "name": "n"}]}}
    ]})",
                                  table);
  ExpectColumn(single_threaded, "n", arrow::int64(), "[200000]");
}

TEST(ArrowAceroTransformTest, RecordBatchOutputIsOneBatch) {
  auto table = arrow::ConcatenateTables({SalesTable(), SalesTable()}).ValueOrDie();
  ArrowAceroTransform stage;
  ASSERT_TRUE(stage.configure(ConfigFromJson(R"({
      "output_type": "OUTPUT_TYPE_RECORD_BATCH", "batch_size": 2,
      "steps": [{"filter": {"expr": "price > 10"}}]})")));
  flowpipe::StageContext ctx;
  flowpipe::Payload output;
  stage.process(ctx, SerializeTablePayload(table), output);
  auto reader = arrow::ipc::RecordBatchStreamReader::Open(
                    std::make_shared<arrow::io::BufferReader>(
                        arrow::Buffer::Wrap(output.data(), static_cast<int64_t>(output.size))))
                    .ValueOrDie();
  auto batch = reader->Next().ValueOrDie();
  ASSERT_NE(batch, nullptr);
  EXPECT_EQ(batch->num_rows(), 10);
  EXPECT_EQ(reader->Next().ValueOrDie(), nullptr) << "a single record batch";
}

TEST(ArrowAceroTransformTest, EmptyResultKeepsTheSchema) {
  auto result = RunQuery(R"({"steps": [{"filter": {"expr": "price < 0"}}]})", SalesTable());
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->num_rows(), 0);
  EXPECT_TRUE(result->schema()->Equals(*SalesTable()->schema()));
}

// ============================================================
// Joins
// ============================================================
namespace {
std::shared_ptr<arrow::Table> ProductTable() {
  auto schema = arrow::schema({
      arrow::field("product", arrow::utf8()),
      arrow::field("label", arrow::utf8()),
      arrow::field("price", arrow::float64()),
      arrow::field("unused", arrow::int32()),
  });
  return arrow::Table::Make(schema, {
                                        Json(arrow::utf8(), R"(["a", "c"])"),
                                        Json(arrow::utf8(), R"(["Apple", "Cherry"])"),
                                        Json(arrow::float64(), "[1.0, 3.0]"),
                                        Json(arrow::int32(), "[0, 0]"),
                                    });
}

std::filesystem::path WriteProducts() {
  auto path = MakeTempPath("products.parquet");
  WriteParquet(path, ProductTable());
  return path;
}

std::string JoinQuery(const std::filesystem::path& side, const std::string& extra,
                      const std::string& order = "qty") {
  return R"({"steps": [
      {"project": {"columns": [{"expr": "product"}, {"expr": "qty"}]}},
      {"join": {"table": {"path": ")" +
         side.string() + R"(", "columns": ["product", "label"]},
                "left_keys": ["product"], "right_keys": ["product"])" +
         extra + R"(}},
      {"order_by": {"keys": [{"field": ")" +
         order + R"(", "nulls_first": true}]}}
    ]})";
}
}  // namespace

TEST(ArrowAceroTransformTest, InnerJoinWithSideTableColumns) {
  auto side = WriteProducts();
  auto result = RunQuery(JoinQuery(side, ""), SalesTable());
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->schema()->field_names(),
            (std::vector<std::string>{"product", "qty", "product_right", "label"}))
      << "only the listed side columns; colliding names get the right suffix";
  ExpectColumn(result, "qty", arrow::int64(), "[null, 1, 4]");
  ExpectColumn(result, "label", arrow::utf8(), R"(["Apple", "Apple", "Apple"])");
}

TEST(ArrowAceroTransformTest, OuterSemiAndAntiJoins) {
  auto side = WriteProducts();
  auto left = RunQuery(JoinQuery(side, R"(, "type": "JOIN_TYPE_LEFT_OUTER")"), SalesTable());
  ExpectColumn(left, "qty", arrow::int64(), "[null, 1, 2, 3, 4, 6]");
  ExpectColumn(left, "label", arrow::utf8(), R"(["Apple", "Apple", null, null, "Apple", null])");

  auto semi = RunQuery(JoinQuery(side, R"(, "type": "JOIN_TYPE_LEFT_SEMI")"), SalesTable());
  ASSERT_NE(semi, nullptr);
  EXPECT_EQ(semi->num_columns(), 2) << "semi join keeps the left columns";
  ExpectColumn(semi, "qty", arrow::int64(), "[null, 1, 4]");

  auto anti = RunQuery(JoinQuery(side, R"(, "type": "JOIN_TYPE_LEFT_ANTI")"), SalesTable());
  ExpectColumn(anti, "qty", arrow::int64(), "[2, 3, 6]");

  auto right =
      RunQuery(JoinQuery(side, R"(, "type": "JOIN_TYPE_RIGHT_OUTER")", "label"), SalesTable());
  ASSERT_NE(right, nullptr);
  EXPECT_EQ(right->num_rows(), 4) << "three matches and the unmatched 'c'";

  auto full = RunQuery(JoinQuery(side, R"(, "type": "JOIN_TYPE_FULL_OUTER")"), SalesTable());
  ASSERT_NE(full, nullptr);
  EXPECT_EQ(full->num_rows(), 7);

  auto right_semi =
      RunQuery(JoinQuery(side, R"(, "type": "JOIN_TYPE_RIGHT_SEMI")", "label"), SalesTable());
  ExpectColumn(right_semi, "label", arrow::utf8(), R"(["Apple"])");

  auto right_anti =
      RunQuery(JoinQuery(side, R"(, "type": "JOIN_TYPE_RIGHT_ANTI")", "label"), SalesTable());
  ExpectColumn(right_anti, "label", arrow::utf8(), R"(["Cherry"])");
}

TEST(ArrowAceroTransformTest, JoinSuffixesAndWholeSideTable) {
  auto side = WriteProducts();
  auto result = RunQuery(R"({"steps": [
      {"join": {"table": {"path": ")" +
                             side.string() + R"("},
                "left_keys": ["product"], "right_keys": ["product"],
                "left_suffix": "_l", "right_suffix": "_r"}},
      {"order_by": {"keys": [{"field": "qty"}]}}
    ]})",
                         SalesTable());
  ASSERT_NE(result, nullptr);
  EXPECT_NE(result->schema()->GetFieldIndex("price_l"), -1) << result->schema()->ToString();
  EXPECT_NE(result->schema()->GetFieldIndex("price_r"), -1);
  EXPECT_NE(result->schema()->GetFieldIndex("unused"), -1) << "all side columns by default";
  ExpectColumn(result, "price_r", arrow::float64(), "[1, 1, 1]");
}

TEST(ArrowAceroTransformTest, SideTableFromDirectory) {
  auto dir = MakeTempPath("products_dir");
  std::filesystem::create_directories(dir / "nested");
  auto products = ProductTable();
  WriteParquet(dir / "part-0.parquet", products->Slice(0, 1));
  WriteParquet(dir / "nested" / "part-1.parquet", products->Slice(1, 1));
  std::ofstream(dir / "README.txt") << "not parquet";
  auto result =
      RunQuery(JoinQuery(dir, R"(, "type": "JOIN_TYPE_RIGHT_SEMI")", "label"), SalesTable());
  ExpectColumn(result, "label", arrow::utf8(), R"(["Apple"])");
}

TEST(ArrowAceroTransformTest, SideTableIsLoadedOnceAndReused) {
  auto side = WriteProducts();
  ArrowAceroTransform stage;
  ASSERT_TRUE(stage.configure(ConfigFromJson(JoinQuery(side, ""))));
  std::filesystem::remove(side);  // configure() already holds the table
  flowpipe::StageContext ctx;
  for (int i = 0; i < 3; ++i) {
    flowpipe::Payload output;
    stage.process(ctx, SerializeTablePayload(SalesTable()), output);
    EXPECT_EQ(flowpipe_stage_tests::ReadTableFromPayload(output)->num_rows(), 3);
  }
}

TEST(ArrowAceroTransformTest, JoinConfigErrors) {
  auto side = WriteProducts();
  auto join = [&](const std::string& body) {
    return PlanError(R"({"steps": [{"join": {)" + body + "}}]}");
  };
  const std::string table = R"("table": {"path": ")" + side.string() + R"("})";
  EXPECT_NE(join(R"("left_keys": ["a"], "right_keys": ["product"])").find("table.path is required"),
            std::string::npos);
  EXPECT_NE(join(table + R"(, "right_keys": ["product"])").find("left_keys and right_keys"),
            std::string::npos);
  EXPECT_NE(join(table + R"(, "left_keys": ["a", "b"], "right_keys": ["product"])")
                .find("the same length"),
            std::string::npos);
  EXPECT_NE(join(table + R"(, "left_keys": ["a"], "right_keys": ["nope"])")
                .find("right key 'nope' is not a column of the side table"),
            std::string::npos);
  EXPECT_NE(join(R"("table": {"path": "/no/such/side.parquet"}, "left_keys": ["a"],
                    "right_keys": ["b"])")
                .find("steps[0] (join): cannot load side table /no/such/side.parquet"),
            std::string::npos);
  EXPECT_NE(join(R"("table": {"path": ")" + side.string() +
                 R"(", "columns": ["nope"]}, "left_keys": ["a"], "right_keys": ["b"])")
                .find("column 'nope' not found"),
            std::string::npos);
  EXPECT_NE(join(R"("table": {"path": ")" + side.string() +
                 R"(", "columns": ["label", "label"]}, "left_keys": ["a"], "right_keys": ["b"])")
                .find("lists a column twice"),
            std::string::npos);
  auto empty_dir = MakeTempPath("empty_side");
  std::filesystem::create_directories(empty_dir);
  EXPECT_NE(join(R"("table": {"path": ")" + empty_dir.string() +
                 R"("}, "left_keys": ["a"], "right_keys": ["b"])")
                .find("no parquet files"),
            std::string::npos);
  EXPECT_NE(join(R"("table": {"path": "not-a-uri", "common": {"filesystem": "FILE_SYSTEM_S3"}},
                    "left_keys": ["a"], "right_keys": ["b"])")
                .find("cannot load side table"),
            std::string::npos);
  auto corrupt = MakeTempPath("corrupt_side.parquet");
  std::ofstream(corrupt) << "not parquet";
  EXPECT_NE(join(R"("table": {"path": ")" + corrupt.string() +
                 R"("}, "left_keys": ["a"], "right_keys": ["b"])")
                .find("cannot load side table"),
            std::string::npos);
}

TEST(ArrowAceroTransformTest, JoinKeyTypeMismatchFailsTheFlow) {
  auto side = WriteProducts();
  ArrowAceroTransform stage;
  ASSERT_TRUE(stage.configure(ConfigFromJson(R"({"steps": [
      {"join": {"table": {"path": ")" + side.string() +
                                             R"("},
                "left_keys": ["qty"], "right_keys": ["product"]}}]})")));
  flowpipe::StageContext ctx;
  flowpipe::Payload output;
  EXPECT_THROW(stage.process(ctx, SerializeTablePayload(SalesTable()), output), std::runtime_error);
}

// ============================================================
// Configuration and process() errors
// ============================================================
TEST(ArrowAceroTransformTest, ConfigErrors) {
  ArrowAceroTransform stage;
  EXPECT_FALSE(stage.configure(ConfigFromJson("{}"))) << "no steps";
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"steps": [], "no_such_field": 1})")));
  EXPECT_FALSE(stage.configure(ConfigFromJson(R"({"steps": [{"filter": {"expr": "a +"}}]})")));

  EXPECT_EQ(PlanError(R"({"steps": []})"), "steps is empty");
  EXPECT_EQ(PlanError(R"({"steps": [{}]})"), "steps[0] (step): no step type set");
  EXPECT_EQ(PlanError(R"({"batch_size": 0, "steps": [{"filter": {"expr": "true"}}]})"),
            "batch_size must be > 0");
  EXPECT_EQ(PlanError(R"({"steps": [{"filter": {}}]})"), "steps[0] (filter): expr is empty");
  EXPECT_EQ(PlanError(R"({"steps": [{"filter": {"expr": "true"}}, {"filter": {"expr": "a +"}}]})"),
            "steps[1] (filter): expr: expression 'a +' at position 4: unexpected end of "
            "expression");
  EXPECT_EQ(PlanError(R"({"steps": [{"project": {}}]})"), "steps[0] (project): columns is empty");
  EXPECT_EQ(PlanError(R"({"steps": [{"project": {"columns": [{"expr": "a + 1"}]}}]})"),
            "steps[0] (project): columns[0].name is required for an expression that is not a "
            "bare column name");
  EXPECT_EQ(PlanError(R"({"steps": [{"project": {"columns": [{"expr": "a"}, {"name": "a",
              "expr": "b"}]}}]})"),
            "steps[0] (project): columns[1]: duplicate column name 'a'");
  EXPECT_EQ(PlanError(R"({"steps": [{"project": {"columns": [{"name": "x", "expr": ""}]}}]})"),
            "steps[0] (project): columns[0].expr is empty");
  EXPECT_EQ(PlanError(R"({"steps": [{"aggregate": {}}]})"),
            "steps[0] (aggregate): needs keys or aggregates");
  EXPECT_EQ(PlanError(R"({"steps": [{"aggregate": {"keys": [""]}}]})"),
            "steps[0] (aggregate): keys has an empty name");
  EXPECT_EQ(PlanError(R"({"steps": [{"aggregate": {"keys": ["a", "a"]}}]})"),
            "steps[0] (aggregate): duplicate key 'a'");
  EXPECT_EQ(PlanError(R"({"steps": [{"aggregate": {"aggregates": [{"function": "median",
              "expr": "a", "name": "m"}]}}]})"),
            "steps[0] (aggregate): aggregates[0]: unknown aggregate function 'median'");
  EXPECT_EQ(PlanError(R"({"steps": [{"aggregate": {"aggregates": [{"function": "sum",
              "expr": "a"}]}}]})"),
            "steps[0] (aggregate): aggregates[0].name is required");
  EXPECT_EQ(PlanError(R"({"steps": [{"aggregate": {"keys": ["a"], "aggregates": [
              {"function": "sum", "expr": "b", "name": "a"}]}}]})"),
            "steps[0] (aggregate): aggregates[0]: duplicate output name 'a'");
  EXPECT_EQ(PlanError(R"({"steps": [{"aggregate": {"aggregates": [{"function": "count_all",
              "expr": "a", "name": "n"}]}}]})"),
            "steps[0] (aggregate): aggregates[0]: count_all takes no expr");
  EXPECT_EQ(PlanError(R"({"steps": [{"aggregate": {"aggregates": [{"function": "count",
              "name": "n"}]}}]})"),
            "steps[0] (aggregate): aggregates[0]: count needs an expr (count_all counts rows)");
  EXPECT_EQ(PlanError(R"({"steps": [{"aggregate": {"aggregates": [{"function": "sum",
              "expr": "(", "name": "n"}]}}]})"),
            "steps[0] (aggregate): aggregates[0].expr: expression '(' at position 2: unexpected "
            "end of expression");
  EXPECT_EQ(PlanError(R"({"steps": [{"order_by": {}}]})"), "steps[0] (order_by): keys is empty");
  EXPECT_EQ(PlanError(R"({"steps": [{"order_by": {"keys": [{"descending": true}]}}]})"),
            "steps[0] (order_by): a sort key has no field");
  EXPECT_EQ(PlanError(R"({"steps": [{"limit": {"count": -1}}]})"),
            "steps[0] (limit): count and offset must be >= 0");
  EXPECT_NE(PlanError(R"({"steps": [{"aggregate": {"keys": ["a"]}}, {"limit": {"count": 1}}]})")
                .find("steps[1] (limit): needs a defined row order"),
            std::string::npos);
  EXPECT_EQ(PlanError(R"({"steps": [{"aggregate": {"keys": ["a"]}},
              {"order_by": {"keys": [{"field": "a"}]}}, {"limit": {"count": 1}}]})"),
            "");
}

TEST(ArrowAceroTransformTest, ProcessErrorsThrow) {
  flowpipe::StageContext ctx;
  flowpipe::Payload output;
  ArrowAceroTransform unconfigured;
  EXPECT_THROW(unconfigured.process(ctx, SerializeTablePayload(SalesTable()), output),
               std::runtime_error);

  ArrowAceroTransform stage;
  ASSERT_TRUE(stage.configure(ConfigFromJson(R"({"steps": [{"filter": {"expr": "nope > 1"}}]})")));
  EXPECT_THROW(stage.process(ctx, GarbagePayload(), output), std::runtime_error);
  try {
    stage.process(ctx, SerializeTablePayload(SalesTable()), output);
    ADD_FAILURE() << "an unknown column must fail the flow";
  } catch (const std::runtime_error& error) {
    EXPECT_NE(std::string(error.what()).find("arrow_acero_transform query failed"),
              std::string::npos)
        << error.what();
  }
  EXPECT_TRUE(output.empty());
}

TEST(ArrowAceroTransformTest, SkipsWhenStoppedOrEmptyAndKeepsMeta) {
  ArrowAceroTransform stage;
  EXPECT_EQ(stage.name(), "arrow_acero_transform");
  ASSERT_TRUE(stage.configure(ConfigFromJson(R"({"steps": [{"filter": {"expr": "true"}}]})")));

  std::atomic<bool> stop_flag{true};
  flowpipe::StageContext stopped;
  stopped.stop = flowpipe::StopToken(&stop_flag);
  flowpipe::Payload output;
  stage.process(stopped, SerializeTablePayload(SalesTable()), output);
  EXPECT_TRUE(output.empty());

  flowpipe::StageContext ctx;
  stage.process(ctx, flowpipe::Payload{}, output);
  EXPECT_TRUE(output.empty());

  output.meta.schema_id = "kept";
  stage.process(ctx, SerializeTablePayload(SalesTable()), output);
  EXPECT_FALSE(output.empty());
  EXPECT_EQ(output.meta.schema_id, "kept");
}

TEST(ArrowAceroTransformTest, PluginEntryPointsCreateAndDestroy) {
  flowpipe::IStage* stage = flowpipe_create_stage_arrow_acero_transform();
  ASSERT_NE(stage, nullptr);
  EXPECT_EQ(stage->name(), "arrow_acero_transform");
  flowpipe_destroy_stage_arrow_acero_transform(stage);
}

// ============================================================
// TPC-H Q1, Q6 and Q14 against results computed with plain loops
// ============================================================
namespace {
struct LineItem {
  int64_t orderkey, partkey, suppkey;
  int32_t linenumber;
  double quantity, extendedprice, discount, tax;
  std::string returnflag, linestatus;
  int32_t shipdate;
};

struct Part {
  int64_t partkey;
  std::string type;
};

constexpr int kParts = 400;

std::vector<Part> GenerateParts() {
  static const char* const kTypes1[] = {"STANDARD", "SMALL", "MEDIUM", "LARGE", "ECONOMY", "PROMO"};
  static const char* const kTypes2[] = {"ANODIZED", "BURNISHED", "PLATED", "POLISHED", "BRUSHED"};
  static const char* const kTypes3[] = {"TIN", "NICKEL", "BRASS", "STEEL", "COPPER"};
  std::mt19937 rng(1);
  std::vector<Part> parts;
  for (int64_t key = 1; key <= kParts; ++key) {
    parts.push_back({key, std::string(kTypes1[rng() % 6]) + " " + kTypes2[rng() % 5] + " " +
                              kTypes3[rng() % 5]});
  }
  return parts;
}

std::vector<LineItem> GenerateLineItems(int rows) {
  std::mt19937 rng(2);
  std::vector<LineItem> items;
  const int32_t first_day = 8035;  // 1992-01-01
  const int32_t last_day = 10561;  // 1998-12-01
  for (int i = 0; i < rows; ++i) {
    LineItem item;
    item.orderkey = 1 + i / 4;
    item.linenumber = 1 + i % 4;
    // A few keys past the part table: they drop out of Q14's inner join.
    item.partkey = 1 + static_cast<int64_t>(rng() % (kParts + 20));
    item.suppkey = 1 + static_cast<int64_t>(rng() % 100);
    item.quantity = static_cast<double>(1 + rng() % 50);
    item.extendedprice = item.quantity * (900.0 + static_cast<double>(item.partkey % 200) + 0.25);
    item.discount = static_cast<double>(rng() % 11) / 100.0;
    item.tax = static_cast<double>(rng() % 9) / 100.0;
    item.shipdate = first_day + static_cast<int32_t>(rng() % (last_day - first_day + 1));
    item.returnflag = item.shipdate > 9300 ? "N" : (rng() % 2 ? "R" : "A");
    item.linestatus = item.shipdate > 9500 ? "O" : "F";
    items.push_back(item);
  }
  return items;
}

std::shared_ptr<arrow::Table> LineItemTable(const std::vector<LineItem>& items) {
  arrow::Int64Builder orderkey, partkey, suppkey;
  arrow::Int32Builder linenumber;
  arrow::DoubleBuilder quantity, extendedprice, discount, tax;
  arrow::StringBuilder returnflag, linestatus;
  arrow::Date32Builder shipdate;
  for (const auto& item : items) {
    EXPECT_TRUE(orderkey.Append(item.orderkey).ok());
    EXPECT_TRUE(partkey.Append(item.partkey).ok());
    EXPECT_TRUE(suppkey.Append(item.suppkey).ok());
    EXPECT_TRUE(linenumber.Append(item.linenumber).ok());
    EXPECT_TRUE(quantity.Append(item.quantity).ok());
    EXPECT_TRUE(extendedprice.Append(item.extendedprice).ok());
    EXPECT_TRUE(discount.Append(item.discount).ok());
    EXPECT_TRUE(tax.Append(item.tax).ok());
    EXPECT_TRUE(returnflag.Append(item.returnflag).ok());
    EXPECT_TRUE(linestatus.Append(item.linestatus).ok());
    EXPECT_TRUE(shipdate.Append(item.shipdate).ok());
  }
  auto schema = arrow::schema({
      arrow::field("l_orderkey", arrow::int64()),
      arrow::field("l_partkey", arrow::int64()),
      arrow::field("l_suppkey", arrow::int64()),
      arrow::field("l_linenumber", arrow::int32()),
      arrow::field("l_quantity", arrow::float64()),
      arrow::field("l_extendedprice", arrow::float64()),
      arrow::field("l_discount", arrow::float64()),
      arrow::field("l_tax", arrow::float64()),
      arrow::field("l_returnflag", arrow::utf8()),
      arrow::field("l_linestatus", arrow::utf8()),
      arrow::field("l_shipdate", arrow::date32()),
  });
  return arrow::Table::Make(
      schema,
      {orderkey.Finish().ValueOrDie(), partkey.Finish().ValueOrDie(), suppkey.Finish().ValueOrDie(),
       linenumber.Finish().ValueOrDie(), quantity.Finish().ValueOrDie(),
       extendedprice.Finish().ValueOrDie(), discount.Finish().ValueOrDie(),
       tax.Finish().ValueOrDie(), returnflag.Finish().ValueOrDie(),
       linestatus.Finish().ValueOrDie(), shipdate.Finish().ValueOrDie()});
}

std::filesystem::path WritePartTable(const std::vector<Part>& parts) {
  arrow::Int64Builder partkey;
  arrow::StringBuilder name, type;
  arrow::Int32Builder size;
  for (const auto& part : parts) {
    EXPECT_TRUE(partkey.Append(part.partkey).ok());
    EXPECT_TRUE(name.Append("part " + std::to_string(part.partkey)).ok());
    EXPECT_TRUE(type.Append(part.type).ok());
    EXPECT_TRUE(size.Append(static_cast<int32_t>(part.partkey % 50)).ok());
  }
  auto schema = arrow::schema(
      {arrow::field("p_partkey", arrow::int64()), arrow::field("p_name", arrow::utf8()),
       arrow::field("p_type", arrow::utf8()), arrow::field("p_size", arrow::int32())});
  auto table =
      arrow::Table::Make(schema, {partkey.Finish().ValueOrDie(), name.Finish().ValueOrDie(),
                                  type.Finish().ValueOrDie(), size.Finish().ValueOrDie()});
  auto path = MakeTempPath("part.parquet");
  WriteParquet(path, table);
  return path;
}

double DoubleAt(const std::shared_ptr<arrow::Table>& table, const std::string& name, int64_t row) {
  auto scalar = table->GetColumnByName(name)->GetScalar(row).ValueOrDie();
  return std::static_pointer_cast<arrow::DoubleScalar>(scalar)->value;
}

int64_t Int64At(const std::shared_ptr<arrow::Table>& table, const std::string& name, int64_t row) {
  auto scalar = table->GetColumnByName(name)->GetScalar(row).ValueOrDie();
  return std::static_pointer_cast<arrow::Int64Scalar>(scalar)->value;
}

std::string StringAt(const std::shared_ptr<arrow::Table>& table, const std::string& name,
                     int64_t row) {
  auto scalar = table->GetColumnByName(name)->GetScalar(row).ValueOrDie();
  return std::string(std::static_pointer_cast<arrow::StringScalar>(scalar)->view());
}

void ExpectClose(double actual, double expected, const std::string& what) {
  EXPECT_NEAR(actual, expected, std::abs(expected) * 1e-9 + 1e-9) << what;
}

constexpr int kLineItems = 30000;

// The flow configs from the stage README, as JSON.
const char* const kQ1 = R"json({"batch_size": 4096, "steps": [
  {"filter": {"expr": "l_shipdate <= date '1998-09-02'"}},
  {"project": {"columns": [
    {"expr": "l_returnflag"},
    {"expr": "l_linestatus"},
    {"expr": "l_quantity"},
    {"expr": "l_extendedprice"},
    {"expr": "l_discount"},
    {"name": "disc_price", "expr": "l_extendedprice * (1 - l_discount)"},
    {"name": "charge", "expr": "disc_price * (1 + l_tax)"}
  ]}},
  {"aggregate": {"keys": ["l_returnflag", "l_linestatus"], "aggregates": [
    {"function": "sum", "expr": "l_quantity", "name": "sum_qty"},
    {"function": "sum", "expr": "l_extendedprice", "name": "sum_base_price"},
    {"function": "sum", "expr": "disc_price", "name": "sum_disc_price"},
    {"function": "sum", "expr": "charge", "name": "sum_charge"},
    {"function": "avg", "expr": "l_quantity", "name": "avg_qty"},
    {"function": "avg", "expr": "l_extendedprice", "name": "avg_price"},
    {"function": "avg", "expr": "l_discount", "name": "avg_disc"},
    {"function": "count_all", "name": "count_order"}
  ]}},
  {"order_by": {"keys": [{"field": "l_returnflag"}, {"field": "l_linestatus"}]}}
]})json";

const char* const kQ6 = R"json({"batch_size": 4096, "steps": [
  {"filter": {"expr": "l_shipdate >= date '1994-01-01' AND l_shipdate < date '1995-01-01' AND l_discount BETWEEN 0.05 AND 0.07 AND l_quantity < 24"}},
  {"aggregate": {"aggregates": [
    {"function": "sum", "expr": "l_extendedprice * l_discount", "name": "revenue"}
  ]}}
]})json";

std::string Q14(const std::filesystem::path& part) {
  return R"json({"batch_size": 4096, "steps": [
  {"filter": {"expr": "l_shipdate >= date '1995-09-01' AND l_shipdate < date '1995-10-01'"}},
  {"join": {"table": {"path": ")json" +
         part.string() + R"json(", "columns": ["p_partkey", "p_type"]},
            "left_keys": ["l_partkey"], "right_keys": ["p_partkey"]}},
  {"aggregate": {"aggregates": [
    {"function": "sum", "expr": "CASE WHEN p_type LIKE 'PROMO%' THEN l_extendedprice * (1 - l_discount) ELSE 0 END", "name": "promo_revenue_sum"},
    {"function": "sum", "expr": "l_extendedprice * (1 - l_discount)", "name": "revenue_sum"}
  ]}},
  {"project": {"columns": [
    {"name": "promo_revenue", "expr": "100.00 * promo_revenue_sum / revenue_sum"}
  ]}}
]})json";
}
}  // namespace

TEST(ArrowAceroTransformTpchTest, Q1PricingSummary) {
  const auto items = GenerateLineItems(kLineItems);
  struct Group {
    double sum_qty = 0, sum_base = 0, sum_disc_price = 0, sum_charge = 0, sum_disc = 0;
    int64_t count = 0;
  };
  std::map<std::pair<std::string, std::string>, Group> expected;
  const int32_t cutoff = 10471;  // 1998-09-02
  for (const auto& item : items) {
    if (item.shipdate > cutoff) {
      continue;
    }
    auto& group = expected[{item.returnflag, item.linestatus}];
    const double disc_price = item.extendedprice * (1 - item.discount);
    group.sum_qty += item.quantity;
    group.sum_base += item.extendedprice;
    group.sum_disc_price += disc_price;
    group.sum_charge += disc_price * (1 + item.tax);
    group.sum_disc += item.discount;
    ++group.count;
  }
  ASSERT_GE(expected.size(), 3u);

  auto result = RunQuery(kQ1, LineItemTable(items));
  ASSERT_NE(result, nullptr);
  EXPECT_EQ(result->schema()->field_names(),
            (std::vector<std::string>{"l_returnflag", "l_linestatus", "sum_qty", "sum_base_price",
                                      "sum_disc_price", "sum_charge", "avg_qty", "avg_price",
                                      "avg_disc", "count_order"}));
  ASSERT_EQ(result->num_rows(), static_cast<int64_t>(expected.size()));
  int64_t row = 0;
  for (const auto& [key, group] : expected) {
    EXPECT_EQ(StringAt(result, "l_returnflag", row), key.first);
    EXPECT_EQ(StringAt(result, "l_linestatus", row), key.second);
    const auto count = static_cast<double>(group.count);
    ExpectClose(DoubleAt(result, "sum_qty", row), group.sum_qty, "sum_qty");
    ExpectClose(DoubleAt(result, "sum_base_price", row), group.sum_base, "sum_base_price");
    ExpectClose(DoubleAt(result, "sum_disc_price", row), group.sum_disc_price, "sum_disc_price");
    ExpectClose(DoubleAt(result, "sum_charge", row), group.sum_charge, "sum_charge");
    ExpectClose(DoubleAt(result, "avg_qty", row), group.sum_qty / count, "avg_qty");
    ExpectClose(DoubleAt(result, "avg_price", row), group.sum_base / count, "avg_price");
    ExpectClose(DoubleAt(result, "avg_disc", row), group.sum_disc / count, "avg_disc");
    EXPECT_EQ(Int64At(result, "count_order", row), group.count);
    ++row;
  }
}

TEST(ArrowAceroTransformTpchTest, Q6ForecastingRevenueChange) {
  const auto items = GenerateLineItems(kLineItems);
  double revenue = 0;
  int64_t matches = 0;
  for (const auto& item : items) {
    if (item.shipdate >= 8766 && item.shipdate < 9131 && item.discount >= 0.05 &&
        item.discount <= 0.07 && item.quantity < 24) {
      revenue += item.extendedprice * item.discount;
      ++matches;
    }
  }
  ASSERT_GT(matches, 100);

  auto result = RunQuery(kQ6, LineItemTable(items));
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->num_rows(), 1);
  ExpectClose(DoubleAt(result, "revenue", 0), revenue, "revenue");
}

TEST(ArrowAceroTransformTpchTest, Q14PromotionEffect) {
  const auto items = GenerateLineItems(kLineItems);
  const auto parts = GenerateParts();
  std::map<int64_t, std::string> part_types;
  for (const auto& part : parts) {
    part_types[part.partkey] = part.type;
  }
  double promo = 0;
  double total = 0;
  int64_t matches = 0;
  for (const auto& item : items) {
    if (item.shipdate < 9374 || item.shipdate >= 9404) {
      continue;
    }
    auto part = part_types.find(item.partkey);
    if (part == part_types.end()) {
      continue;  // inner join
    }
    const double revenue = item.extendedprice * (1 - item.discount);
    if (part->second.rfind("PROMO", 0) == 0) {
      promo += revenue;
    }
    total += revenue;
    ++matches;
  }
  ASSERT_GT(matches, 100);
  ASSERT_GT(promo, 0);

  auto result = RunQuery(Q14(WritePartTable(parts)), LineItemTable(items));
  ASSERT_NE(result, nullptr);
  ASSERT_EQ(result->num_rows(), 1);
  EXPECT_EQ(result->schema()->field_names(), (std::vector<std::string>{"promo_revenue"}));
  ExpectClose(DoubleAt(result, "promo_revenue", 0), 100.0 * promo / total, "promo_revenue");
}
