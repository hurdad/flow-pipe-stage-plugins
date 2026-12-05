#pragma once

// A small SQL-like expression language for arrow_acero_transform, parsed into
// arrow::compute::Expression. The grammar is in README.md; in short:
//
//   expr       := or
//   or         := and (OR and)*
//   and        := not (AND not)*
//   not        := NOT not | predicate
//   predicate  := sum [ cmp sum
//                     | IS [NOT] NULL
//                     | [NOT] BETWEEN sum AND sum
//                     | [NOT] IN '(' literal (',' literal)* ')'
//                     | [NOT] (LIKE | ILIKE) 'pattern' ]
//   sum        := product (('+' | '-') product)*
//   product    := unary (('*' | '/') unary)*
//   unary      := ('-' | '+') unary | primary
//   primary    := integer | float | 'string' | DATE 'YYYY-MM-DD' | TRUE | FALSE
//               | NULL | CASE ... END | CAST '(' expr AS type ')'
//               | name '(' [expr (',' expr)*] ')' | name | "quoted name"
//               | '(' expr ')'
//
// Keywords are case-insensitive; column names are case-sensitive. Errors
// carry the 1-based character position of the offending token.

#include <arrow/api.h>
#include <arrow/compute/api.h>
#include <arrow/compute/expression.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace flowpipe_acero {

namespace cp = arrow::compute;

/// Names already defined (earlier columns of the same project step): an
/// identifier that matches one is replaced by its expression.
using ExpressionBindings = std::unordered_map<std::string, cp::Expression>;

namespace detail {

class ParseError : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

enum class TokenKind { kEnd, kIdent, kQuotedIdent, kInteger, kFloat, kString, kSymbol };

struct Token {
  TokenKind kind = TokenKind::kEnd;
  std::string text;
  size_t pos = 0;  // 0-based offset in the expression
};

inline std::string Lower(std::string_view text) {
  std::string out(text);
  for (auto& c : out) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  return out;
}

inline bool IsReserved(const std::string& lower) {
  static const char* const kReserved[] = {
      "and",  "or",   "not",  "between", "in",   "like",  "ilike", "is", "null", "case",
      "when", "then", "else", "end",     "true", "false", "cast",  "as", "date"};
  for (const char* word : kReserved) {
    if (lower == word) {
      return true;
    }
  }
  return false;
}

class Lexer {
 public:
  explicit Lexer(std::string_view text) : text_(text) {}

  std::vector<Token> Tokenize() {
    std::vector<Token> tokens;
    while (true) {
      SkipSpace();
      if (pos_ >= text_.size()) {
        tokens.push_back(Token{TokenKind::kEnd, "", pos_});
        return tokens;
      }
      tokens.push_back(Next());
    }
  }

 private:
  [[noreturn]] void Fail(size_t pos, const std::string& message) const {
    throw ParseError("at position " + std::to_string(pos + 1) + ": " + message);
  }

  void SkipSpace() {
    while (pos_ < text_.size() && std::isspace(static_cast<unsigned char>(text_[pos_]))) {
      ++pos_;
    }
  }

  // A quoted run ('string' or "name"); a doubled quote is a literal quote.
  std::string Quoted(char quote) {
    const size_t start = pos_;
    ++pos_;
    std::string value;
    while (true) {
      if (pos_ >= text_.size()) {
        Fail(start, quote == '\'' ? "unterminated string literal" : "unterminated quoted name");
      }
      const char c = text_[pos_++];
      if (c == quote) {
        if (pos_ < text_.size() && text_[pos_] == quote) {
          value.push_back(quote);
          ++pos_;
          continue;
        }
        return value;
      }
      value.push_back(c);
    }
  }

  Token Number() {
    const size_t start = pos_;
    bool is_float = false;
    while (pos_ < text_.size() && std::isdigit(static_cast<unsigned char>(text_[pos_]))) {
      ++pos_;
    }
    if (pos_ < text_.size() && text_[pos_] == '.') {
      is_float = true;
      ++pos_;
      while (pos_ < text_.size() && std::isdigit(static_cast<unsigned char>(text_[pos_]))) {
        ++pos_;
      }
    }
    if (pos_ < text_.size() && (text_[pos_] == 'e' || text_[pos_] == 'E')) {
      size_t exp = pos_ + 1;
      if (exp < text_.size() && (text_[exp] == '+' || text_[exp] == '-')) {
        ++exp;
      }
      if (exp >= text_.size() || !std::isdigit(static_cast<unsigned char>(text_[exp]))) {
        Fail(start, "malformed number '" + std::string(text_.substr(start, exp - start)) + "'");
      }
      is_float = true;
      pos_ = exp;
      while (pos_ < text_.size() && std::isdigit(static_cast<unsigned char>(text_[pos_]))) {
        ++pos_;
      }
    }
    if (pos_ < text_.size() &&
        (std::isalpha(static_cast<unsigned char>(text_[pos_])) || text_[pos_] == '_')) {
      Fail(start, "malformed number '" + std::string(text_.substr(start, pos_ - start + 1)) + "'");
    }
    return Token{is_float ? TokenKind::kFloat : TokenKind::kInteger,
                 std::string(text_.substr(start, pos_ - start)), start};
  }

  Token Next() {
    const size_t start = pos_;
    const char c = text_[pos_];
    if (std::isalpha(static_cast<unsigned char>(c)) || c == '_') {
      while (pos_ < text_.size() &&
             (std::isalnum(static_cast<unsigned char>(text_[pos_])) || text_[pos_] == '_')) {
        ++pos_;
      }
      return Token{TokenKind::kIdent, std::string(text_.substr(start, pos_ - start)), start};
    }
    if (std::isdigit(static_cast<unsigned char>(c)) ||
        (c == '.' && pos_ + 1 < text_.size() &&
         std::isdigit(static_cast<unsigned char>(text_[pos_ + 1])))) {
      return Number();
    }
    if (c == '\'') {
      return Token{TokenKind::kString, Quoted('\''), start};
    }
    if (c == '"') {
      auto name = Quoted('"');
      if (name.empty()) {
        Fail(start, "empty quoted name");
      }
      return Token{TokenKind::kQuotedIdent, std::move(name), start};
    }
    static const char* const kTwoChar[] = {"<=", ">=", "<>", "!="};
    for (const char* op : kTwoChar) {
      if (text_.substr(pos_, 2) == op) {
        pos_ += 2;
        return Token{TokenKind::kSymbol, op, start};
      }
    }
    if (std::string_view("()+-*/=<>,").find(c) != std::string_view::npos) {
      ++pos_;
      return Token{TokenKind::kSymbol, std::string(1, c), start};
    }
    Fail(start, std::string("unexpected character '") + c + "'");
  }

  std::string_view text_;
  size_t pos_ = 0;
};

// days since 1970-01-01 for a strict YYYY-MM-DD.
inline int32_t ParseDate32(const std::string& text, size_t pos) {
  auto fail = [&]() -> int32_t {
    throw ParseError("at position " + std::to_string(pos + 1) + ": invalid date '" + text +
                     "', expected YYYY-MM-DD");
  };
  if (text.size() != 10 || text[4] != '-' || text[7] != '-') {
    return fail();
  }
  auto number = [&](size_t offset, size_t length) {
    int value = 0;
    auto [ptr, ec] = std::from_chars(text.data() + offset, text.data() + offset + length, value);
    if (ec != std::errc() || ptr != text.data() + offset + length) {
      fail();
    }
    return value;
  };
  const int year = number(0, 4);
  const int month = number(5, 2);
  const int day = number(8, 2);
  const std::chrono::year_month_day ymd{std::chrono::year{year},
                                        std::chrono::month{static_cast<unsigned>(month)},
                                        std::chrono::day{static_cast<unsigned>(day)}};
  if (!ymd.ok()) {
    return fail();
  }
  return static_cast<int32_t>(std::chrono::sys_days{ymd}.time_since_epoch().count());
}

class Parser {
 public:
  Parser(std::string_view text, const ExpressionBindings* bindings)
      : tokens_(Lexer(text).Tokenize()), bindings_(bindings) {}

  cp::Expression ParseAll() {
    if (Peek().kind == TokenKind::kEnd) {
      Fail(Peek(), "empty expression");
    }
    auto expr = ParseOr();
    if (Peek().kind != TokenKind::kEnd) {
      Fail(Peek(), "unexpected " + Describe(Peek()) + " after a complete expression");
    }
    return expr;
  }

 private:
  // ---- token helpers --------------------------------------------------------
  const Token& Peek(size_t ahead = 0) const {
    const size_t index = std::min(index_ + ahead, tokens_.size() - 1);
    return tokens_[index];
  }

  const Token& Advance() {
    const Token& token = tokens_[index_];
    if (index_ + 1 < tokens_.size()) {
      ++index_;
    }
    return token;
  }

  static std::string Describe(const Token& token) {
    switch (token.kind) {
      case TokenKind::kEnd:
        return "end of expression";
      case TokenKind::kString:
        return "string '" + token.text + "'";
      case TokenKind::kQuotedIdent:
        return "name \"" + token.text + "\"";
      default:
        return "'" + token.text + "'";
    }
  }

  [[noreturn]] static void Fail(const Token& token, const std::string& message) {
    throw ParseError("at position " + std::to_string(token.pos + 1) + ": " + message);
  }

  bool IsKeyword(const Token& token, std::string_view keyword) const {
    return token.kind == TokenKind::kIdent && Lower(token.text) == keyword;
  }

  bool AcceptKeyword(std::string_view keyword) {
    if (IsKeyword(Peek(), keyword)) {
      Advance();
      return true;
    }
    return false;
  }

  void ExpectKeyword(std::string_view keyword) {
    if (!AcceptKeyword(keyword)) {
      Fail(Peek(), "expected " + Lower(keyword) + ", got " + Describe(Peek()));
    }
  }

  bool IsSymbol(const Token& token, std::string_view symbol) const {
    return token.kind == TokenKind::kSymbol && token.text == symbol;
  }

  bool AcceptSymbol(std::string_view symbol) {
    if (IsSymbol(Peek(), symbol)) {
      Advance();
      return true;
    }
    return false;
  }

  void ExpectSymbol(std::string_view symbol) {
    if (!AcceptSymbol(symbol)) {
      Fail(Peek(), "expected '" + std::string(symbol) + "', got " + Describe(Peek()));
    }
  }

  static cp::Expression Call(std::string name, std::vector<cp::Expression> args,
                             std::shared_ptr<cp::FunctionOptions> options = nullptr) {
    return cp::call(std::move(name), std::move(args), std::move(options));
  }

  // ---- grammar --------------------------------------------------------------
  cp::Expression ParseOr() {
    auto left = ParseAnd();
    while (AcceptKeyword("or")) {
      left = Call("or_kleene", {std::move(left), ParseAnd()});
    }
    return left;
  }

  cp::Expression ParseAnd() {
    auto left = ParseNot();
    while (AcceptKeyword("and")) {
      left = Call("and_kleene", {std::move(left), ParseNot()});
    }
    return left;
  }

  cp::Expression ParseNot() {
    if (AcceptKeyword("not")) {
      return Call("invert", {ParseNot()});
    }
    return ParsePredicate();
  }

  static cp::Expression Negate(bool negated, cp::Expression expr) {
    return negated ? Call("invert", {std::move(expr)}) : expr;
  }

  cp::Expression ParsePredicate() {
    auto left = ParseSum();

    static const std::pair<const char*, const char*> kComparisons[] = {
        {"=", "equal"},       {"<>", "not_equal"}, {"!=", "not_equal"},    {"<", "less"},
        {"<=", "less_equal"}, {">", "greater"},    {">=", "greater_equal"}};
    for (const auto& [symbol, function] : kComparisons) {
      if (AcceptSymbol(symbol)) {
        return Call(function, {std::move(left), ParseSum()});
      }
    }

    if (AcceptKeyword("is")) {
      const bool negated = AcceptKeyword("not");
      ExpectKeyword("null");
      return Call(negated ? "is_valid" : "is_null", {std::move(left)});
    }

    bool negated = false;
    if (IsKeyword(Peek(), "not") && (IsKeyword(Peek(1), "between") || IsKeyword(Peek(1), "in") ||
                                     IsKeyword(Peek(1), "like") || IsKeyword(Peek(1), "ilike"))) {
      Advance();
      negated = true;
    }

    if (AcceptKeyword("between")) {
      auto low = ParseSum();
      ExpectKeyword("and");
      auto high = ParseSum();
      auto range = Call("and_kleene", {Call("greater_equal", {left, std::move(low)}),
                                       Call("less_equal", {left, std::move(high)})});
      return Negate(negated, std::move(range));
    }
    if (IsKeyword(Peek(), "in")) {
      const Token& in = Advance();
      return Negate(negated, ParseInList(std::move(left), in));
    }
    if (IsKeyword(Peek(), "like") || IsKeyword(Peek(), "ilike")) {
      const bool ignore_case = IsKeyword(Advance(), "ilike");
      const Token& pattern = Peek();
      if (pattern.kind != TokenKind::kString) {
        Fail(pattern, "LIKE needs a string pattern, got " + Describe(pattern));
      }
      Advance();
      return Negate(negated, MakeLike(std::move(left), pattern.text, ignore_case));
    }
    return left;
  }

  // 'abc%' -> starts_with, '%abc' -> ends_with, '%abc%' -> match_substring,
  // no wildcard -> equality (case-sensitive), anything else -> match_like.
  static cp::Expression MakeLike(cp::Expression value, const std::string& pattern,
                                 bool ignore_case) {
    const bool has_special = pattern.find_first_of("_\\") != std::string::npos;
    const size_t percents = static_cast<size_t>(std::count(pattern.begin(), pattern.end(), '%'));
    auto options = [&](std::string text) {
      return std::make_shared<cp::MatchSubstringOptions>(std::move(text), ignore_case);
    };
    if (!has_special && pattern.size() > 1) {
      const bool leading = pattern.front() == '%';
      const bool trailing = pattern.back() == '%';
      if (percents == 0 && !ignore_case) {
        return Call("equal", {std::move(value), cp::literal(pattern)});
      }
      if (percents == 1 && trailing) {
        return Call("starts_with", {std::move(value)},
                    options(pattern.substr(0, pattern.size() - 1)));
      }
      if (percents == 1 && leading) {
        return Call("ends_with", {std::move(value)}, options(pattern.substr(1)));
      }
      if (percents == 2 && leading && trailing && pattern.size() > 2) {
        return Call("match_substring", {std::move(value)},
                    options(pattern.substr(1, pattern.size() - 2)));
      }
    }
    return Call("match_like", {std::move(value)}, options(pattern));
  }

  cp::Expression ParseInList(cp::Expression value, const Token& in_token) {
    ExpectSymbol("(");
    std::vector<std::shared_ptr<arrow::Scalar>> scalars;
    std::vector<size_t> positions;
    do {
      const Token& start = Peek();
      auto item = ParseSum();
      const arrow::Datum* datum = item.literal();
      if (datum == nullptr || !datum->is_scalar()) {
        Fail(start, "IN list entries must be literals");
      }
      scalars.push_back(datum->scalar());
      positions.push_back(start.pos);
    } while (AcceptSymbol(","));
    ExpectSymbol(")");

    // One type for the value set: integers widen to double when mixed with
    // floats; NULLs fit any type.
    std::shared_ptr<arrow::DataType> type;
    bool any_double = false;
    for (const auto& scalar : scalars) {
      if (scalar->type->id() == arrow::Type::DOUBLE) {
        any_double = true;
      }
    }
    for (size_t i = 0; i < scalars.size(); ++i) {
      auto item_type = scalars[i]->type;
      if (item_type->id() == arrow::Type::NA) {
        continue;
      }
      if (any_double && item_type->id() == arrow::Type::INT64) {
        item_type = arrow::float64();
      }
      if (!type) {
        type = item_type;
      } else if (!type->Equals(*item_type)) {
        throw ParseError("at position " + std::to_string(positions[i] + 1) + ": IN list mixes " +
                         type->ToString() + " and " + item_type->ToString() + " values");
      }
    }
    if (!type) {
      Fail(in_token, "IN list needs at least one non-NULL value");
    }

    std::unique_ptr<arrow::ArrayBuilder> builder;
    auto status = arrow::MakeBuilder(arrow::default_memory_pool(), type, &builder);
    for (auto scalar : scalars) {
      if (status.ok() && scalar->type->id() == arrow::Type::INT64 && any_double) {
        scalar = std::make_shared<arrow::DoubleScalar>(
            static_cast<double>(static_cast<const arrow::Int64Scalar&>(*scalar).value));
      }
      if (status.ok()) {
        status = scalar->is_valid ? builder->AppendScalar(*scalar) : builder->AppendNull();
      }
    }
    std::shared_ptr<arrow::Array> value_set;
    if (status.ok()) {
      status = builder->Finish(&value_set);
    }
    if (!status.ok()) {  // not expected for the literal types the parser makes
      Fail(in_token, "cannot build IN list: " + status.ToString());
    }
    return Call("is_in", {std::move(value)},
                std::make_shared<cp::SetLookupOptions>(
                    value_set, cp::SetLookupOptions::NullMatchingBehavior::EMIT_NULL));
  }

  cp::Expression ParseSum() {
    auto left = ParseProduct();
    while (true) {
      if (AcceptSymbol("+")) {
        left = Call("add", {std::move(left), ParseProduct()});
      } else if (AcceptSymbol("-")) {
        left = Call("subtract", {std::move(left), ParseProduct()});
      } else {
        return left;
      }
    }
  }

  cp::Expression ParseProduct() {
    auto left = ParseUnary();
    while (true) {
      if (AcceptSymbol("*")) {
        left = Call("multiply", {std::move(left), ParseUnary()});
      } else if (AcceptSymbol("/")) {
        left = Call("divide", {std::move(left), ParseUnary()});
      } else {
        return left;
      }
    }
  }

  cp::Expression ParseUnary() {
    if (AcceptSymbol("-")) {
      const Token& next = Peek();
      if (next.kind == TokenKind::kInteger || next.kind == TokenKind::kFloat) {
        Advance();
        return NumberLiteral(next, /*negative=*/true);
      }
      return Call("negate", {ParseUnary()});
    }
    if (AcceptSymbol("+")) {
      return ParseUnary();
    }
    return ParsePrimary();
  }

  static cp::Expression NumberLiteral(const Token& token, bool negative) {
    const std::string text = (negative ? "-" : "") + token.text;
    if (token.kind == TokenKind::kInteger) {
      int64_t value = 0;
      auto [ptr, ec] = std::from_chars(text.data(), text.data() + text.size(), value);
      if (ec != std::errc() || ptr != text.data() + text.size()) {
        Fail(token, "integer literal " + text + " does not fit in int64");
      }
      return cp::literal(value);
    }
    errno = 0;
    char* end = nullptr;
    const double value = std::strtod(text.c_str(), &end);
    if (errno == ERANGE || end != text.c_str() + text.size()) {
      Fail(token, "float literal " + text + " is out of range");
    }
    return cp::literal(value);
  }

  cp::Expression ParsePrimary() {
    const Token& token = Peek();
    switch (token.kind) {
      case TokenKind::kInteger:
      case TokenKind::kFloat:
        Advance();
        return NumberLiteral(token, /*negative=*/false);
      case TokenKind::kString:
        Advance();
        return cp::literal(token.text);
      case TokenKind::kQuotedIdent:
        Advance();
        return Column(token.text);
      case TokenKind::kSymbol:
        if (AcceptSymbol("(")) {
          auto inner = ParseOr();
          ExpectSymbol(")");
          return inner;
        }
        Fail(token, "expected an expression, got " + Describe(token));
      case TokenKind::kEnd:
        Fail(token, "unexpected end of expression");
      case TokenKind::kIdent:
        break;
    }

    const std::string lower = Lower(token.text);
    if (lower == "date" && Peek(1).kind == TokenKind::kString) {
      Advance();
      const Token& text = Advance();
      return cp::literal(std::make_shared<arrow::Date32Scalar>(ParseDate32(text.text, text.pos)));
    }
    if (lower == "true" || lower == "false") {
      Advance();
      return cp::literal(lower == "true");
    }
    if (lower == "null") {
      Advance();
      return cp::literal(arrow::MakeNullScalar(arrow::null()));
    }
    if (lower == "case") {
      Advance();
      return ParseCase();
    }
    if (lower == "cast") {
      Advance();
      ExpectSymbol("(");
      auto value = ParseOr();
      ExpectKeyword("as");
      auto type = ParseType();
      ExpectSymbol(")");
      return Call("cast", {std::move(value)},
                  std::make_shared<cp::CastOptions>(cp::CastOptions::Safe(std::move(type))));
    }
    if (IsSymbol(Peek(1), "(")) {
      return ParseFunctionCall();
    }
    if (IsReserved(lower)) {
      Fail(token, "unexpected keyword " + Describe(token) +
                      " (quote a column of that name with double quotes)");
    }
    Advance();
    return Column(token.text);
  }

  cp::Expression Column(const std::string& name) const {
    if (bindings_ != nullptr) {
      auto it = bindings_->find(name);
      if (it != bindings_->end()) {
        return it->second;
      }
    }
    return cp::field_ref(name);
  }

  cp::Expression ParseCase() {
    std::optional<cp::Expression> operand;
    if (!IsKeyword(Peek(), "when") && !IsKeyword(Peek(), "else") && !IsKeyword(Peek(), "end")) {
      operand = ParseOr();
    }
    std::vector<cp::Expression> conditions;
    std::vector<cp::Expression> values;
    while (AcceptKeyword("when")) {
      auto condition = ParseOr();
      if (operand) {
        condition = Call("equal", {*operand, std::move(condition)});
      }
      conditions.push_back(std::move(condition));
      ExpectKeyword("then");
      values.push_back(ParseOr());
    }
    if (conditions.empty()) {
      Fail(Peek(), "CASE needs at least one WHEN, got " + Describe(Peek()));
    }
    if (AcceptKeyword("else")) {
      values.push_back(ParseOr());
    }
    ExpectKeyword("end");

    std::vector<std::string> names;
    for (size_t i = 0; i < conditions.size(); ++i) {
      names.push_back("c" + std::to_string(i));
    }
    std::vector<cp::Expression> args;
    args.push_back(Call("make_struct", std::move(conditions),
                        std::make_shared<cp::MakeStructOptions>(std::move(names))));
    for (auto& value : values) {
      args.push_back(std::move(value));
    }
    return Call("case_when", std::move(args));
  }

  std::shared_ptr<arrow::DataType> ParseType() {
    const Token& token = Peek();
    if (token.kind != TokenKind::kIdent) {
      Fail(token, "expected a type name, got " + Describe(token));
    }
    Advance();
    const std::string name = Lower(token.text);
    if (name == "decimal" || name == "numeric") {
      ExpectSymbol("(");
      const int32_t precision = SmallInteger();
      int32_t scale = 0;
      if (AcceptSymbol(",")) {
        scale = SmallInteger();
      }
      ExpectSymbol(")");
      if (precision < 1 || precision > 76 || scale > precision) {
        Fail(token,
             "invalid decimal(" + std::to_string(precision) + ", " + std::to_string(scale) + ")");
      }
      return precision <= 38 ? arrow::decimal128(precision, scale)
                             : arrow::decimal256(precision, scale);
    }
    const std::pair<const char*, std::shared_ptr<arrow::DataType>> kTypes[] = {
        {"boolean", arrow::boolean()}, {"bool", arrow::boolean()},    {"tinyint", arrow::int8()},
        {"int8", arrow::int8()},       {"smallint", arrow::int16()},  {"int16", arrow::int16()},
        {"int", arrow::int32()},       {"integer", arrow::int32()},   {"int32", arrow::int32()},
        {"bigint", arrow::int64()},    {"int64", arrow::int64()},     {"uint8", arrow::uint8()},
        {"uint16", arrow::uint16()},   {"uint32", arrow::uint32()},   {"uint64", arrow::uint64()},
        {"real", arrow::float32()},    {"float", arrow::float32()},   {"float32", arrow::float32()},
        {"double", arrow::float64()},  {"float64", arrow::float64()}, {"varchar", arrow::utf8()},
        {"string", arrow::utf8()},     {"text", arrow::utf8()},       {"utf8", arrow::utf8()},
        {"date", arrow::date32()},     {"date32", arrow::date32()}};
    for (const auto& [type_name, type] : kTypes) {
      if (name == type_name) {
        return type;
      }
    }
    if (name == "timestamp") {
      return arrow::timestamp(arrow::TimeUnit::MICRO);
    }
    Fail(token, "unknown type " + Describe(token));
  }

  int32_t SmallInteger() {
    const Token& token = Peek();
    if (token.kind != TokenKind::kInteger || token.text.size() > 3) {
      Fail(token, "expected a small integer, got " + Describe(token));
    }
    Advance();
    return std::stoi(token.text);
  }

  cp::Expression ParseFunctionCall() {
    const Token& name_token = Advance();
    std::string name = Lower(name_token.text);
    static const std::pair<const char*, const char*> kAliases[] = {
        {"lower", "utf8_lower"},
        {"upper", "utf8_upper"},
        {"length", "utf8_length"},
        {"char_length", "utf8_length"},
        {"trim", "utf8_trim_whitespace"}};
    for (const auto& [alias, function] : kAliases) {
      if (name == alias) {
        name = function;
      }
    }
    ExpectSymbol("(");
    std::vector<cp::Expression> args;
    if (!AcceptSymbol(")")) {
      do {
        args.push_back(ParseOr());
      } while (AcceptSymbol(","));
      ExpectSymbol(")");
    }

    auto function = cp::GetFunctionRegistry()->GetFunction(name);
    if (!function.ok()) {
      Fail(name_token, "unknown function '" + name_token.text + "'");
    }
    const auto kind = (*function)->kind();
    if (kind != cp::Function::SCALAR) {
      Fail(name_token,
           "'" + name + "' is not a scalar function" +
               (kind == cp::Function::SCALAR_AGGREGATE || kind == cp::Function::HASH_AGGREGATE
                    ? " (aggregate functions belong in an aggregate step)"
                    : ""));
    }
    const auto& arity = (*function)->arity();
    const int count = static_cast<int>(args.size());
    if (arity.is_varargs ? count < arity.num_args : count != arity.num_args) {
      Fail(name_token, "'" + name + "' takes " + (arity.is_varargs ? "at least " : "") +
                           std::to_string(arity.num_args) + " argument(s), got " +
                           std::to_string(count));
    }
    return Call(std::move(name), std::move(args));
  }

  std::vector<Token> tokens_;
  size_t index_ = 0;
  const ExpressionBindings* bindings_;
};

// A decimal literal of `type` (decimal128/256) for an integer, or of the
// same scale with just enough precision; nullptr if it does not fit.
template <typename DecimalValue, typename DecimalScalar>
std::shared_ptr<arrow::Scalar> IntegerAsDecimal(int64_t value,
                                                const std::shared_ptr<arrow::DataType>& type,
                                                int32_t max_precision) {
  const auto& decimal = static_cast<const arrow::DecimalType&>(*type);
  auto rescaled = DecimalValue(value).Rescale(0, decimal.scale());
  if (!rescaled.ok()) {
    return nullptr;
  }
  if (rescaled->FitsInPrecision(decimal.precision())) {
    return std::make_shared<DecimalScalar>(*rescaled, type);
  }
  int32_t digits = 1;
  for (int64_t rest = value / 10; rest != 0; rest /= 10) {
    ++digits;
  }
  const int32_t precision = digits + decimal.scale();
  if (precision > max_precision) {
    return nullptr;
  }
  auto widened = DecimalScalar::TypeClass::Make(precision, decimal.scale());
  if (!widened.ok()) {
    return nullptr;
  }
  return std::make_shared<DecimalScalar>(*rescaled, *widened);
}

inline std::shared_ptr<arrow::Scalar> IntegerAsDecimal(
    int64_t value, const std::shared_ptr<arrow::DataType>& type) {
  if (type->id() == arrow::Type::DECIMAL128) {
    return IntegerAsDecimal<arrow::Decimal128, arrow::Decimal128Scalar>(value, type, 38);
  }
  if (type->id() == arrow::Type::DECIMAL256) {
    return IntegerAsDecimal<arrow::Decimal256, arrow::Decimal256Scalar>(value, type, 76);
  }
  return nullptr;
}

// An IN list of integers/doubles as a decimal128 value set of the input's
// type. Entries no value of that type can equal are dropped.
inline std::shared_ptr<arrow::Array> DecimalValueSet(const arrow::Array& values,
                                                     const std::shared_ptr<arrow::DataType>& type) {
  const auto& decimal = static_cast<const arrow::Decimal128Type&>(*type);
  arrow::Decimal128Builder builder(type);
  for (int64_t i = 0; i < values.length(); ++i) {
    if (values.IsNull(i)) {
      continue;
    }
    arrow::Result<arrow::Decimal128> converted = arrow::Status::Invalid("unsupported");
    if (values.type_id() == arrow::Type::INT64) {
      converted = arrow::Decimal128(static_cast<const arrow::Int64Array&>(values).Value(i))
                      .Rescale(0, decimal.scale());
    } else if (values.type_id() == arrow::Type::DOUBLE) {
      const double value = static_cast<const arrow::DoubleArray&>(values).Value(i);
      converted = arrow::Decimal128::FromReal(value, decimal.precision(), decimal.scale());
      if (converted.ok() && converted->ToDouble(decimal.scale()) != value) {
        continue;  // e.g. 1.555 cannot equal a decimal(10, 2)
      }
    } else {
      return nullptr;
    }
    if (!converted.ok() || !converted->FitsInPrecision(decimal.precision())) {
      continue;
    }
    if (!builder.Append(*converted).ok()) {
      return nullptr;
    }
  }
  std::shared_ptr<arrow::Array> out;
  return builder.Finish(&out).ok() ? out : nullptr;
}

}  // namespace detail

/// Arrow cannot mix an int64 with a decimal operand: it casts the integer to
/// decimal(19, 0) and then finds the result precision too small ("Precision is
/// not great enough for the result"). Once the input schema is known, this
/// turns integer literals next to a decimal operand into decimal literals of
/// that operand's type (or the same scale), and an IN list of numbers tested
/// against a decimal into a decimal value set. Anything that does not bind is
/// left alone, for Acero to report.
inline cp::Expression AdaptLiteralsToDecimals(const cp::Expression& expr,
                                              const arrow::Schema& schema) {
  const cp::Expression::Call* call = expr.call();
  if (call == nullptr) {
    return expr;
  }
  std::vector<cp::Expression> args;
  args.reserve(call->arguments.size());
  for (const auto& arg : call->arguments) {
    args.push_back(AdaptLiteralsToDecimals(arg, schema));
  }

  std::shared_ptr<arrow::DataType> decimal_type;
  for (const auto& arg : args) {
    if (arg.literal() != nullptr) {
      continue;
    }
    auto bound = arg.Bind(schema);
    if (bound.ok() && arrow::is_decimal(bound->type()->id())) {
      decimal_type = bound->type()->GetSharedPtr();
      break;
    }
  }
  if (!decimal_type) {
    return cp::call(call->function_name, std::move(args), call->options);
  }

  for (auto& arg : args) {
    const arrow::Datum* datum = arg.literal();
    if (datum == nullptr || !datum->is_scalar() || !datum->scalar()->is_valid ||
        datum->type()->id() != arrow::Type::INT64) {
      continue;
    }
    const auto value = static_cast<const arrow::Int64Scalar&>(*datum->scalar()).value;
    if (auto scalar = detail::IntegerAsDecimal(value, decimal_type)) {
      arg = cp::literal(std::move(scalar));
    }
  }

  auto options = call->options;
  if (call->function_name == "is_in" && decimal_type->id() == arrow::Type::DECIMAL128) {
    const auto& lookup = static_cast<const cp::SetLookupOptions&>(*options);
    if (lookup.value_set.is_array()) {
      if (auto value_set = detail::DecimalValueSet(*lookup.value_set.make_array(), decimal_type)) {
        options =
            std::make_shared<cp::SetLookupOptions>(value_set, lookup.GetNullMatchingBehavior());
      }
    }
  }
  return cp::call(call->function_name, std::move(args), std::move(options));
}

/// Parses `text` into an Arrow expression (unbound: column types are only
/// known when it runs). Errors are Status::Invalid with the position.
inline arrow::Result<cp::Expression> ParseExpression(std::string_view text,
                                                     const ExpressionBindings* bindings = nullptr) {
  try {
    return detail::Parser(text, bindings).ParseAll();
  } catch (const detail::ParseError& error) {
    return arrow::Status::Invalid("expression '", text, "' ", error.what());
  }
}

}  // namespace flowpipe_acero
