#include <google/protobuf/struct.pb.h>
#include <hiredis/hiredis.h>

#include <chrono>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "redis_client.h"
#include "redis_stream_source.pb.h"

using namespace flowpipe;

using RedisStreamSourceConfig =
    flowpipe::v1::stages::redis::stream::source::v1::RedisStreamSourceConfig;

namespace {
constexpr int kDefaultBlockTimeoutMs = 1000;
// Socket read timeout on top of the XREAD BLOCK time, so the server's empty
// reply always arrives before the client gives up on the read.
constexpr int kReadTimeoutMarginMs = 2000;

int BlockTimeoutMs(const RedisStreamSourceConfig& config) {
  return config.block_timeout_ms() > 0 ? config.block_timeout_ms() : kDefaultBlockTimeoutMs;
}

struct StreamMessage {
  std::string id;
  std::string payload;
};

// Parses the first entry of an XREAD reply. message.id is set whenever an
// entry was found, so the caller can move past entries without the field;
// returns true only when the payload field was found.
bool ExtractStreamMessage(const redisReply* reply, const std::string& field_name,
                          StreamMessage& message) {
  if (reply->type != REDIS_REPLY_ARRAY || reply->elements == 0) {
    return false;
  }

  const redisReply* stream_entry = reply->element[0];
  if (!stream_entry || stream_entry->type != REDIS_REPLY_ARRAY || stream_entry->elements < 2) {
    return false;
  }

  const redisReply* entries = stream_entry->element[1];
  if (!entries || entries->type != REDIS_REPLY_ARRAY || entries->elements == 0) {
    return false;
  }

  const redisReply* entry = entries->element[0];
  if (!entry || entry->type != REDIS_REPLY_ARRAY || entry->elements < 2) {
    return false;
  }

  const redisReply* id_reply = entry->element[0];
  const redisReply* fields = entry->element[1];
  if (!id_reply || id_reply->type != REDIS_REPLY_STRING || !fields ||
      fields->type != REDIS_REPLY_ARRAY || fields->elements < 2) {
    return false;
  }

  message.id.assign(id_reply->str, id_reply->len);

  for (size_t i = 0; i + 1 < fields->elements; i += 2) {
    const redisReply* field = fields->element[i];
    const redisReply* value = fields->element[i + 1];
    if (!field || !value || field->type != REDIS_REPLY_STRING ||
        value->type != REDIS_REPLY_STRING) {
      continue;
    }

    const std::string current_field(field->str, field->len);
    if (!field_name.empty() && current_field != field_name) {
      continue;
    }

    message.payload.assign(value->str, value->len);
    return true;
  }

  return false;
}

redisReply* ExecuteXRead(redisContext* context, const RedisStreamSourceConfig& config,
                         const std::string& last_id) {
  std::vector<std::string> args;
  args.emplace_back("XREAD");

  // Always block: without BLOCK an idle stream turns produce() into a busy
  // loop of empty XREADs.
  args.emplace_back("BLOCK");
  args.emplace_back(std::to_string(BlockTimeoutMs(config)));

  if (config.count() > 0) {
    args.emplace_back("COUNT");
    args.emplace_back(std::to_string(config.count()));
  }

  args.emplace_back("STREAMS");
  args.emplace_back(config.stream());
  args.emplace_back(last_id);

  std::vector<const char*> argv;
  std::vector<size_t> argvlen;
  argv.reserve(args.size());
  argvlen.reserve(args.size());

  for (const auto& arg : args) {
    argv.push_back(arg.c_str());
    argvlen.push_back(arg.size());
  }

  return static_cast<redisReply*>(
      redisCommandArgv(context, static_cast<int>(argv.size()), argv.data(), argvlen.data()));
}
}  // namespace

// ============================================================
// RedisStreamSource
// ============================================================
class RedisStreamSource final : public ISourceStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "redis_stream_source";
  }

  RedisStreamSource() {
    FP_LOG_INFO("redis_stream_source constructed");
  }

  ~RedisStreamSource() override {
    ShutdownConnection();
    FP_LOG_INFO("redis_stream_source destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    RedisStreamSourceConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<RedisStreamSourceConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("redis_stream_source invalid config: " + error);
      return false;
    }

    if (cfg.stream().empty()) {
      FP_LOG_ERROR("redis_stream_source requires stream");
      return false;
    }

    config_ = std::move(cfg);
    last_id_ = config_.start_id().empty() ? "$" : config_.start_id();

    if (!InitializeConnection() || !ResolveStartId()) {
      return false;
    }

    FP_LOG_INFO("redis_stream_source configured");
    return true;
  }

  // ------------------------------------------------------------
  // ISourceStage
  // ------------------------------------------------------------
  bool produce(StageContext& ctx, Payload& payload) override {
    if (config_.stream().empty()) {
      throw std::runtime_error("redis_stream_source not configured");
    }

    // An empty XREAD (block timeout) is not end-of-stream, and a lost
    // connection is retried: only a stop request ends the stream.
    while (!ctx.stop.stop_requested()) {
      if (!context_ && !InitializeConnection()) {
        WaitBeforeRetry(ctx);
        continue;
      }

      redisReply* reply = ExecuteXRead(context_, config_, last_id_);
      if (!reply) {
        FP_LOG_WARN("redis_stream_source connection lost: " + std::string(context_->errstr));
        ShutdownConnection();
        continue;
      }

      if (reply->type == REDIS_REPLY_ERROR) {
        const std::string message(reply->str, reply->len);
        freeReplyObject(reply);
        throw std::runtime_error("redis_stream_source XREAD failed: " + message);
      }

      StreamMessage message;
      const bool has_message = ExtractStreamMessage(reply, config_.field_name(), message);
      freeReplyObject(reply);

      if (!message.id.empty()) {
        // Advance even past entries without the requested field, or the
        // same entry would be read forever.
        last_id_ = message.id;
      }

      if (has_message) {
        auto buffer = AllocatePayloadBuffer(message.payload.size());
        std::memcpy(buffer.get(), message.payload.data(), message.payload.size());
        payload = Payload(std::move(buffer), message.payload.size());
        return true;
      }
    }

    FP_LOG_DEBUG("redis_stream_source stop requested, exiting");
    return false;
  }

 private:
  bool InitializeConnection() {
    ShutdownConnection();

    flowpipe::v1::stages::util::RedisConnectionConfig options;
    options.host = config_.host();
    options.port = static_cast<int>(config_.port());
    options.username = config_.username();
    options.password = config_.password();
    options.database = static_cast<int>(config_.database());

    context_ = flowpipe::v1::stages::util::ConnectRedis(options, "redis_stream_source");
    if (!context_) {
      return false;
    }

    flowpipe::v1::stages::util::ApplyRedisTimeout(context_,
                                                  BlockTimeoutMs(config_) + kReadTimeoutMarginMs);

    return true;
  }

  // "$" means "entries added after now". Re-sending "$" with every XREAD
  // would skip whatever arrived between two calls, so resolve it once to the
  // stream's current last ID ("0-0" for an empty or missing stream).
  bool ResolveStartId() {
    if (last_id_ != "$") {
      return true;
    }
    redisReply* reply = static_cast<redisReply*>(
        redisCommand(context_, "XREVRANGE %s + - COUNT 1", config_.stream().c_str()));
    if (!reply || reply->type != REDIS_REPLY_ARRAY) {
      FP_LOG_ERROR("redis_stream_source failed to resolve start id" +
                   std::string(reply && reply->str ? std::string(": ") + reply->str : ""));
      freeReplyObject(reply);
      return false;
    }
    last_id_ = "0-0";
    if (reply->elements > 0 && reply->element[0]->type == REDIS_REPLY_ARRAY &&
        reply->element[0]->elements > 0) {
      const redisReply* id = reply->element[0]->element[0];
      last_id_.assign(id->str, id->len);
    }
    freeReplyObject(reply);
    return true;
  }

  void WaitBeforeRetry(StageContext& ctx) const {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(BlockTimeoutMs(config_));
    while (!ctx.stop.stop_requested() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
  }

  void ShutdownConnection() {
    flowpipe::v1::stages::util::CloseRedis(context_);
  }

  RedisStreamSourceConfig config_{};
  redisContext* context_{nullptr};
  std::string last_id_;
};

// ============================================================
// Plugin entry points
// ============================================================
// Lets the runtime check that this plugin was built against compatible headers.
FLOWPIPE_DECLARE_STAGE_ABI();

extern "C" {

FLOWPIPE_PLUGIN_API
IStage* flowpipe_create_stage() {
  FP_LOG_INFO("creating redis_stream_source stage");
  return new RedisStreamSource();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying redis_stream_source stage");
  delete stage;
}

}  // extern "C"
