#include <google/protobuf/struct.pb.h>
#include <hiredis/hiredis.h>

#include <stdexcept>
#include <string>
#include <vector>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "redis_client.h"
#include "redis_stream_sink.pb.h"

using namespace flowpipe;

using RedisStreamSinkConfig = flowpipe::v1::stages::redis::stream::sink::v1::RedisStreamSinkConfig;

namespace {
constexpr int kDefaultCommandTimeoutMs = 5000;

redisReply* ExecuteXAdd(redisContext* context, const RedisStreamSinkConfig& config,
                        const Payload& payload) {
  std::vector<std::string> args;
  args.emplace_back("XADD");
  args.emplace_back(config.stream());

  if (config.maxlen() > 0) {
    args.emplace_back("MAXLEN");
    args.emplace_back(config.maxlen_approx() ? "~" : "=");
    args.emplace_back(std::to_string(config.maxlen()));
  }

  const std::string id = config.id().empty() ? "*" : config.id();
  args.emplace_back(id);

  const std::string field_name = config.field_name().empty() ? "data" : config.field_name();
  args.emplace_back(field_name);

  std::vector<const char*> argv;
  std::vector<size_t> argvlen;
  argv.reserve(args.size() + 1);
  argvlen.reserve(args.size() + 1);

  for (const auto& arg : args) {
    argv.push_back(arg.c_str());
    argvlen.push_back(arg.size());
  }

  argv.push_back(reinterpret_cast<const char*>(payload.data()));
  argvlen.push_back(payload.size);

  return static_cast<redisReply*>(
      redisCommandArgv(context, static_cast<int>(argv.size()), argv.data(), argvlen.data()));
}
}  // namespace

// ============================================================
// RedisStreamSink
// ============================================================
class RedisStreamSink final : public ISinkStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "redis_stream_sink";
  }

  RedisStreamSink() {
    FP_LOG_INFO("redis_stream_sink constructed");
  }

  ~RedisStreamSink() override {
    ShutdownConnection();
    FP_LOG_INFO("redis_stream_sink destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    RedisStreamSinkConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<RedisStreamSinkConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("redis_stream_sink invalid config: " + error);
      return false;
    }

    if (cfg.stream().empty()) {
      FP_LOG_ERROR("redis_stream_sink requires stream");
      return false;
    }

    config_ = std::move(cfg);

    if (!InitializeConnection()) {
      return false;
    }

    FP_LOG_INFO("redis_stream_sink configured");
    return true;
  }

  // ------------------------------------------------------------
  // ISinkStage
  // ------------------------------------------------------------
  void consume(StageContext& ctx, const Payload& payload) override {
    if (ctx.stop.stop_requested()) {
      FP_LOG_DEBUG("redis_stream_sink stop requested, skipping payload");
      return;
    }

    if (payload.empty()) {
      FP_LOG_DEBUG("redis_stream_sink received empty payload");
      return;
    }

    if (config_.stream().empty()) {
      throw std::runtime_error("redis_stream_sink not configured");
    }

    // A null reply means the connection is gone (server restart, idle
    // timeout, command timeout). Reconnect and retry once; if that fails
    // too, or Redis answers with an error, the payload cannot be written:
    // throw rather than drop it.
    redisReply* reply = context_ ? Send(payload) : nullptr;
    if (!reply) {
      FP_LOG_WARN("redis_stream_sink connection lost, reconnecting" +
                  std::string(context_ ? ": " + std::string(context_->errstr) : ""));
      if (!InitializeConnection()) {
        throw std::runtime_error("redis_stream_sink reconnect failed");
      }
      reply = Send(payload);
      if (!reply) {
        throw std::runtime_error("redis_stream_sink XADD failed: " + std::string(context_->errstr));
      }
    }

    if (reply->type == REDIS_REPLY_ERROR) {
      const std::string message(reply->str, reply->len);
      freeReplyObject(reply);
      throw std::runtime_error("redis_stream_sink XADD error: " + message);
    }
    freeReplyObject(reply);
  }

 private:
  redisReply* Send(const Payload& payload) {
    return ExecuteXAdd(context_, config_, payload);
  }

  bool InitializeConnection() {
    ShutdownConnection();

    flowpipe::v1::stages::util::RedisConnectionConfig options;
    options.host = config_.host();
    options.port = static_cast<int>(config_.port());
    options.username = config_.username();
    options.password = config_.password();
    options.database = static_cast<int>(config_.database());

    context_ = flowpipe::v1::stages::util::ConnectRedis(options, "redis_stream_sink");
    if (!context_) {
      return false;
    }

    // Without a timeout a stalled server blocks consume() forever.
    flowpipe::v1::stages::util::ApplyRedisTimeout(context_, config_.command_timeout_ms() > 0
                                                                ? config_.command_timeout_ms()
                                                                : kDefaultCommandTimeoutMs);

    return true;
  }

  void ShutdownConnection() {
    flowpipe::v1::stages::util::CloseRedis(context_);
  }

  RedisStreamSinkConfig config_{};
  redisContext* context_{nullptr};
};

// ============================================================
// Plugin entry points
// ============================================================
// Lets the runtime check that this plugin was built against compatible headers.
FLOWPIPE_DECLARE_STAGE_ABI();

extern "C" {

FLOWPIPE_PLUGIN_API
IStage* flowpipe_create_stage() {
  FP_LOG_INFO("creating redis_stream_sink stage");
  return new RedisStreamSink();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying redis_stream_sink stage");
  delete stage;
}

}  // extern "C"
