#include <google/protobuf/struct.pb.h>
#include <hiredis/hiredis.h>
#include <poll.h>

#include <cerrno>
#include <chrono>
#include <cstring>
#include <stdexcept>
#include <string>
#include <thread>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "redis_client.h"
#include "redis_pubsub_source.pb.h"

using namespace flowpipe;

using RedisPubSubSourceConfig =
    flowpipe::v1::stages::redis::pubsub::source::v1::RedisPubSubSourceConfig;

namespace {
constexpr int kCommandTimeoutMs = 5000;
}  // namespace

// ============================================================
// RedisPubSubSource
// ============================================================
class RedisPubSubSource final : public ISourceStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "redis_pubsub_source";
  }

  RedisPubSubSource() {
    FP_LOG_INFO("redis_pubsub_source constructed");
  }

  ~RedisPubSubSource() override {
    ShutdownConnection();
    FP_LOG_INFO("redis_pubsub_source destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    RedisPubSubSourceConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<RedisPubSubSourceConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("redis_pubsub_source invalid config: " + error);
      return false;
    }

    if (cfg.channel().empty()) {
      FP_LOG_ERROR("redis_pubsub_source requires channel");
      return false;
    }

    config_ = std::move(cfg);

    if (!InitializeConnection()) {
      return false;
    }

    FP_LOG_INFO("redis_pubsub_source configured");
    return true;
  }

  // ------------------------------------------------------------
  // ISourceStage
  // ------------------------------------------------------------
  bool produce(StageContext& ctx, Payload& payload) override {
    if (config_.channel().empty()) {
      throw std::runtime_error("redis_pubsub_source not configured");
    }

    // Wait on the socket rather than a hiredis read timeout: a timed-out
    // hiredis read leaves the context in an error state, so every idle poll
    // used to end the stream. Idle polls and lost connections now keep the
    // source running (reconnecting and resubscribing) until a stop request.
    while (!ctx.stop.stop_requested()) {
      if (!context_ && !InitializeConnection()) {
        WaitBeforeRetry(ctx);
        continue;
      }

      void* reply_ptr = nullptr;
      if (redisGetReplyFromReader(context_, &reply_ptr) != REDIS_OK) {
        FP_LOG_WARN("redis_pubsub_source protocol error: " + std::string(context_->errstr));
        ShutdownConnection();
        continue;
      }

      if (!reply_ptr) {
        pollfd poll_fd{};
        poll_fd.fd = context_->fd;
        poll_fd.events = POLLIN;
        const int poll_result = poll(&poll_fd, 1, PollTimeoutMs());
        if (poll_result < 0 && errno != EINTR) {
          throw std::runtime_error(std::string("redis_pubsub_source poll failed: ") +
                                   strerror(errno));
        }
        if (poll_result > 0 && redisBufferRead(context_) != REDIS_OK) {
          FP_LOG_WARN("redis_pubsub_source connection lost: " + std::string(context_->errstr));
          ShutdownConnection();
        }
        continue;
      }

      redisReply* reply = static_cast<redisReply*>(reply_ptr);
      const bool produced = ExtractMessage(reply, payload);
      freeReplyObject(reply);
      if (produced) {
        return true;
      }
    }

    FP_LOG_DEBUG("redis_pubsub_source stop requested, exiting");
    return false;
  }

 private:
  int PollTimeoutMs() const {
    return config_.poll_timeout_ms() > 0 ? config_.poll_timeout_ms() : 1000;
  }

  // Sleeps one poll interval before the next reconnect attempt, waking early
  // on a stop request.
  void WaitBeforeRetry(StageContext& ctx) const {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(PollTimeoutMs());
    while (!ctx.stop.stop_requested() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
  }

  // Returns true and fills payload for a "message" push; subscription
  // confirmations and other pushes are skipped.
  static bool ExtractMessage(const redisReply* reply, Payload& payload) {
    if (reply->type != REDIS_REPLY_ARRAY || reply->elements < 3 ||
        reply->element[0]->type != REDIS_REPLY_STRING ||
        std::string(reply->element[0]->str, reply->element[0]->len) != "message" ||
        reply->element[2]->type != REDIS_REPLY_STRING) {
      return false;
    }
    const redisReply* message = reply->element[2];
    auto buffer = AllocatePayloadBuffer(message->len);
    if (message->len > 0) {
      std::memcpy(buffer.get(), message->str, message->len);
    }
    payload = Payload(std::move(buffer), message->len);
    return true;
  }

  bool InitializeConnection() {
    ShutdownConnection();

    flowpipe::v1::stages::util::RedisConnectionConfig options;
    options.host = config_.host();
    options.port = static_cast<int>(config_.port());
    options.username = config_.username();
    options.password = config_.password();
    options.database = static_cast<int>(config_.database());

    context_ = flowpipe::v1::stages::util::ConnectRedis(options, "redis_pubsub_source");
    if (!context_) {
      return false;
    }

    // Bounds the SUBSCRIBE round trip; produce() waits on the socket with
    // poll() and never blocks in a hiredis read.
    flowpipe::v1::stages::util::ApplyRedisTimeout(context_, kCommandTimeoutMs);

    redisReply* reply =
        static_cast<redisReply*>(redisCommand(context_, "SUBSCRIBE %s", config_.channel().c_str()));
    // No reply (connection lost) or an error such as NOPERM.
    const bool ok = reply != nullptr && reply->type == REDIS_REPLY_ARRAY && reply->elements >= 3 &&
                    reply->element[0]->type == REDIS_REPLY_STRING &&
                    std::string(reply->element[0]->str, reply->element[0]->len) == "subscribe";
    freeReplyObject(reply);

    if (!ok) {
      FP_LOG_ERROR("redis_pubsub_source failed to subscribe to channel");
      ShutdownConnection();
      return false;
    }

    return true;
  }

  void ShutdownConnection() {
    flowpipe::v1::stages::util::CloseRedis(context_);
  }

  RedisPubSubSourceConfig config_{};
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
  FP_LOG_INFO("creating redis_pubsub_source stage");
  return new RedisPubSubSource();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying redis_pubsub_source stage");
  delete stage;
}

}  // extern "C"
