#include <google/protobuf/struct.pb.h>
#include <nats/nats.h>

#include <cstring>
#include <stdexcept>
#include <string>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "nats_source.pb.h"

using namespace flowpipe;

using NatsSourceConfig = flowpipe::v1::stages::nats::source::v1::NatsSourceConfig;

namespace {
constexpr int kDefaultPollTimeoutMs = 1000;
const char* kDefaultNatsUrl = "nats://127.0.0.1:4222";

std::string StatusToString(natsStatus status) {
  return std::string(natsStatus_GetText(status));
}
}  // namespace

// ============================================================
// NatsSource
// ============================================================
class NatsSource final : public ISourceStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "nats_source";
  }

  NatsSource() {
    FP_LOG_INFO("nats_source constructed");
  }

  ~NatsSource() override {
    ShutdownConnection();
    FP_LOG_INFO("nats_source destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    NatsSourceConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<NatsSourceConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("nats_source invalid config: " + error);
      return false;
    }

    if (cfg.subject().empty()) {
      FP_LOG_ERROR("nats_source requires subject");
      return false;
    }

    std::string url = cfg.url().empty() ? kDefaultNatsUrl : cfg.url();
    int poll_timeout_ms =
        cfg.poll_timeout_ms() > 0 ? static_cast<int>(cfg.poll_timeout_ms()) : kDefaultPollTimeoutMs;

    if (!InitializeConnection(url, cfg.subject(), cfg.queue_group())) {
      return false;
    }

    config_ = std::move(cfg);
    poll_timeout_ms_ = poll_timeout_ms;

    FP_LOG_INFO("nats_source configured");
    return true;
  }

  // ------------------------------------------------------------
  // ISourceStage
  // ------------------------------------------------------------
  bool produce(StageContext& ctx, Payload& payload) override {
    if (!subscription_) {
      throw std::runtime_error("nats_source subscription not initialized");
    }

    // A poll timeout (or a reconnect in progress, which looks the same) is
    // not end-of-stream: keep waiting until a message or a stop request.
    while (!ctx.stop.stop_requested()) {
      natsMsg* msg = nullptr;
      natsStatus status = natsSubscription_NextMsg(&msg, subscription_, poll_timeout_ms_);
      if (status == NATS_TIMEOUT) {
        continue;
      }

      if (status == NATS_SLOW_CONSUMER) {
        // Messages were dropped by the client library; the subscription is
        // still live.
        FP_LOG_WARN("nats_source slow consumer, messages dropped");
        continue;
      }

      if (status != NATS_OK) {
        // Connection closed (reconnect attempts exhausted) or subscription
        // invalidated: nothing more will ever arrive.
        throw std::runtime_error("nats_source receive failed: " + StatusToString(status));
      }

      const char* data = natsMsg_GetData(msg);
      const int data_len = natsMsg_GetDataLength(msg);
      auto buffer = AllocatePayloadBuffer(static_cast<size_t>(data_len));
      if (data_len > 0) {
        std::memcpy(buffer.get(), data, static_cast<size_t>(data_len));
      }

      payload = Payload(std::move(buffer), static_cast<size_t>(data_len));

      natsMsg_Destroy(msg);
      return true;
    }

    FP_LOG_DEBUG("nats_source stop requested");
    return false;
  }

 private:
  bool InitializeConnection(const std::string& url, const std::string& subject,
                            const std::string& queue_group) {
    ShutdownConnection();

    natsConnection* connection = nullptr;
    natsStatus status = natsConnection_ConnectTo(&connection, url.c_str());
    if (status != NATS_OK) {
      FP_LOG_ERROR("nats_source connect failed: " + StatusToString(status));
      return false;
    }

    natsSubscription* subscription = nullptr;
    if (!queue_group.empty()) {
      status = natsConnection_QueueSubscribeSync(&subscription, connection, subject.c_str(),
                                                 queue_group.c_str());
    } else {
      status = natsConnection_SubscribeSync(&subscription, connection, subject.c_str());
    }

    // Round-trip to the server so the subscription is registered before
    // configure() returns: otherwise messages published right after start-up
    // are silently missed.
    if (status == NATS_OK) {
      status = natsConnection_FlushTimeout(connection, 5000);
    }

    if (status != NATS_OK) {
      FP_LOG_ERROR("nats_source subscribe failed: " + StatusToString(status));
      natsConnection_Destroy(connection);
      return false;
    }

    connection_ = connection;
    subscription_ = subscription;
    return true;
  }

  void ShutdownConnection() {
    if (subscription_) {
      natsSubscription_Destroy(subscription_);
      subscription_ = nullptr;
    }
    if (connection_) {
      natsConnection_Destroy(connection_);
      connection_ = nullptr;
    }
  }

  NatsSourceConfig config_{};
  natsConnection* connection_{nullptr};
  natsSubscription* subscription_{nullptr};
  int poll_timeout_ms_{kDefaultPollTimeoutMs};
};

// ============================================================
// Plugin entry points
// ============================================================
// Lets the runtime check that this plugin was built against compatible headers.
FLOWPIPE_DECLARE_STAGE_ABI();

extern "C" {

FLOWPIPE_PLUGIN_API
IStage* flowpipe_create_stage() {
  FP_LOG_INFO("creating nats_source stage");
  return new NatsSource();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying nats_source stage");
  delete stage;
}

}  // extern "C"
