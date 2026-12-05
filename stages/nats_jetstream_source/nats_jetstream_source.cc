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
#include "nats_jetstream_source.pb.h"

using namespace flowpipe;

using NatsJetStreamSourceConfig =
    flowpipe::v1::stages::nats::jetstream::source::v1::NatsJetStreamSourceConfig;

namespace {
constexpr int kDefaultPollTimeoutMs = 1000;
const char* kDefaultNatsUrl = "nats://127.0.0.1:4222";

std::string StatusToString(natsStatus status) {
  return std::string(natsStatus_GetText(status));
}
}  // namespace

// ============================================================
// NatsJetStreamSource
// ============================================================
class NatsJetStreamSource final : public ISourceStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "nats_jetstream_source";
  }

  NatsJetStreamSource() {
    FP_LOG_INFO("nats_jetstream_source constructed");
  }

  ~NatsJetStreamSource() override {
    ShutdownConnection();
    FP_LOG_INFO("nats_jetstream_source destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    NatsJetStreamSourceConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<NatsJetStreamSourceConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("nats_jetstream_source invalid config: " + error);
      return false;
    }

    if (cfg.subject().empty()) {
      FP_LOG_ERROR("nats_jetstream_source requires subject");
      return false;
    }

    std::string url = cfg.url().empty() ? kDefaultNatsUrl : cfg.url();
    int poll_timeout_ms =
        cfg.poll_timeout_ms() > 0 ? static_cast<int>(cfg.poll_timeout_ms()) : kDefaultPollTimeoutMs;

    if (!InitializeConnection(url, cfg.subject(), cfg.stream_name(), cfg.durable_name())) {
      return false;
    }

    config_ = std::move(cfg);
    poll_timeout_ms_ = poll_timeout_ms;

    FP_LOG_INFO("nats_jetstream_source configured");
    return true;
  }

  // ------------------------------------------------------------
  // ISourceStage
  // ------------------------------------------------------------
  bool produce(StageContext& ctx, Payload& payload) override {
    if (!subscription_) {
      throw std::runtime_error("nats_jetstream_source subscription not initialized");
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
        FP_LOG_WARN("nats_jetstream_source slow consumer, messages dropped");
        continue;
      }

      if (status != NATS_OK) {
        // Connection closed (reconnect attempts exhausted) or subscription
        // invalidated: nothing more will ever arrive.
        throw std::runtime_error("nats_jetstream_source receive failed: " + StatusToString(status));
      }

      const char* data = natsMsg_GetData(msg);
      const int data_len = natsMsg_GetDataLength(msg);
      auto buffer = AllocatePayloadBuffer(static_cast<size_t>(data_len));
      if (data_len > 0) {
        std::memcpy(buffer.get(), data, static_cast<size_t>(data_len));
      }

      payload = Payload(std::move(buffer), static_cast<size_t>(data_len));

      status = natsMsg_Ack(msg, nullptr);
      if (status != NATS_OK) {
        FP_LOG_ERROR("nats_jetstream_source ack failed: " + StatusToString(status));
      }

      natsMsg_Destroy(msg);
      return true;
    }

    FP_LOG_DEBUG("nats_jetstream_source stop requested");
    return false;
  }

 private:
  bool InitializeConnection(const std::string& url, const std::string& subject,
                            const std::string& stream_name, const std::string& durable_name) {
    ShutdownConnection();

    natsConnection* connection = nullptr;
    natsStatus status = natsConnection_ConnectTo(&connection, url.c_str());
    if (status != NATS_OK) {
      FP_LOG_ERROR("nats_jetstream_source connect failed: " + StatusToString(status));
      return false;
    }

    jsCtx* jetstream = nullptr;
    status = natsConnection_JetStream(&jetstream, connection, nullptr);
    if (status != NATS_OK) {
      FP_LOG_ERROR("nats_jetstream_source jetstream init failed: " + StatusToString(status));
      natsConnection_Destroy(connection);
      return false;
    }

    jsSubOptions sub_options;
    jsSubOptions* options_ptr = nullptr;
    jsSubOptions_Init(&sub_options);

    if (!stream_name.empty()) {
      sub_options.Stream = stream_name.c_str();
      options_ptr = &sub_options;
    }

    if (!durable_name.empty()) {
      sub_options.Config.Durable = durable_name.c_str();
      options_ptr = &sub_options;
    }

    natsSubscription* subscription = nullptr;
    status =
        js_SubscribeSync(&subscription, jetstream, subject.c_str(), nullptr, options_ptr, nullptr);
    if (status != NATS_OK) {
      FP_LOG_ERROR("nats_jetstream_source subscribe failed: " + StatusToString(status));
      jsCtx_Destroy(jetstream);
      natsConnection_Destroy(connection);
      return false;
    }

    connection_ = connection;
    jetstream_ = jetstream;
    subscription_ = subscription;
    return true;
  }

  void ShutdownConnection() {
    if (subscription_) {
      natsSubscription_Destroy(subscription_);
      subscription_ = nullptr;
    }
    if (jetstream_) {
      jsCtx_Destroy(jetstream_);
      jetstream_ = nullptr;
    }
    if (connection_) {
      natsConnection_Destroy(connection_);
      connection_ = nullptr;
    }
  }

  NatsJetStreamSourceConfig config_{};
  natsConnection* connection_{nullptr};
  jsCtx* jetstream_{nullptr};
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
  FP_LOG_INFO("creating nats_jetstream_source stage");
  return new NatsJetStreamSource();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying nats_jetstream_source stage");
  delete stage;
}

}  // extern "C"
