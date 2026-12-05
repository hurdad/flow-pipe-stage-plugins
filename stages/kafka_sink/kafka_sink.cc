#include <google/protobuf/struct.pb.h>
#include <librdkafka/rdkafka.h>

#include <cstdlib>
#include <cstring>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "kafka_sink.pb.h"

using namespace flowpipe;

using KafkaSinkConfig = flowpipe::v1::stages::kafka::sink::v1::KafkaSinkConfig;

// ============================================================
// KafkaSink
// ============================================================
class KafkaSink final : public ISinkStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "kafka_sink";
  }

  KafkaSink() {
    FP_LOG_INFO("kafka_sink constructed");
  }

  ~KafkaSink() override {
    ShutdownProducer();
    FP_LOG_INFO("kafka_sink destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    KafkaSinkConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<KafkaSinkConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("kafka_sink invalid config: " + error);
      return false;
    }

    if (cfg.brokers().empty() || cfg.topic().empty()) {
      FP_LOG_ERROR("kafka_sink requires brokers and topic");
      return false;
    }

    if (cfg.has_partition() && cfg.partition() < RD_KAFKA_PARTITION_UA) {
      FP_LOG_ERROR("kafka_sink partition must be >= -1");
      return false;
    }

    config_ = std::move(cfg);

    if (!InitializeProducer()) {
      return false;
    }

    FP_LOG_INFO("kafka_sink configured");

    return true;
  }

  // ------------------------------------------------------------
  // ISinkStage
  // ------------------------------------------------------------
  // Called once per payload by the runtime
  void consume(StageContext& ctx, const Payload& payload) override {
    if (ctx.stop.stop_requested()) {
      FP_LOG_DEBUG("kafka_sink stop requested, skipping payload");
      return;
    }

    if (payload.empty()) {
      FP_LOG_DEBUG("kafka_sink received empty payload");
      return;
    }

    if (!producer_ || !topic_) {
      throw std::runtime_error("kafka_sink producer not initialized");
    }

    // Deliveries are reported asynchronously; surface a failed one here.
    ThrowIfDeliveryFailed();

    // Unset partition (proto3 would read it as 0) means "let the
    // partitioner choose", not "always partition 0".
    const int32_t partition = config_.has_partition() ? config_.partition() : RD_KAFKA_PARTITION_UA;

    while (true) {
      int result =
          rd_kafka_produce(topic_, partition, RD_KAFKA_MSG_F_COPY,
                           const_cast<char*>(reinterpret_cast<const char*>(payload.data())),
                           payload.size, nullptr, 0, nullptr);
      if (result == 0) {
        break;
      }

      const rd_kafka_resp_err_t err = rd_kafka_last_error();
      if (err != RD_KAFKA_RESP_ERR__QUEUE_FULL || ctx.stop.stop_requested()) {
        throw std::runtime_error("kafka_sink failed to produce message: " +
                                 std::string(rd_kafka_err2str(err)));
      }
      // Local queue full: serve delivery reports to make room, then retry.
      rd_kafka_poll(producer_, 100);
    }

    rd_kafka_poll(producer_, 0);
  }

 private:
  static void DeliveryReportCallback(rd_kafka_t*, const rd_kafka_message_t* message, void* opaque) {
    if (message->err) {
      const std::string reason = rd_kafka_message_errstr(message);
      FP_LOG_ERROR("kafka_sink delivery failed: " + reason);
      auto* self = static_cast<KafkaSink*>(opaque);
      std::lock_guard<std::mutex> lock(self->delivery_mutex_);
      if (self->delivery_error_.empty()) {
        self->delivery_error_ = reason;
      }
      return;
    }

    FP_LOG_DEBUG("kafka_sink delivered message");
  }

  void ThrowIfDeliveryFailed() {
    std::lock_guard<std::mutex> lock(delivery_mutex_);
    if (!delivery_error_.empty()) {
      throw std::runtime_error("kafka_sink delivery failed: " + delivery_error_);
    }
  }

  bool InitializeProducer() {
    ShutdownProducer();
    delivery_error_.clear();

    // Explicit fields first, then producer_config, which may override them.
    std::vector<std::pair<std::string, std::string>> settings = {
        {"bootstrap.servers", config_.brokers()}};
    if (!config_.client_id().empty()) {
      settings.emplace_back("client.id", config_.client_id());
    }
    settings.insert(settings.end(), config_.producer_config().begin(),
                    config_.producer_config().end());

    char errstr[512] = {0};
    rd_kafka_conf_t* conf = rd_kafka_conf_new();
    for (const auto& [key, value] : settings) {
      if (rd_kafka_conf_set(conf, key.c_str(), value.c_str(), errstr, sizeof(errstr)) !=
          RD_KAFKA_CONF_OK) {
        FP_LOG_ERROR("kafka_sink invalid config " + key + ": " + std::string(errstr));
        rd_kafka_conf_destroy(conf);
        return false;
      }
    }

    rd_kafka_conf_set_dr_msg_cb(conf, &KafkaSink::DeliveryReportCallback);
    rd_kafka_conf_set_opaque(conf, this);

    producer_ = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
    if (!producer_) {
      FP_LOG_ERROR("kafka_sink failed to create producer: " + std::string(errstr));
      rd_kafka_conf_destroy(conf);
      return false;
    }

    topic_ = rd_kafka_topic_new(producer_, config_.topic().c_str(), nullptr);
    if (!topic_) {
      FP_LOG_ERROR("kafka_sink failed to create topic: " +
                   std::string(rd_kafka_err2str(rd_kafka_last_error())));
      ShutdownProducer();
      return false;
    }

    return true;
  }

  void ShutdownProducer() {
    if (producer_ && rd_kafka_flush(producer_, 5000) != RD_KAFKA_RESP_ERR_NO_ERROR) {
      FP_LOG_ERROR("kafka_sink flush timed out; " + std::to_string(rd_kafka_outq_len(producer_)) +
                   " message(s) not delivered");
    }

    if (topic_) {
      rd_kafka_topic_destroy(topic_);
      topic_ = nullptr;
    }

    if (producer_) {
      rd_kafka_destroy(producer_);
      producer_ = nullptr;
    }
  }

  KafkaSinkConfig config_{};
  rd_kafka_t* producer_{nullptr};
  rd_kafka_topic_t* topic_{nullptr};
  std::mutex delivery_mutex_;
  std::string delivery_error_;
};

// ============================================================
// Plugin entry points
// ============================================================
// Lets the runtime check that this plugin was built against compatible headers.
FLOWPIPE_DECLARE_STAGE_ABI();

extern "C" {

FLOWPIPE_PLUGIN_API
IStage* flowpipe_create_stage() {
  FP_LOG_INFO("creating kafka_sink stage");
  return new KafkaSink();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying kafka_sink stage");
  delete stage;
}

}  // extern "C"
