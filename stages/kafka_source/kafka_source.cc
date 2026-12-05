#include <google/protobuf/struct.pb.h>
#include <librdkafka/rdkafka.h>

#include <cstdlib>
#include <cstring>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "kafka_source.pb.h"

using namespace flowpipe;

using KafkaSourceConfig = flowpipe::v1::stages::kafka::source::v1::KafkaSourceConfig;

// ============================================================
// KafkaSource
// ============================================================
class KafkaSource final : public ISourceStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "kafka_source";
  }

  KafkaSource() {
    FP_LOG_INFO("kafka_source constructed");
  }

  ~KafkaSource() override {
    ShutdownConsumer();
    FP_LOG_INFO("kafka_source destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    KafkaSourceConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<KafkaSourceConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("kafka_source invalid config: " + error);
      return false;
    }

    if (cfg.brokers().empty() || cfg.topic().empty() || cfg.group_id().empty()) {
      FP_LOG_ERROR("kafka_source requires brokers, topic, and group_id");
      return false;
    }

    config_ = std::move(cfg);

    if (!InitializeConsumer()) {
      return false;
    }

    FP_LOG_INFO("kafka_source configured");

    return true;
  }

  // ------------------------------------------------------------
  // ISourceStage
  // ------------------------------------------------------------
  bool produce(StageContext& ctx, Payload& payload) override {
    if (!consumer_) {
      throw std::runtime_error("kafka_source consumer not initialized");
    }

    const int timeout_ms = config_.poll_timeout_ms() > 0 ? config_.poll_timeout_ms() : 1000;

    // An idle poll or a transient broker error is not end-of-stream: keep
    // polling until a message arrives or a stop is requested.
    while (!ctx.stop.stop_requested()) {
      rd_kafka_message_t* message = rd_kafka_consumer_poll(consumer_, timeout_ms);
      if (!message) {
        continue;
      }

      if (message->err) {
        const rd_kafka_resp_err_t err = message->err;
        const std::string reason = rd_kafka_message_errstr(message);
        rd_kafka_message_destroy(message);
        if (err == RD_KAFKA_RESP_ERR__FATAL) {
          char fatal[512] = {0};
          rd_kafka_fatal_error(consumer_, fatal, sizeof(fatal));
          throw std::runtime_error("kafka_source fatal error: " + std::string(fatal));
        }
        if (err != RD_KAFKA_RESP_ERR__PARTITION_EOF) {
          FP_LOG_WARN("kafka_source consume error: " + reason);
        }
        continue;
      }

      if (message->payload && message->len > 0) {
        auto buffer = AllocatePayloadBuffer(message->len);
        std::memcpy(buffer.get(), message->payload, message->len);
        payload = Payload(std::move(buffer), message->len);
      }
      rd_kafka_message_destroy(message);
      return true;
    }

    FP_LOG_DEBUG("kafka_source stop requested, exiting");
    return false;
  }

 private:
  bool InitializeConsumer() {
    ShutdownConsumer();

    // Explicit fields first, then consumer_config, which may override them.
    std::vector<std::pair<std::string, std::string>> settings = {
        {"bootstrap.servers", config_.brokers()}, {"group.id", config_.group_id()}};
    if (!config_.client_id().empty()) {
      settings.emplace_back("client.id", config_.client_id());
    }
    if (!config_.auto_offset_reset().empty()) {
      settings.emplace_back("auto.offset.reset", config_.auto_offset_reset());
    }
    settings.insert(settings.end(), config_.consumer_config().begin(),
                    config_.consumer_config().end());

    char errstr[512] = {0};
    rd_kafka_conf_t* conf = rd_kafka_conf_new();
    for (const auto& [key, value] : settings) {
      if (rd_kafka_conf_set(conf, key.c_str(), value.c_str(), errstr, sizeof(errstr)) !=
          RD_KAFKA_CONF_OK) {
        FP_LOG_ERROR("kafka_source invalid config " + key + ": " + std::string(errstr));
        rd_kafka_conf_destroy(conf);
        return false;
      }
    }

    consumer_ = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof(errstr));
    if (!consumer_) {
      FP_LOG_ERROR("kafka_source failed to create consumer: " + std::string(errstr));
      rd_kafka_conf_destroy(conf);
      return false;
    }

    rd_kafka_poll_set_consumer(consumer_);

    if (config_.has_partition() && config_.partition() >= 0) {
      rd_kafka_topic_partition_list_t* partitions = rd_kafka_topic_partition_list_new(1);
      rd_kafka_topic_partition_list_add(partitions, config_.topic().c_str(), config_.partition());
      auto err = rd_kafka_assign(consumer_, partitions);
      rd_kafka_topic_partition_list_destroy(partitions);
      if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        FP_LOG_ERROR("kafka_source failed to assign partition: " +
                     std::string(rd_kafka_err2str(err)));
        ShutdownConsumer();
        return false;
      }
    } else {
      rd_kafka_topic_partition_list_t* topics = rd_kafka_topic_partition_list_new(1);
      rd_kafka_topic_partition_list_add(topics, config_.topic().c_str(), RD_KAFKA_PARTITION_UA);
      auto err = rd_kafka_subscribe(consumer_, topics);
      rd_kafka_topic_partition_list_destroy(topics);
      if (err != RD_KAFKA_RESP_ERR_NO_ERROR) {
        FP_LOG_ERROR("kafka_source failed to subscribe: " + std::string(rd_kafka_err2str(err)));
        ShutdownConsumer();
        return false;
      }
    }

    return true;
  }

  void ShutdownConsumer() {
    if (consumer_) {
      rd_kafka_consumer_close(consumer_);
      rd_kafka_destroy(consumer_);
      consumer_ = nullptr;
    }
  }

  KafkaSourceConfig config_{};
  rd_kafka_t* consumer_{nullptr};
};

// ============================================================
// Plugin entry points
// ============================================================
// Lets the runtime check that this plugin was built against compatible headers.
FLOWPIPE_DECLARE_STAGE_ABI();

extern "C" {

FLOWPIPE_PLUGIN_API
IStage* flowpipe_create_stage() {
  FP_LOG_INFO("creating kafka_source stage");
  return new KafkaSource();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying kafka_source stage");
  delete stage;
}

}  // extern "C"
