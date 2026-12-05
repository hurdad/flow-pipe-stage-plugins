#pragma once

// Kafka helpers. Service-backed tests read FLOWPIPE_TEST_KAFKA_BROKERS and
// skip when it is unset.

#include <gtest/gtest.h>
#include <librdkafka/rdkafka.h>

#include <chrono>
#include <string>
#include <vector>

#include "socket_test_support.h"
#include "stage_test_support.h"

namespace fpsp_test {

inline std::string KafkaBrokers() {
  return Env("FLOWPIPE_TEST_KAFKA_BROKERS");
}

#define FPSP_REQUIRE_KAFKA()                                                      \
  do {                                                                            \
    if (::fpsp_test::KafkaBrokers().empty()) {                                    \
      GTEST_SKIP() << "FLOWPIPE_TEST_KAFKA_BROKERS not set; skipping Kafka test"; \
    }                                                                             \
  } while (0)

// A bootstrap address nothing listens on: librdkafka clients still construct
// (they connect lazily), so the stages configure and then see transport errors.
inline std::string UnreachableBrokers() {
  return "127.0.0.1:" + std::to_string(FreePort(SOCK_STREAM));
}

// Creates topic with the given partition count and waits for the result.
inline void CreateTopic(const std::string& topic, int partitions) {
  char errstr[512];
  rd_kafka_conf_t* conf = rd_kafka_conf_new();
  ASSERT_EQ(
      rd_kafka_conf_set(conf, "bootstrap.servers", KafkaBrokers().c_str(), errstr, sizeof(errstr)),
      RD_KAFKA_CONF_OK);
  rd_kafka_t* admin = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
  ASSERT_NE(admin, nullptr) << errstr;

  rd_kafka_NewTopic_t* new_topic =
      rd_kafka_NewTopic_new(topic.c_str(), partitions, 1, errstr, sizeof(errstr));
  rd_kafka_queue_t* queue = rd_kafka_queue_new(admin);
  rd_kafka_CreateTopics(admin, &new_topic, 1, nullptr, queue);
  rd_kafka_event_t* event = rd_kafka_queue_poll(queue, 15000);
  ASSERT_NE(event, nullptr) << "CreateTopics timed out";
  const rd_kafka_CreateTopics_result_t* result = rd_kafka_event_CreateTopics_result(event);
  size_t count = 0;
  const rd_kafka_topic_result_t** results = rd_kafka_CreateTopics_result_topics(result, &count);
  ASSERT_EQ(count, 1u);
  EXPECT_EQ(rd_kafka_topic_result_error(results[0]), RD_KAFKA_RESP_ERR_NO_ERROR)
      << rd_kafka_topic_result_error_string(results[0]);
  rd_kafka_event_destroy(event);
  rd_kafka_queue_destroy(queue);
  rd_kafka_NewTopic_destroy(new_topic);
  rd_kafka_destroy(admin);
}

// Produces values to topic/partition (RD_KAFKA_PARTITION_UA for any) and
// waits for delivery.
inline void ProduceRaw(const std::string& topic, int32_t partition,
                       const std::vector<std::string>& values) {
  char errstr[512];
  rd_kafka_conf_t* conf = rd_kafka_conf_new();
  rd_kafka_conf_set(conf, "bootstrap.servers", KafkaBrokers().c_str(), errstr, sizeof(errstr));
  rd_kafka_t* producer = rd_kafka_new(RD_KAFKA_PRODUCER, conf, errstr, sizeof(errstr));
  ASSERT_NE(producer, nullptr) << errstr;
  for (const auto& value : values) {
    ASSERT_EQ(rd_kafka_producev(producer, RD_KAFKA_V_TOPIC(topic.c_str()),
                                RD_KAFKA_V_PARTITION(partition),
                                RD_KAFKA_V_VALUE(const_cast<char*>(value.data()), value.size()),
                                RD_KAFKA_V_MSGFLAGS(RD_KAFKA_MSG_F_COPY), RD_KAFKA_V_END),
              RD_KAFKA_RESP_ERR_NO_ERROR);
  }
  EXPECT_EQ(rd_kafka_flush(producer, 15000), RD_KAFKA_RESP_ERR_NO_ERROR);
  rd_kafka_destroy(producer);
}

// Reads up to max values from one partition, from the beginning, waiting at
// most timeout_ms in total.
inline std::vector<std::string> ReadPartition(const std::string& topic, int32_t partition,
                                              size_t max, int timeout_ms = 10000) {
  char errstr[512];
  rd_kafka_conf_t* conf = rd_kafka_conf_new();
  rd_kafka_conf_set(conf, "bootstrap.servers", KafkaBrokers().c_str(), errstr, sizeof(errstr));
  rd_kafka_conf_set(conf, "group.id", UniqueName("fpsp-reader").c_str(), errstr, sizeof(errstr));
  rd_kafka_conf_set(conf, "enable.partition.eof", "true", errstr, sizeof(errstr));
  rd_kafka_t* consumer = rd_kafka_new(RD_KAFKA_CONSUMER, conf, errstr, sizeof(errstr));
  rd_kafka_poll_set_consumer(consumer);
  rd_kafka_topic_partition_list_t* parts = rd_kafka_topic_partition_list_new(1);
  rd_kafka_topic_partition_list_add(parts, topic.c_str(), partition)->offset =
      RD_KAFKA_OFFSET_BEGINNING;
  rd_kafka_assign(consumer, parts);
  rd_kafka_topic_partition_list_destroy(parts);

  std::vector<std::string> values;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
  while (values.size() < max && std::chrono::steady_clock::now() < deadline) {
    rd_kafka_message_t* msg = rd_kafka_consumer_poll(consumer, 100);
    if (msg == nullptr) {
      continue;
    }
    const bool eof = msg->err == RD_KAFKA_RESP_ERR__PARTITION_EOF;
    if (!msg->err) {
      values.emplace_back(static_cast<const char*>(msg->payload), msg->len);
    }
    rd_kafka_message_destroy(msg);
    if (eof) {
      break;
    }
  }
  rd_kafka_consumer_close(consumer);
  rd_kafka_destroy(consumer);
  return values;
}

}  // namespace fpsp_test
