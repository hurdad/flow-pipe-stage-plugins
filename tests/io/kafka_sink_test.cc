#include "kafka_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_kafka_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_kafka_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_kafka_sink
#include "stages/kafka_sink/kafka_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;
using namespace std::chrono_literals;

namespace {
Struct SinkConfig(const std::string& brokers, const std::string& topic) {
  Struct config;
  Set(config, "brokers", brokers);
  Set(config, "topic", topic);
  return config;
}
}  // namespace

TEST(KafkaSinkTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_kafka_sink();
  EXPECT_EQ(stage->name(), "kafka_sink");
  flowpipe_destroy_stage_kafka_sink(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_kafka_sink(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(KafkaSinkTest, RejectsInvalidConfig) {
  KafkaSink stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
  EXPECT_FALSE(stage.configure(SinkConfig("", "t")));
  EXPECT_FALSE(stage.configure(SinkConfig("127.0.0.1:9092", "")));

  auto bad_partition = SinkConfig("127.0.0.1:9092", "t");
  Set(bad_partition, "partition", -5);
  EXPECT_FALSE(stage.configure(bad_partition));

  auto bad_property = SinkConfig("127.0.0.1:9092", "t");
  SetStringMap(bad_property, "producer_config", {{"no.such.property", "1"}});
  EXPECT_FALSE(stage.configure(bad_property));

  // Valid properties, but the client cannot be created (missing key file).
  auto bad_ssl = SinkConfig("127.0.0.1:9092", "t");
  SetStringMap(bad_ssl, "producer_config",
               {{"security.protocol", "ssl"}, {"ssl.key.location", "/nonexistent/key.pem"}});
  EXPECT_FALSE(stage.configure(bad_ssl));
}

TEST(KafkaSinkTest, StopEmptyAndUnconfigured) {
  KafkaSink stage;
  StopFlag stop;
  stop.Stop();
  EXPECT_NO_THROW(stage.consume(stop.ctx, MakePayload("ignored")));
  flowpipe::StageContext ctx;
  EXPECT_NO_THROW(stage.consume(ctx, flowpipe::Payload()));
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}

TEST(KafkaSinkTest, DeliveryFailureFailsTheFlow) {
  // Unreachable broker: messages time out in the local queue and the
  // delivery report carries the error. It must surface, not be logged away.
  KafkaSink stage;
  auto config = SinkConfig(UnreachableBrokers(), "t");
  Set(config, "client_id", "fpsp-test");
  SetStringMap(config, "producer_config", {{"message.timeout.ms", "100"}});
  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  bool threw = false;
  for (int i = 0; i < 100 && !threw; ++i) {
    try {
      stage.consume(ctx, MakePayload("undeliverable"));
      std::this_thread::sleep_for(50ms);
    } catch (const std::runtime_error& err) {
      threw = true;
      EXPECT_NE(std::string(err.what()).find("delivery failed"), std::string::npos);
    }
  }
  EXPECT_TRUE(threw);

  // A new configure() starts clean.
  ASSERT_TRUE(stage.configure(config));
  EXPECT_NO_THROW(stage.consume(ctx, MakePayload("fresh")));
}

TEST(KafkaSinkTest, FullLocalQueueWaitsThenFailsOnStop) {
  KafkaSink stage;
  auto config = SinkConfig(UnreachableBrokers(), "t");
  // One message fits; it cannot leave (no broker) before the stop request.
  SetStringMap(config, "producer_config",
               {{"queue.buffering.max.messages", "1"}, {"message.timeout.ms", "10000"}});
  ASSERT_TRUE(stage.configure(config));

  StopFlag stop;
  stage.consume(stop.ctx, MakePayload("fills-the-queue"));
  const auto start = std::chrono::steady_clock::now();
  {
    StopAfter guard(stop, 300ms);
    // Retries while the queue is full, then gives up when asked to stop.
    EXPECT_THROW(stage.consume(stop.ctx, MakePayload("blocked")), std::runtime_error);
  }
  EXPECT_GE(std::chrono::steady_clock::now() - start, 250ms);
  // The destructor's flush times out on the undeliverable message and logs it.
}

TEST(KafkaSinkTest, PartitionerChoosesWhenPartitionUnset) {
  FPSP_REQUIRE_KAFKA();
  const std::string topic = UniqueName("fpsp-sink-ua");
  CreateTopic(topic, 3);
  {
    KafkaSink stage;
    auto config = SinkConfig(KafkaBrokers(), topic);
    // No partition: RD_KAFKA_PARTITION_UA. Disable sticky batching so the
    // random partitioner spreads keyless messages right away.
    SetStringMap(config, "producer_config", {{"sticky.partitioning.linger.ms", "0"}});
    ASSERT_TRUE(stage.configure(config));
    flowpipe::StageContext ctx;
    for (int i = 0; i < 60; ++i) {
      stage.consume(ctx, MakePayload("m" + std::to_string(i)));
    }
  }  // destructor flushes

  size_t total = 0;
  int used_partitions = 0;
  for (int32_t p = 0; p < 3; ++p) {
    const size_t n = ReadPartition(topic, p, 60).size();
    total += n;
    used_partitions += n > 0 ? 1 : 0;
  }
  EXPECT_EQ(total, 60u);
  // Before the fix an unset partition was read as 0: everything in partition 0.
  EXPECT_GT(used_partitions, 1);
}

TEST(KafkaSinkTest, ExplicitPartitionPinsMessages) {
  FPSP_REQUIRE_KAFKA();
  const std::string topic = UniqueName("fpsp-sink-pinned");
  CreateTopic(topic, 3);
  {
    KafkaSink stage;
    auto config = SinkConfig(KafkaBrokers(), topic);
    Set(config, "partition", 2);
    ASSERT_TRUE(stage.configure(config));
    flowpipe::StageContext ctx;
    stage.consume(ctx, MakePayload("p2-a"));
    stage.consume(ctx, MakePayload("p2-b"));
  }
  EXPECT_EQ(ReadPartition(topic, 2, 2), (std::vector<std::string>{"p2-a", "p2-b"}));
  EXPECT_TRUE(ReadPartition(topic, 0, 1, 3000).empty());
}
