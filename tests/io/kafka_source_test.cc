#include "kafka_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_kafka_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_kafka_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_kafka_source
#include "stages/kafka_source/kafka_source.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;
using namespace std::chrono_literals;

namespace {
Struct SourceConfig(const std::string& brokers, const std::string& topic) {
  Struct config;
  Set(config, "brokers", brokers);
  Set(config, "topic", topic);
  Set(config, "group_id", UniqueName("fpsp-group"));
  Set(config, "poll_timeout_ms", 50);
  return config;
}

bool ProduceWithin(KafkaSource& stage, flowpipe::Payload& payload,
                   std::chrono::milliseconds timeout = 20s) {
  StopFlag stop;
  StopAfter guard(stop, timeout);
  return stage.produce(stop.ctx, payload);
}
}  // namespace

TEST(KafkaSourceTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_kafka_source();
  EXPECT_EQ(stage->name(), "kafka_source");
  flowpipe_destroy_stage_kafka_source(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_kafka_source(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(KafkaSourceTest, RejectsInvalidConfig) {
  KafkaSource stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
  auto no_group = SourceConfig("127.0.0.1:9092", "t");
  Set(no_group, "group_id", "");
  EXPECT_FALSE(stage.configure(no_group));

  auto bad_reset = SourceConfig("127.0.0.1:9092", "t");
  Set(bad_reset, "auto_offset_reset", "sideways");
  EXPECT_FALSE(stage.configure(bad_reset));

  auto bad_property = SourceConfig("127.0.0.1:9092", "t");
  SetStringMap(bad_property, "consumer_config", {{"no.such.property", "1"}});
  EXPECT_FALSE(stage.configure(bad_property));

  auto bad_ssl = SourceConfig("127.0.0.1:9092", "t");
  SetStringMap(bad_ssl, "consumer_config",
               {{"security.protocol", "ssl"}, {"ssl.key.location", "/nonexistent/key.pem"}});
  EXPECT_FALSE(stage.configure(bad_ssl));
}

TEST(KafkaSourceTest, ProduceWithoutConfigureThrows) {
  KafkaSource stage;
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  EXPECT_THROW(stage.produce(ctx, payload), std::runtime_error);
}

TEST(KafkaSourceTest, UnreachableBrokerIsNotEndOfStream) {
  // Idle polls and transport errors keep the source polling until stop.
  for (bool assign : {false, true}) {
    KafkaSource stage;
    auto config = SourceConfig(UnreachableBrokers(), "t");
    Set(config, "client_id", "fpsp-test");
    Set(config, "auto_offset_reset", "earliest");
    if (assign) {
      Set(config, "partition", 0);
    }
    ASSERT_TRUE(stage.configure(config));
    StopFlag stop;
    const auto start = std::chrono::steady_clock::now();
    flowpipe::Payload payload;
    {
      StopAfter guard(stop, 400ms);
      EXPECT_FALSE(stage.produce(stop.ctx, payload));
    }
    EXPECT_GE(std::chrono::steady_clock::now() - start, 350ms);
  }
}

TEST(KafkaSourceTest, StopRequestedReturnsFalse) {
  KafkaSource stage;
  ASSERT_TRUE(stage.configure(SourceConfig(UnreachableBrokers(), "t")));
  StopFlag stop;
  stop.Stop();
  flowpipe::Payload payload;
  EXPECT_FALSE(stage.produce(stop.ctx, payload));
}

TEST(KafkaSourceTest, ConsumesSubscribedTopicFromEarliest) {
  FPSP_REQUIRE_KAFKA();
  const std::string topic = UniqueName("fpsp-src");
  CreateTopic(topic, 1);
  ProduceRaw(topic, RD_KAFKA_PARTITION_UA, {"first", "", "third"});

  KafkaSource stage;
  auto config = SourceConfig(KafkaBrokers(), topic);
  Set(config, "auto_offset_reset", "earliest");
  // Partition EOF events are reported and must be skipped, not end the stream.
  SetStringMap(config, "consumer_config", {{"enable.partition.eof", "true"}});
  ASSERT_TRUE(stage.configure(config));

  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "first");
  flowpipe::Payload empty;
  ASSERT_TRUE(ProduceWithin(stage, empty));  // empty message value
  EXPECT_EQ(empty.size, 0u);
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "third");

  // Caught up: polls keep returning nothing (and EOF) until stop.
  StopFlag stop;
  StopAfter guard(stop, 300ms);
  EXPECT_FALSE(stage.produce(stop.ctx, payload));
}

TEST(KafkaSourceTest, AssignedPartitionOnly) {
  FPSP_REQUIRE_KAFKA();
  const std::string topic = UniqueName("fpsp-src-assign");
  CreateTopic(topic, 2);
  ProduceRaw(topic, 0, {"zero"});
  ProduceRaw(topic, 1, {"one"});

  KafkaSource stage;
  auto config = SourceConfig(KafkaBrokers(), topic);
  Set(config, "partition", 1);
  Set(config, "auto_offset_reset", "earliest");
  ASSERT_TRUE(stage.configure(config));
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "one");
}

TEST(KafkaSourceTest, InvalidSubscriptionPatternRejected) {
  KafkaSource stage;
  // A leading ^ makes the topic a regex; this one does not compile.
  EXPECT_FALSE(stage.configure(SourceConfig("127.0.0.1:9092", "^(unclosed")));
}

TEST(KafkaSourceTest, MissingTopicErrorsDoNotEndStream) {
  FPSP_REQUIRE_KAFKA();
  // The consumer reports UNKNOWN_TOPIC_OR_PART as consumer errors; they are
  // logged and polling continues (the topic may be created later).
  KafkaSource stage;
  ASSERT_TRUE(stage.configure(SourceConfig(KafkaBrokers(), UniqueName("fpsp-missing"))));
  StopFlag stop;
  flowpipe::Payload payload;
  StopAfter guard(stop, 1500ms);
  EXPECT_FALSE(stage.produce(stop.ctx, payload));
}
