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
#include "nats_test_support.h"

#define private public
#define flowpipe_create_stage flowpipe_create_stage_nats_jetstream_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_nats_jetstream_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_nats_jetstream_source
#include "stages/nats_jetstream_source/nats_jetstream_source.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage
#undef private

using namespace fpsp_test;
using namespace std::chrono_literals;

namespace {
Struct SourceConfig(const std::string& url, const std::string& subject) {
  Struct config;
  Set(config, "url", url);
  Set(config, "subject", subject);
  Set(config, "poll_timeout_ms", 20);
  return config;
}

bool ProduceWithin(NatsJetStreamSource& stage, flowpipe::Payload& payload,
                   std::chrono::milliseconds timeout = 5s) {
  StopFlag stop;
  StopAfter guard(stop, timeout);
  return stage.produce(stop.ctx, payload);
}
}  // namespace

TEST(NatsJetStreamSourceTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_nats_jetstream_source();
  EXPECT_EQ(stage->name(), "nats_jetstream_source");
  flowpipe_destroy_stage_nats_jetstream_source(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_nats_jetstream_source(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(NatsJetStreamSourceTest, RejectsInvalidConfigAndUnreachableServer) {
  NatsJetStreamSource stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
  EXPECT_FALSE(stage.configure(SourceConfig(UnreachableNatsUrl(), "s")));
}

TEST(NatsJetStreamSourceTest, ProduceWithoutConfigureThrows) {
  NatsJetStreamSource stage;
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  EXPECT_THROW(stage.produce(ctx, payload), std::runtime_error);
}

TEST(NatsJetStreamSourceTest, SubscribeWithoutStreamFails) {
  FPSP_REQUIRE_NATS();
  NatsJetStreamSource stage;
  EXPECT_FALSE(stage.configure(SourceConfig(NatsUrl(), UniqueName("fpsp.js.nostream"))));
}

TEST(NatsJetStreamSourceTest, ConsumesAndAcksStoredMessages) {
  FPSP_REQUIRE_NATS();
  const std::string stream = UniqueName("FPSP_SRC");
  const std::string subject = UniqueName("fpsp.js.src");
  NatsClient client;
  client.AddStream(stream, subject);
  // Stored before the consumer exists: JetStream replays them.
  client.Publish(subject, "stored-1");
  client.Publish(subject, "stored-2");

  NatsJetStreamSource stage;
  auto config = SourceConfig(NatsUrl(), subject);
  Set(config, "stream_name", stream);
  Set(config, "durable_name", "fpsp-durable");
  ASSERT_TRUE(stage.configure(config));

  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "stored-1");
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "stored-2");

  // Idle: many poll timeouts, then a stop request ends produce().
  StopFlag stop;
  const auto start = std::chrono::steady_clock::now();
  {
    StopAfter guard(stop, 200ms);
    EXPECT_FALSE(stage.produce(stop.ctx, payload));
  }
  EXPECT_GE(std::chrono::steady_clock::now() - start, 150ms);
}

TEST(NatsJetStreamSourceTest, DefaultsAndClosedConnection) {
  FPSP_REQUIRE_NATS();
  const std::string stream = UniqueName("FPSP_CLOSED");
  const std::string subject = UniqueName("fpsp.js.closed");
  NatsClient client;
  client.AddStream(stream, subject);

  NatsJetStreamSource stage;
  Struct config;  // default poll timeout, ephemeral consumer
  Set(config, "url", NatsUrl());
  Set(config, "subject", subject);
  ASSERT_TRUE(stage.configure(config));
  ASSERT_TRUE(stage.configure(config));  // reconfigure replaces everything

  client.Publish(subject, "");
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(payload.size, 0u);

  natsConnection_Close(stage.connection_);
  StopFlag stop;
  StopAfter guard(stop, 5s);
  EXPECT_THROW(stage.produce(stop.ctx, payload), std::runtime_error);
}
