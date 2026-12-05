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
#include "nats_test_support.h"

// Fault injection needs the stage's connection handle; every header the
// stage uses is already included above, so only the stage class is affected.
#define private public
#define flowpipe_create_stage flowpipe_create_stage_nats_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_nats_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_nats_source
#include "stages/nats_source/nats_source.cc"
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

bool ProduceWithin(NatsSource& stage, flowpipe::Payload& payload,
                   std::chrono::milliseconds timeout = 5s) {
  StopFlag stop;
  StopAfter guard(stop, timeout);
  return stage.produce(stop.ctx, payload);
}
}  // namespace

TEST(NatsSourceTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_nats_source();
  EXPECT_EQ(stage->name(), "nats_source");
  flowpipe_destroy_stage_nats_source(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_nats_source(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(NatsSourceTest, RejectsInvalidConfigAndUnreachableServer) {
  NatsSource stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));  // no subject
  EXPECT_FALSE(stage.configure(SourceConfig(UnreachableNatsUrl(), "s")));
}

TEST(NatsSourceTest, ProduceWithoutConfigureThrows) {
  NatsSource stage;
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  EXPECT_THROW(stage.produce(ctx, payload), std::runtime_error);
}

TEST(NatsSourceTest, ReceivesPublishedMessages) {
  FPSP_REQUIRE_NATS();
  const std::string subject = UniqueName("fpsp.nats.src");
  NatsSource stage;
  ASSERT_TRUE(stage.configure(SourceConfig(NatsUrl(), subject)));

  NatsClient client;
  client.Publish(subject, "hello");
  client.Publish(subject, "");
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "hello");
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(payload.size, 0u);
}

TEST(NatsSourceTest, QueueGroupAndDefaultPollTimeout) {
  FPSP_REQUIRE_NATS();
  const std::string subject = UniqueName("fpsp.nats.queue");
  NatsSource stage;
  Struct config;
  Set(config, "url", NatsUrl());
  Set(config, "subject", subject);
  Set(config, "queue_group", "workers");
  ASSERT_TRUE(stage.configure(config));
  // Reconfiguring replaces the subscription.
  ASSERT_TRUE(stage.configure(config));

  NatsClient client;
  client.Publish(subject, "for-the-group");
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "for-the-group");
}

TEST(NatsSourceTest, IdlePollTimeoutDoesNotEndStream) {
  FPSP_REQUIRE_NATS();
  const std::string subject = UniqueName("fpsp.nats.idle");
  NatsSource stage;
  ASSERT_TRUE(stage.configure(SourceConfig(NatsUrl(), subject)));

  StopFlag stop;
  const auto start = std::chrono::steady_clock::now();
  flowpipe::Payload payload;
  {
    StopAfter guard(stop, 200ms);
    EXPECT_FALSE(stage.produce(stop.ctx, payload));
  }
  EXPECT_GE(std::chrono::steady_clock::now() - start, 150ms);

  // A message after many idle polls is still delivered.
  NatsClient client;
  Background publisher([&] {
    std::this_thread::sleep_for(100ms);
    client.Publish(subject, "late");
  });
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "late");
}

TEST(NatsSourceTest, ClosedConnectionFailsTheFlow) {
  FPSP_REQUIRE_NATS();
  NatsSource stage;
  ASSERT_TRUE(stage.configure(SourceConfig(NatsUrl(), UniqueName("fpsp.nats.closed"))));
  // Fault injection: what the client library does once reconnects are
  // exhausted.
  natsConnection_Close(stage.connection_);
  flowpipe::Payload payload;
  StopFlag stop;
  StopAfter guard(stop, 5s);
  EXPECT_THROW(stage.produce(stop.ctx, payload), std::runtime_error);
}
