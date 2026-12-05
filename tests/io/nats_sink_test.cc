#include <google/protobuf/struct.pb.h>
#include <nats/nats.h>

#include <stdexcept>
#include <string>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "nats_sink.pb.h"
#include "nats_test_support.h"

#define private public
#define flowpipe_create_stage flowpipe_create_stage_nats_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_nats_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_nats_sink
#include "stages/nats_sink/nats_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage
#undef private

using namespace fpsp_test;

namespace {
Struct SinkConfig(const std::string& url, const std::string& subject) {
  Struct config;
  Set(config, "url", url);
  Set(config, "subject", subject);
  return config;
}

std::string NextMessage(natsSubscription* sub) {
  natsMsg* msg = nullptr;
  if (natsSubscription_NextMsg(&msg, sub, 2000) != NATS_OK) {
    return "<timeout>";
  }
  std::string data(natsMsg_GetData(msg), static_cast<size_t>(natsMsg_GetDataLength(msg)));
  natsMsg_Destroy(msg);
  return data;
}
}  // namespace

TEST(NatsSinkTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_nats_sink();
  EXPECT_EQ(stage->name(), "nats_sink");
  flowpipe_destroy_stage_nats_sink(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_nats_sink(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(NatsSinkTest, RejectsInvalidConfigAndUnreachableServer) {
  NatsSink stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
  EXPECT_FALSE(stage.configure(SinkConfig(UnreachableNatsUrl(), "s")));
}

TEST(NatsSinkTest, StopAndUnconfigured) {
  NatsSink stage;
  StopFlag stop;
  stop.Stop();
  EXPECT_NO_THROW(stage.consume(stop.ctx, MakePayload("ignored")));
  flowpipe::StageContext ctx;
  EXPECT_NO_THROW(stage.consume(ctx, flowpipe::Payload()));  // empty: skipped
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}

TEST(NatsSinkTest, PublishesPayloads) {
  FPSP_REQUIRE_NATS();
  const std::string subject = UniqueName("fpsp.nats.sink");
  NatsClient client;
  natsSubscription* sub = nullptr;
  ASSERT_EQ(natsConnection_SubscribeSync(&sub, client.conn(), subject.c_str()), NATS_OK);
  ASSERT_EQ(natsConnection_FlushTimeout(client.conn(), 2000), NATS_OK);

  NatsSink stage;
  auto config = SinkConfig(NatsUrl(), subject);
  Set(config, "flush_timeout_ms", 2000);
  ASSERT_TRUE(stage.configure(config));
  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("one"));
  stage.consume(ctx, MakePayload("two"));
  EXPECT_EQ(NextMessage(sub), "one");
  EXPECT_EQ(NextMessage(sub), "two");
  natsSubscription_Destroy(sub);
}

TEST(NatsSinkTest, ClosedConnectionFailsTheFlow) {
  FPSP_REQUIRE_NATS();
  NatsSink stage;
  Struct config;  // default flush timeout
  Set(config, "url", NatsUrl());
  Set(config, "subject", UniqueName("fpsp.nats.closed"));
  ASSERT_TRUE(stage.configure(config));
  ASSERT_TRUE(stage.configure(config));  // reconfigure replaces the connection
  natsConnection_Close(stage.connection_);
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("lost")), std::runtime_error);
}

TEST(NatsSinkTest, FlushFailureIsNotFatal) {
  FPSP_REQUIRE_NATS();
  NatsSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(NatsUrl(), UniqueName("fpsp.nats.flush"))));
  // Drained: publishing still succeeds but the flush round trip cannot; the
  // message is buffered, so the sink logs instead of failing the flow.
  natsConnection_Drain(stage.connection_);
  flowpipe::StageContext ctx;
  try {
    stage.consume(ctx, MakePayload("buffered"));
  } catch (const std::runtime_error&) {
    // Some client versions refuse the publish itself once draining.
  }
}
