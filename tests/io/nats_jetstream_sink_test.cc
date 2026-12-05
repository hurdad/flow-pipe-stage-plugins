#include <google/protobuf/struct.pb.h>
#include <nats/nats.h>

#include <stdexcept>
#include <string>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "nats_jetstream_sink.pb.h"
#include "nats_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_nats_jetstream_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_nats_jetstream_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_nats_jetstream_sink
#include "stages/nats_jetstream_sink/nats_jetstream_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;

namespace {
Struct SinkConfig(const std::string& url, const std::string& subject) {
  Struct config;
  if (!url.empty()) {
    Set(config, "url", url);
  }
  Set(config, "subject", subject);
  return config;
}
}  // namespace

TEST(NatsJetStreamSinkTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_nats_jetstream_sink();
  EXPECT_EQ(stage->name(), "nats_jetstream_sink");
  flowpipe_destroy_stage_nats_jetstream_sink(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_nats_jetstream_sink(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(NatsJetStreamSinkTest, RejectsInvalidConfigAndUnreachableServer) {
  NatsJetStreamSink stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
  EXPECT_FALSE(stage.configure(SinkConfig(UnreachableNatsUrl(), "s")));
}

TEST(NatsJetStreamSinkTest, StopAndUnconfigured) {
  NatsJetStreamSink stage;
  StopFlag stop;
  stop.Stop();
  EXPECT_NO_THROW(stage.consume(stop.ctx, MakePayload("ignored")));
  flowpipe::StageContext ctx;
  EXPECT_NO_THROW(stage.consume(ctx, flowpipe::Payload()));
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}

TEST(NatsJetStreamSinkTest, PublishesIntoStream) {
  FPSP_REQUIRE_NATS();
  const std::string stream = UniqueName("FPSP_SINK");
  const std::string subject = UniqueName("fpsp.js.sink");
  NatsClient client;
  client.AddStream(stream, subject);

  NatsJetStreamSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(NatsUrl(), subject)));
  ASSERT_TRUE(stage.configure(SinkConfig(NatsUrl(), subject)));  // reconfigure
  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("stored-1"));
  stage.consume(ctx, MakePayload("stored-2"));
  EXPECT_EQ(client.StreamMessages(stream), 2u);
}

TEST(NatsJetStreamSinkTest, UnackedPublishFailsTheFlow) {
  FPSP_REQUIRE_NATS();
  // No stream captures this subject: js_Publish gets no ack.
  NatsJetStreamSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(NatsUrl(), UniqueName("fpsp.js.nostream"))));
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("unstored")), std::runtime_error);
}
