#include <google/protobuf/struct.pb.h>
#include <hiredis/hiredis.h>

#include <stdexcept>
#include <string>
#include <vector>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "redis_client.h"
#include "redis_stream_sink.pb.h"
#include "redis_test_support.h"

#define private public
#define flowpipe_create_stage flowpipe_create_stage_redis_stream_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_redis_stream_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_redis_stream_sink
#include "stages/redis_stream_sink/redis_stream_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage
#undef private

using namespace fpsp_test;

namespace {
Struct SinkConfig(const std::string& stream) {
  Struct config = RedisConfig();
  Set(config, "stream", stream);
  return config;
}

struct Entry {
  std::string id;
  std::string field;
  std::string value;
};

std::vector<Entry> ReadStream(RedisClient& client, const std::string& stream) {
  std::vector<Entry> entries;
  auto* reply =
      static_cast<redisReply*>(redisCommand(client.get(), "XRANGE %s - +", stream.c_str()));
  EXPECT_NE(reply, nullptr);
  if (reply != nullptr && reply->type == REDIS_REPLY_ARRAY) {
    for (size_t i = 0; i < reply->elements; ++i) {
      const redisReply* entry = reply->element[i];
      const redisReply* fields = entry->element[1];
      entries.push_back({std::string(entry->element[0]->str, entry->element[0]->len),
                         std::string(fields->element[0]->str, fields->element[0]->len),
                         std::string(fields->element[1]->str, fields->element[1]->len)});
    }
  }
  freeReplyObject(reply);
  return entries;
}
}  // namespace

TEST(RedisStreamSinkTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_redis_stream_sink();
  EXPECT_EQ(stage->name(), "redis_stream_sink");
  flowpipe_destroy_stage_redis_stream_sink(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_redis_stream_sink(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(RedisStreamSinkTest, RejectsInvalidConfigAndUnreachableServer) {
  RedisStreamSink stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
  auto unreachable = UnreachableRedisConfig();
  Set(unreachable, "stream", "s");
  EXPECT_FALSE(stage.configure(unreachable));
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}

TEST(RedisStreamSinkTest, StopEmptyAndUnconfigured) {
  RedisStreamSink stage;
  StopFlag stop;
  stop.Stop();
  EXPECT_NO_THROW(stage.consume(stop.ctx, MakePayload("ignored")));
  flowpipe::StageContext ctx;
  EXPECT_NO_THROW(stage.consume(ctx, flowpipe::Payload()));
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}

TEST(RedisStreamSinkTest, AppendsEntriesWithDefaultField) {
  FPSP_REQUIRE_REDIS();
  const std::string stream = UniqueName("fpsp-xadd");
  RedisStreamSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(stream)));
  flowpipe::StageContext ctx;
  const std::string binary("x\0y", 3);
  stage.consume(ctx, MakePayload(binary));
  stage.consume(ctx, MakePayload("second"));

  RedisClient client;
  auto entries = ReadStream(client, stream);
  ASSERT_EQ(entries.size(), 2u);
  EXPECT_EQ(entries[0].field, "data");
  EXPECT_EQ(entries[0].value, binary);
  EXPECT_EQ(entries[1].value, "second");
  client.Command("DEL %s", stream.c_str());
}

TEST(RedisStreamSinkTest, TrimsAndUsesCustomFieldAndId) {
  FPSP_REQUIRE_REDIS();
  RedisClient client;
  flowpipe::StageContext ctx;
  for (bool approx : {false, true}) {
    const std::string stream = UniqueName("fpsp-xadd-trim");
    RedisStreamSink stage;
    auto config = SinkConfig(stream);
    Set(config, "maxlen", 2);
    Set(config, "maxlen_approx", approx);
    Set(config, "field_name", "body");
    Set(config, "command_timeout_ms", 1000);
    ASSERT_TRUE(stage.configure(config));
    for (int i = 0; i < 5; ++i) {
      stage.consume(ctx, MakePayload("v" + std::to_string(i)));
    }
    auto entries = ReadStream(client, stream);
    ASSERT_FALSE(entries.empty());
    EXPECT_EQ(entries.back().field, "body");
    EXPECT_EQ(entries.back().value, "v4");
    if (!approx) {
      EXPECT_EQ(entries.size(), 2u);
    }
    client.Command("DEL %s", stream.c_str());
  }

  const std::string stream = UniqueName("fpsp-xadd-id");
  RedisStreamSink stage;
  auto config = SinkConfig(stream);
  Set(config, "id", "5-1");
  ASSERT_TRUE(stage.configure(config));
  stage.consume(ctx, MakePayload("explicit"));
  auto entries = ReadStream(client, stream);
  ASSERT_EQ(entries.size(), 1u);
  EXPECT_EQ(entries[0].id, "5-1");
  // The same explicit id again is rejected by Redis: an error, not a drop.
  EXPECT_THROW(stage.consume(ctx, MakePayload("duplicate")), std::runtime_error);
  client.Command("DEL %s", stream.c_str());
}

TEST(RedisStreamSinkTest, WrongTypeKeyThrows) {
  FPSP_REQUIRE_REDIS();
  const std::string key = UniqueName("fpsp-not-a-stream");
  RedisClient client;
  client.Command("SET %s plain", key.c_str());
  RedisStreamSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(key)));
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
  client.Command("DEL %s", key.c_str());
}

TEST(RedisStreamSinkTest, ReconnectsOnceAfterConnectionLoss) {
  FPSP_REQUIRE_REDIS();
  const std::string stream = UniqueName("fpsp-xadd-reconnect");
  RedisStreamSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(stream)));
  {
    RedisClient admin;
    admin.KillOtherClients();
  }
  flowpipe::StageContext ctx;
  EXPECT_NO_THROW(stage.consume(ctx, MakePayload("after-reconnect")));
  RedisClient client;
  auto entries = ReadStream(client, stream);
  ASSERT_EQ(entries.size(), 1u);
  EXPECT_EQ(entries[0].value, "after-reconnect");
  client.Command("DEL %s", stream.c_str());
}

TEST(RedisStreamSinkTest, FailedReconnectThrows) {
  FPSP_REQUIRE_REDIS();
  RedisStreamSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(UniqueName("fpsp-xadd-gone"))));
  stage.config_.set_host("127.0.0.1");
  stage.config_.set_port(FreePort(SOCK_STREAM));
  {
    RedisClient admin;
    admin.KillOtherClients();
  }
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("lost")), std::runtime_error);
}
