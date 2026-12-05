#include <google/protobuf/struct.pb.h>
#include <hiredis/hiredis.h>

#include <stdexcept>
#include <string>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "redis_client.h"
#include "redis_pubsub_sink.pb.h"
#include "redis_test_support.h"

// Fault injection rewrites the stage's config to make a reconnect fail.
#define private public
#define flowpipe_create_stage flowpipe_create_stage_redis_pubsub_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_redis_pubsub_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_redis_pubsub_sink
#include "stages/redis_pubsub_sink/redis_pubsub_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage
#undef private

using namespace fpsp_test;
using namespace std::chrono_literals;

namespace {
Struct SinkConfig(const std::string& channel) {
  Struct config = RedisConfig();
  Set(config, "channel", channel);
  return config;
}

// A raw subscriber for checking what the sink published.
class Subscriber {
 public:
  explicit Subscriber(const std::string& channel) {
    std::string reply = client_.Command("SUBSCRIBE %s", channel.c_str());
    (void)reply;
  }
  std::string Next() {
    void* reply_ptr = nullptr;
    if (redisGetReply(client_.get(), &reply_ptr) != REDIS_OK) {
      return "<error>";
    }
    auto* reply = static_cast<redisReply*>(reply_ptr);
    std::string out = "<unexpected>";
    if (reply->type == REDIS_REPLY_ARRAY && reply->elements == 3) {
      out.assign(reply->element[2]->str, reply->element[2]->len);
    }
    freeReplyObject(reply);
    return out;
  }

 private:
  RedisClient client_;
};
}  // namespace

TEST(RedisPubSubSinkTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_redis_pubsub_sink();
  EXPECT_EQ(stage->name(), "redis_pubsub_sink");
  flowpipe_destroy_stage_redis_pubsub_sink(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_redis_pubsub_sink(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(RedisPubSubSinkTest, RejectsInvalidConfigAndUnreachableServer) {
  RedisPubSubSink stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
  auto unreachable = UnreachableRedisConfig();
  Set(unreachable, "channel", "c");
  EXPECT_FALSE(stage.configure(unreachable));
  // The connection is still down when a payload arrives: reconnect fails.
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}

TEST(RedisPubSubSinkTest, StopEmptyAndUnconfigured) {
  RedisPubSubSink stage;
  StopFlag stop;
  stop.Stop();
  EXPECT_NO_THROW(stage.consume(stop.ctx, MakePayload("ignored")));
  flowpipe::StageContext ctx;
  EXPECT_NO_THROW(stage.consume(ctx, flowpipe::Payload()));
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}

TEST(RedisPubSubSinkTest, PublishesPayloads) {
  FPSP_REQUIRE_REDIS();
  const std::string channel = UniqueName("fpsp-pubsink");
  Subscriber subscriber(channel);
  RedisPubSubSink stage;
  auto config = SinkConfig(channel);
  Set(config, "command_timeout_ms", 1000);
  ASSERT_TRUE(stage.configure(config));
  flowpipe::StageContext ctx;
  const std::string binary("a\0b", 3);
  stage.consume(ctx, MakePayload(binary));
  stage.consume(ctx, MakePayload("second"));
  EXPECT_EQ(subscriber.Next(), binary);
  EXPECT_EQ(subscriber.Next(), "second");
}

TEST(RedisPubSubSinkTest, ReconnectsOnceAfterConnectionLoss) {
  FPSP_REQUIRE_REDIS();
  const std::string channel = UniqueName("fpsp-pubsink-reconnect");
  RedisPubSubSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(channel)));
  {
    RedisClient admin;
    admin.KillOtherClients();
  }
  Subscriber subscriber(channel);
  flowpipe::StageContext ctx;
  EXPECT_NO_THROW(stage.consume(ctx, MakePayload("after-reconnect")));
  EXPECT_EQ(subscriber.Next(), "after-reconnect");
}

TEST(RedisPubSubSinkTest, FailedReconnectThrows) {
  FPSP_REQUIRE_REDIS();
  RedisPubSubSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(UniqueName("fpsp-pubsink-gone"))));
  // The server "moves away": the connection drops and cannot be re-made.
  stage.config_.set_port(FreePort(SOCK_STREAM));
  stage.config_.set_host("127.0.0.1");
  {
    RedisClient admin;
    admin.KillOtherClients();
  }
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("lost")), std::runtime_error);
}

TEST(RedisPubSubSinkTest, ErrorReplyThrows) {
  FPSP_REQUIRE_REDIS();
  // A user that may not PUBLISH: Redis answers NOPERM.
  const std::string user = UniqueName("fpsp-nopub");
  RedisClient admin;
  ASSERT_EQ(admin.Command("ACL SETUSER %s on >secret ~* &* +@all -publish", user.c_str()), "OK");
  RedisPubSubSink stage;
  auto config = SinkConfig("fpsp-denied");
  Set(config, "username", user);
  Set(config, "password", "secret");
  ASSERT_TRUE(stage.configure(config));
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("denied")), std::runtime_error);
  admin.Command("ACL DELUSER %s", user.c_str());
}
