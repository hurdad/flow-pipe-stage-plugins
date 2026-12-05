#include "redis_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_redis_pubsub_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_redis_pubsub_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_redis_pubsub_source
#include "stages/redis_pubsub_source/redis_pubsub_source.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;
using namespace std::chrono_literals;

namespace {
Struct SourceConfig(const std::string& channel) {
  Struct config = RedisConfig();
  Set(config, "channel", channel);
  Set(config, "poll_timeout_ms", 20);
  return config;
}

// Publishes payload on channel every 20ms until stopped: a subscriber that
// is (re)connecting at an unknown moment still gets one.
class RepeatingPublisher {
 public:
  RepeatingPublisher(std::string channel, std::string payload)
      : thread_([this, channel = std::move(channel), payload = std::move(payload)] {
          RedisClient client;
          while (!stop_) {
            client.Command("PUBLISH %s %b", channel.c_str(), payload.data(), payload.size());
            std::this_thread::sleep_for(20ms);
          }
        }) {}
  ~RepeatingPublisher() {
    stop_ = true;
    thread_.join();
  }

 private:
  std::atomic<bool> stop_{false};
  std::thread thread_;
};

bool ProduceWithin(RedisPubSubSource& stage, flowpipe::Payload& payload,
                   std::chrono::milliseconds timeout = 5s) {
  StopFlag stop;
  StopAfter guard(stop, timeout);
  return stage.produce(stop.ctx, payload);
}
}  // namespace

TEST(RedisPubSubSourceTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_redis_pubsub_source();
  EXPECT_EQ(stage->name(), "redis_pubsub_source");
  flowpipe_destroy_stage_redis_pubsub_source(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_redis_pubsub_source(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(RedisPubSubSourceTest, RejectsInvalidConfig) {
  RedisPubSubSource stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));  // no channel
}

TEST(RedisPubSubSourceTest, ProduceWithoutConfigureThrows) {
  RedisPubSubSource stage;
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  EXPECT_THROW(stage.produce(ctx, payload), std::runtime_error);
}

TEST(RedisPubSubSourceTest, UnreachableServerIsRetriedUntilStop) {
  RedisPubSubSource stage;
  auto config = UnreachableRedisConfig();
  Set(config, "channel", "c");
  Set(config, "poll_timeout_ms", 30);
  EXPECT_FALSE(stage.configure(config));

  // produce() keeps trying to connect (it does not end the stream) until a
  // stop request.
  StopFlag stop;
  flowpipe::Payload payload;
  StopAfter guard(stop, 200ms);
  EXPECT_FALSE(stage.produce(stop.ctx, payload));
}

TEST(RedisPubSubSourceTest, ReceivesPublishedMessages) {
  FPSP_REQUIRE_REDIS();
  const std::string channel = UniqueName("fpsp-pubsub");
  RedisPubSubSource stage;
  ASSERT_TRUE(stage.configure(SourceConfig(channel)));

  RedisClient client;
  const std::string binary("bin\0ary", 7);
  client.Command("PUBLISH %s %b", channel.c_str(), binary.data(), binary.size());
  client.Command("PUBLISH %s %b", channel.c_str(), "", static_cast<size_t>(0));
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), binary);
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(payload.size, 0u);
}

TEST(RedisPubSubSourceTest, IdlePollTimeoutDoesNotEndStream) {
  FPSP_REQUIRE_REDIS();
  const std::string channel = UniqueName("fpsp-idle");
  RedisPubSubSource stage;
  ASSERT_TRUE(stage.configure(SourceConfig(channel)));

  StopFlag stop;
  const auto start = std::chrono::steady_clock::now();
  flowpipe::Payload payload;
  {
    StopAfter guard(stop, 250ms);
    EXPECT_FALSE(stage.produce(stop.ctx, payload));
  }
  EXPECT_GE(std::chrono::steady_clock::now() - start, 200ms);

  // The connection survived the idle polls.
  RepeatingPublisher publisher(channel, "after-idle");
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "after-idle");
}

TEST(RedisPubSubSourceTest, ReconnectsAndResubscribesAfterConnectionLoss) {
  FPSP_REQUIRE_REDIS();
  const std::string channel = UniqueName("fpsp-reconnect");
  RedisPubSubSource stage;
  auto config = SourceConfig(channel);
  Set(config, "database", 1);  // exercises SELECT on every (re)connect
  ASSERT_TRUE(stage.configure(config));

  RedisClient admin;
  admin.KillOtherClients();

  RepeatingPublisher publisher(channel, "after-reconnect");
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "after-reconnect");
}

TEST(RedisPubSubSourceTest, AuthenticationFailuresRejectConfig) {
  FPSP_REQUIRE_REDIS();
  RedisPubSubSource stage;
  auto username_only = SourceConfig("c");
  Set(username_only, "username", "someone");
  EXPECT_FALSE(stage.configure(username_only));

  auto wrong_password = SourceConfig("c");
  Set(wrong_password, "password", "wrong");
  EXPECT_FALSE(stage.configure(wrong_password));

  auto wrong_user = SourceConfig("c");
  Set(wrong_user, "username", "nobody");
  Set(wrong_user, "password", "wrong");
  EXPECT_FALSE(stage.configure(wrong_user));

  auto bad_database = SourceConfig("c");
  Set(bad_database, "database", 100000);
  EXPECT_FALSE(stage.configure(bad_database));
}

TEST(RedisPubSubSourceTest, SubscribeDeniedRejectsConfig) {
  FPSP_REQUIRE_REDIS();
  // A user without channel permissions: SUBSCRIBE answers NOPERM.
  const std::string user = UniqueName("fpsp-nosub");
  RedisClient admin;
  ASSERT_EQ(admin.Command("ACL SETUSER %s on >secret ~* resetchannels +@all", user.c_str()), "OK");
  RedisPubSubSource stage;
  auto config = SourceConfig("fpsp-denied");
  Set(config, "username", user);
  Set(config, "password", "secret");
  EXPECT_FALSE(stage.configure(config));
  admin.Command("ACL DELUSER %s", user.c_str());
}
