#include "redis_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_redis_stream_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_redis_stream_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_redis_stream_source
#include "stages/redis_stream_source/redis_stream_source.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;
using namespace std::chrono_literals;

namespace {
Struct SourceConfig(const std::string& stream) {
  Struct config = RedisConfig();
  Set(config, "stream", stream);
  Set(config, "block_timeout_ms", 50);
  return config;
}

bool ProduceWithin(RedisStreamSource& stage, flowpipe::Payload& payload,
                   std::chrono::milliseconds timeout = 5s) {
  StopFlag stop;
  StopAfter guard(stop, timeout);
  return stage.produce(stop.ctx, payload);
}

void XAdd(RedisClient& client, const std::string& stream, const std::string& field,
          const std::string& value) {
  client.Command("XADD %s * %s %b", stream.c_str(), field.c_str(), value.data(), value.size());
}
}  // namespace

TEST(RedisStreamSourceTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_redis_stream_source();
  EXPECT_EQ(stage->name(), "redis_stream_source");
  flowpipe_destroy_stage_redis_stream_source(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_redis_stream_source(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(RedisStreamSourceTest, RejectsInvalidConfig) {
  RedisStreamSource stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
}

TEST(RedisStreamSourceTest, ProduceWithoutConfigureThrows) {
  RedisStreamSource stage;
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  EXPECT_THROW(stage.produce(ctx, payload), std::runtime_error);
}

TEST(RedisStreamSourceTest, UnreachableServerIsRetriedUntilStop) {
  RedisStreamSource stage;
  auto config = UnreachableRedisConfig();
  Set(config, "stream", "s");
  Set(config, "block_timeout_ms", 30);
  EXPECT_FALSE(stage.configure(config));
  StopFlag stop;
  flowpipe::Payload payload;
  StopAfter guard(stop, 200ms);
  EXPECT_FALSE(stage.produce(stop.ctx, payload));
}

TEST(RedisStreamSourceTest, ReadsFromStartIdInOrder) {
  FPSP_REQUIRE_REDIS();
  const std::string stream = UniqueName("fpsp-xread");
  RedisClient client;
  XAdd(client, stream, "data", "first");
  XAdd(client, stream, "data", std::string("bin\0ary", 7));

  RedisStreamSource stage;
  auto config = SourceConfig(stream);
  Set(config, "start_id", "0");
  Set(config, "count", 10);
  ASSERT_TRUE(stage.configure(config));
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "first");
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), std::string("bin\0ary", 7));
  client.Command("DEL %s", stream.c_str());
}

TEST(RedisStreamSourceTest, DollarStartSkipsHistoryButMissesNothingAfterConfigure) {
  FPSP_REQUIRE_REDIS();
  const std::string stream = UniqueName("fpsp-xread-tail");
  RedisClient client;
  XAdd(client, stream, "data", "history");

  RedisStreamSource stage;
  ASSERT_TRUE(stage.configure(SourceConfig(stream)));  // start_id defaults to $
  // Added after configure but before the first XREAD: with "$" re-sent on
  // each call this entry used to be skipped.
  XAdd(client, stream, "data", "new-1");
  XAdd(client, stream, "data", "new-2");
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "new-1");
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "new-2");
  client.Command("DEL %s", stream.c_str());

  // "$" on a stream that does not exist yet reads it from the beginning.
  const std::string fresh = UniqueName("fpsp-xread-fresh");
  RedisStreamSource fresh_stage;
  ASSERT_TRUE(fresh_stage.configure(SourceConfig(fresh)));
  XAdd(client, fresh, "data", "very-first");
  ASSERT_TRUE(ProduceWithin(fresh_stage, payload));
  EXPECT_EQ(ToString(payload), "very-first");
  client.Command("DEL %s", fresh.c_str());
}

TEST(RedisStreamSourceTest, FieldNameSelectsFieldAndSkipsEntriesWithoutIt) {
  FPSP_REQUIRE_REDIS();
  const std::string stream = UniqueName("fpsp-xread-field");
  RedisClient client;
  XAdd(client, stream, "other", "skip-me");
  client.Command("XADD %s * meta m body wanted", stream.c_str());

  RedisStreamSource stage;
  auto config = SourceConfig(stream);
  Set(config, "start_id", "0-0");
  Set(config, "field_name", "body");
  ASSERT_TRUE(stage.configure(config));
  flowpipe::Payload payload;
  // The first entry has no "body": the source moves past it instead of
  // re-reading it forever.
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "wanted");
  client.Command("DEL %s", stream.c_str());
}

TEST(RedisStreamSourceTest, IdleBlockTimeoutDoesNotEndStream) {
  FPSP_REQUIRE_REDIS();
  const std::string stream = UniqueName("fpsp-xread-idle");
  RedisStreamSource stage;
  Struct config = RedisConfig();
  Set(config, "stream", stream);  // default block timeout (1000ms)
  ASSERT_TRUE(stage.configure(config));
  Struct fast = SourceConfig(stream);
  ASSERT_TRUE(stage.configure(fast));  // reconfigure replaces the connection

  StopFlag stop;
  const auto start = std::chrono::steady_clock::now();
  flowpipe::Payload payload;
  {
    StopAfter guard(stop, 250ms);
    EXPECT_FALSE(stage.produce(stop.ctx, payload));
  }
  EXPECT_GE(std::chrono::steady_clock::now() - start, 200ms);

  RedisClient client;
  XAdd(client, stream, "data", "after-idle");
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "after-idle");
  client.Command("DEL %s", stream.c_str());
}

TEST(RedisStreamSourceTest, ReconnectsAfterConnectionLoss) {
  FPSP_REQUIRE_REDIS();
  const std::string stream = UniqueName("fpsp-xread-reconnect");
  RedisStreamSource stage;
  ASSERT_TRUE(stage.configure(SourceConfig(stream)));
  RedisClient client;
  client.KillOtherClients();
  XAdd(client, stream, "data", "after-reconnect");
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "after-reconnect");
  client.Command("DEL %s", stream.c_str());
}

TEST(RedisStreamSourceTest, WrongTypeKeyFails) {
  FPSP_REQUIRE_REDIS();
  const std::string key = UniqueName("fpsp-not-a-stream");
  RedisClient client;
  client.Command("SET %s plain", key.c_str());
  {
    // "$" resolution reads the key at configure time.
    RedisStreamSource stage;
    EXPECT_FALSE(stage.configure(SourceConfig(key)));
  }
  {
    RedisStreamSource stage;
    auto config = SourceConfig(key);
    Set(config, "start_id", "0");
    ASSERT_TRUE(stage.configure(config));
    flowpipe::Payload payload;
    StopFlag stop;
    StopAfter guard(stop, 5s);
    EXPECT_THROW(stage.produce(stop.ctx, payload), std::runtime_error);
  }
  client.Command("DEL %s", key.c_str());
}
