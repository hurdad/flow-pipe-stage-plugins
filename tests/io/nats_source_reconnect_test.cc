// nats_source against a private nats-server that is stopped and restarted:
// the subscription survives a short outage (nats.c reconnects and
// re-subscribes), and an outage longer than the client's reconnect limit
// fails produce() instead of hanging the flow.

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
#include "nats_server_process.h"
#include "nats_source.pb.h"

#define flowpipe_create_stage flowpipe_create_stage_nats_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_nats_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_nats_source
#include "stages/nats_source/nats_source.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;
using namespace std::chrono_literals;

namespace {
Struct SourceConfig(const std::string& url, const std::string& subject) {
  Struct config;
  Set(config, "url", url);
  Set(config, "subject", subject);
  Set(config, "poll_timeout_ms", 50);
  return config;
}

// produce() bounded by timeout; "" when it returned false (stopped).
std::string ProduceWithin(NatsSource& stage, std::chrono::milliseconds timeout) {
  StopFlag stop;
  StopAfter guard(stop, timeout);
  flowpipe::Payload payload;
  if (!stage.produce(stop.ctx, payload)) {
    return {};
  }
  return ToString(payload);
}
}  // namespace

TEST(NatsSourceReconnectTest, ResubscribesAfterServerRestart) {
  FPSP_REQUIRE_NATS_SERVER_BINARY();
  NatsServerProcess server;
  ASSERT_NO_FATAL_FAILURE(server.Start());
  const std::string subject = UniqueName("fpsp.reconnect.src");

  NatsSource stage;
  ASSERT_TRUE(stage.configure(SourceConfig(server.url(), subject)));
  {
    NatsConn client(server.url());
    client.Publish(subject, "before");
  }
  EXPECT_EQ(ProduceWithin(stage, 5s), "before");

  server.Stop();
  // While the client reconnects, produce() keeps polling: no throw, no data.
  EXPECT_EQ(ProduceWithin(stage, 1s), "");

  ASSERT_NO_FATAL_FAILURE(server.Start());
  NatsConn client(server.url());
  // Messages published before the stage has re-subscribed are lost (core
  // NATS, at-most-once). Probe until one arrives.
  const auto start = std::chrono::steady_clock::now();
  std::string got;
  for (int i = 0; got.empty() && SecondsSince(start) < 20; ++i) {
    client.Publish(subject, "probe-" + std::to_string(i));
    got = ProduceWithin(stage, 500ms);
  }
  ASSERT_EQ(got.rfind("probe-", 0), 0u) << "no message after restart: " << got;
  std::cout << "nats_source resubscribed " << SecondsSince(start) << " s after restart\n";

  // From now on every message arrives, in order.
  client.Publish(subject, "after-1");
  client.Publish(subject, "after-2");
  std::vector<std::string> received;
  while (received.size() < 2) {
    const std::string msg = ProduceWithin(stage, 5s);
    ASSERT_FALSE(msg.empty()) << "timed out after " << received.size() << " messages";
    if (msg.rfind("probe-", 0) != 0) {
      received.push_back(msg);
    }
  }
  EXPECT_EQ(received, (std::vector<std::string>{"after-1", "after-2"}));
}
