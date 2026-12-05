// nats_sink when the server stays down longer than the client's reconnect
// limit. Takes about two minutes: labelled "slow" in tests/io/CMakeLists.txt.

#include <google/protobuf/struct.pb.h>
#include <nats/nats.h>

#include <stdexcept>
#include <string>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "nats_server_process.h"
#include "nats_sink.pb.h"

#define flowpipe_create_stage flowpipe_create_stage_nats_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_nats_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_nats_sink
#include "stages/nats_sink/nats_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;
using namespace std::chrono_literals;

namespace {
Struct SinkConfig(const std::string& url, const std::string& subject) {
  Struct config;
  Set(config, "url", url);
  Set(config, "subject", subject);
  Set(config, "flush_timeout_ms", 200);
  return config;
}

}  // namespace

// nats.c defaults (MaxReconnect 60, ReconnectWait 2 s): once the client gives
// up the connection is closed, publish fails and consume() throws (the
// payload cannot be delivered).
TEST(NatsSinkOutageTest, LongOutageExhaustsReconnectsAndThrows) {
  FPSP_REQUIRE_NATS_SERVER_BINARY();
  NatsServerProcess server;
  ASSERT_NO_FATAL_FAILURE(server.Start());

  NatsSink stage;
  auto config = SinkConfig(server.url(), UniqueName("fpsp.outage.sink"));
  Set(config, "flush_timeout_ms", 50);
  ASSERT_TRUE(stage.configure(config));
  server.Stop();

  const auto start = std::chrono::steady_clock::now();
  flowpipe::StageContext ctx;
  bool threw = false;
  int consumed = 0;
  while (!threw && SecondsSince(start) < 290) {
    try {
      stage.consume(ctx, MakePayload("lost-" + std::to_string(consumed++)));
    } catch (const std::runtime_error& e) {
      threw = true;
      std::cout << "nats_sink threw after " << SecondsSince(start) << " s (" << consumed
                << " payloads consumed): " << e.what() << "\n";
    }
    if (!threw) {
      std::this_thread::sleep_for(1s);
    }
  }
  EXPECT_TRUE(threw);
}
