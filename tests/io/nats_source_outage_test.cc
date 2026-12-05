// nats_source when the server stays down longer than the client's reconnect
// limit. Takes about two minutes: labelled "slow" in tests/io/CMakeLists.txt.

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

}  // namespace

// nats.c defaults (MaxReconnect 60, ReconnectWait 2 s): after roughly two
// minutes without a server the connection is closed for good and produce()
// throws, so the runtime fails the flow instead of waiting forever.
TEST(NatsSourceOutageTest, LongOutageExhaustsReconnectsAndThrows) {
  FPSP_REQUIRE_NATS_SERVER_BINARY();
  NatsServerProcess server;
  ASSERT_NO_FATAL_FAILURE(server.Start());

  NatsSource stage;
  ASSERT_TRUE(stage.configure(SourceConfig(server.url(), UniqueName("fpsp.outage.src"))));
  server.Stop();

  const auto start = std::chrono::steady_clock::now();
  StopFlag stop;
  StopAfter guard(stop, 300s);
  flowpipe::Payload payload;
  bool threw = false;
  try {
    stage.produce(stop.ctx, payload);
  } catch (const std::runtime_error& e) {
    threw = true;
    std::cout << "nats_source threw after " << SecondsSince(start) << " s: " << e.what() << "\n";
  }
  EXPECT_TRUE(threw) << "produce() returned after " << SecondsSince(start) << " s";
  EXPECT_LT(SecondsSince(start), 290.0);
}
