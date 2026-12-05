// nats_sink against a private nats-server that is stopped and restarted.
// A file-backed JetStream stream capturing the sink's subject is the
// receiver: it survives the restart, so what the sink delivers after
// reconnecting is observed regardless of which client reconnects first.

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

std::string StreamName() {
  std::string name = UniqueName("FPSP_SINK");
  for (char& c : name) {
    if (c == '-') {
      c = '_';
    }
  }
  return name;
}
}  // namespace

// Payloads consumed while the server is down: publish succeeds into the
// client's reconnect buffer, the flush times out and is only logged, and the
// buffered payloads are delivered once the connection is re-established.
// Payloads consumed after the restart are delivered as usual.
TEST(NatsSinkReconnectTest, BuffersDuringOutageAndDeliversAfterRestart) {
  FPSP_REQUIRE_NATS_SERVER_BINARY();
  NatsServerProcess server;
  ASSERT_NO_FATAL_FAILURE(server.Start());
  const std::string subject = UniqueName("fpsp.reconnect.sink");
  const std::string stream = StreamName();
  {
    NatsConn admin(server.url());
    admin.AddStream(stream, subject);
  }

  NatsSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(server.url(), subject)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("before"));

  server.Stop();
  // Flush failure while the server is down is not fatal.
  const auto outage = std::chrono::steady_clock::now();
  EXPECT_NO_THROW(stage.consume(ctx, MakePayload("during-1")));
  EXPECT_NO_THROW(stage.consume(ctx, MakePayload("during-2")));
  EXPECT_LT(SecondsSince(outage), 5.0) << "flush_timeout_ms must bound consume()";

  ASSERT_NO_FATAL_FAILURE(server.Start());
  stage.consume(ctx, MakePayload("after-1"));
  stage.consume(ctx, MakePayload("after-2"));

  NatsConn admin(server.url());
  const std::vector<std::string> expected = {"before", "during-1", "during-2", "after-1",
                                             "after-2"};
  EXPECT_TRUE(WaitFor([&] { return admin.StreamMessages(stream) >= 5; }, 20s))
      << "stored " << admin.StreamMessages(stream);
  EXPECT_EQ(admin.StreamContents(stream), expected);
}
