// nats_jetstream_sink failure paths against a private nats-server: the stream
// rejects or never acknowledges the publish. The sink's contract is to throw
// (the payload was not stored) within a bounded time, never to drop silently
// or hang.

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
#include "nats_server_process.h"

#define flowpipe_create_stage flowpipe_create_stage_nats_jetstream_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_nats_jetstream_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_nats_jetstream_sink
#include "stages/nats_jetstream_sink/nats_jetstream_sink.cc"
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
  return config;
}

std::string StreamName() {
  std::string name = UniqueName("FPSP_JS");
  for (char& c : name) {
    if (c == '-') {
      c = '_';
    }
  }
  return name;
}

// consume() must throw; returns the message ("" when it did not throw).
std::string ConsumeError(NatsJetStreamSink& stage, const std::string& data) {
  flowpipe::StageContext ctx;
  try {
    stage.consume(ctx, MakePayload(data));
  } catch (const std::runtime_error& e) {
    return e.what();
  }
  return {};
}

class NatsJetStreamSinkFailureTest : public ::testing::Test {
 protected:
  void SetUp() override {
    FPSP_REQUIRE_NATS_SERVER_BINARY();
    ASSERT_NO_FATAL_FAILURE(server_.Start());
  }
  NatsServerProcess server_;
};
}  // namespace

// No stream captures the subject: the server has no responder for the
// publish request.
TEST_F(NatsJetStreamSinkFailureTest, NoStreamForSubjectThrows) {
  NatsJetStreamSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(server_.url(), UniqueName("fpsp.js.nostream"))));
  const auto start = std::chrono::steady_clock::now();
  const std::string error = ConsumeError(stage, "orphan");
  std::cout << "no stream: " << error << " (" << SecondsSince(start) << " s)\n";
  EXPECT_NE(error.find("nats_jetstream_sink publish failed"), std::string::npos) << error;
  EXPECT_LT(SecondsSince(start), 10.0);
}

// The stream is deleted while the flow runs: the next publish fails.
TEST_F(NatsJetStreamSinkFailureTest, DeletedStreamThrows) {
  const std::string subject = UniqueName("fpsp.js.deleted");
  const std::string stream = StreamName();
  NatsConn admin(server_.url());
  admin.AddStream(stream, subject);

  NatsJetStreamSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(server_.url(), subject)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("stored"));
  EXPECT_EQ(admin.StreamMessages(stream), 1);

  admin.DeleteStream(stream);
  const std::string error = ConsumeError(stage, "lost");
  std::cout << "deleted stream: " << error << "\n";
  EXPECT_NE(error.find("nats_jetstream_sink publish failed"), std::string::npos) << error;
}

// max_msgs = 1 with discard-new: the server answers the second publish with
// a JetStream API error, which the sink reports with its err_code.
TEST_F(NatsJetStreamSinkFailureTest, StreamFullWithDiscardNewThrowsWithErrCode) {
  const std::string subject = UniqueName("fpsp.js.full");
  const std::string stream = StreamName();
  NatsConn admin(server_.url());
  admin.AddStream(stream, subject, /*max_msgs=*/1, /*discard_new=*/true);

  NatsJetStreamSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(server_.url(), subject)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("first"));
  const std::string error = ConsumeError(stage, "second");
  std::cout << "stream full: " << error << "\n";
  EXPECT_NE(error.find("nats_jetstream_sink publish failed"), std::string::npos) << error;
  EXPECT_NE(error.find("err_code="), std::string::npos) << error;
  EXPECT_EQ(error.find("err_code=0)"), std::string::npos) << "expected a JetStream err_code";
  EXPECT_EQ(admin.StreamContents(stream), std::vector<std::string>{"first"});
}

// The server is frozen mid-flow (connection open, nothing answered): the ack
// never arrives and js_Publish's wait (5 s default) bounds consume().
TEST_F(NatsJetStreamSinkFailureTest, AckNeverArrivesFromFrozenServerIsBounded) {
  const std::string subject = UniqueName("fpsp.js.frozen");
  const std::string stream = StreamName();
  NatsConn admin(server_.url());
  admin.AddStream(stream, subject);

  NatsJetStreamSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(server_.url(), subject)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("stored"));

  server_.Freeze();
  const auto start = std::chrono::steady_clock::now();
  const std::string error = ConsumeError(stage, "unacked");
  const double elapsed = SecondsSince(start);
  server_.Thaw();
  std::cout << "frozen server: " << error << " (" << elapsed << " s)\n";
  EXPECT_NE(error.find("nats_jetstream_sink publish failed"), std::string::npos) << error;
  EXPECT_LT(elapsed, 15.0);
}

// The server is stopped: the publish request waits in the reconnect buffer
// until js_Publish times out, so consume() throws in bounded time. After a
// restart (file storage keeps the stream) the sink reconnects and stores
// again.
TEST_F(NatsJetStreamSinkFailureTest, ServerStoppedIsBoundedAndRecoversAfterRestart) {
  const std::string subject = UniqueName("fpsp.js.stopped");
  const std::string stream = StreamName();
  {
    NatsConn admin(server_.url());
    admin.AddStream(stream, subject);
  }

  NatsJetStreamSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(server_.url(), subject)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("stored"));

  server_.Stop();
  const auto start = std::chrono::steady_clock::now();
  const std::string error = ConsumeError(stage, "unacked");
  const double elapsed = SecondsSince(start);
  std::cout << "stopped server: " << error << " (" << elapsed << " s)\n";
  EXPECT_NE(error.find("nats_jetstream_sink publish failed"), std::string::npos) << error;
  EXPECT_LT(elapsed, 15.0);

  ASSERT_NO_FATAL_FAILURE(server_.Start());
  const auto restart = std::chrono::steady_clock::now();
  bool stored = false;
  while (!stored && SecondsSince(restart) < 30) {
    stored = ConsumeError(stage, "after-restart").empty();
  }
  EXPECT_TRUE(stored) << "sink did not recover within 30 s of the restart";
  std::cout << "jetstream sink stored again " << SecondsSince(restart) << " s after restart\n";

  NatsConn admin(server_.url());
  const auto contents = admin.StreamContents(stream);
  ASSERT_FALSE(contents.empty());
  EXPECT_EQ(contents.front(), "stored");
  EXPECT_EQ(contents.back(), "after-restart");
  // A publish that timed out may still have been stored once the buffered
  // request reached the server after the reconnect (at-least-once window).
  std::cout << "stream after restart holds " << contents.size() << " messages\n";
}
