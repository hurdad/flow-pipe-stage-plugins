#include "socket_test_support.h"
#include "stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_tcp_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_tcp_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_tcp_sink
#include "stages/tcp_sink/tcp_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;
using namespace std::chrono_literals;

namespace {
Struct InetConfig(uint16_t port) {
  Struct config;
  Set(config, "host", "127.0.0.1");
  Set(config, "port", static_cast<int>(port));
  return config;
}

Struct UnixConfig(const std::string& path) {
  Struct config;
  Set(config, "unix_socket_path", path);
  return config;
}
}  // namespace

TEST(TcpSinkTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_tcp_sink();
  EXPECT_EQ(stage->name(), "tcp_sink");
  flowpipe_destroy_stage_tcp_sink(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_tcp_sink(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(TcpSinkTest, RejectsInvalidConfig) {
  TcpSink stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
}

TEST(TcpSinkTest, RejectsUnreachableDestinations) {
  TcpSink stage;
  // Nothing listening.
  EXPECT_FALSE(stage.configure(InetConfig(FreePort(SOCK_STREAM))));
  // Unresolvable host.
  auto bad_host = InetConfig(9);
  Set(bad_host, "host", "256.256.256.256");
  EXPECT_FALSE(stage.configure(bad_host));
  // Unix socket that does not exist, and one whose path is too long.
  TempDir dir;
  EXPECT_FALSE(stage.configure(UnixConfig(dir.File("missing.sock"))));
  EXPECT_FALSE(stage.configure(UnixConfig("/tmp/" + std::string(200, 'x'))));
}

TEST(TcpSinkTest, SendsPayloadsToLoopbackListener) {
  uint16_t port = 0;
  Fd listener = TcpListener(&port);
  TcpSink stage;
  Struct config;  // host defaults to 127.0.0.1
  Set(config, "port", static_cast<int>(port));
  ASSERT_TRUE(stage.configure(config));
  Fd peer = AcceptWithin(listener.get(), 2s);

  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("one,"));
  stage.consume(ctx, MakePayload("two"));
  stage.consume(ctx, flowpipe::Payload());  // empty: skipped
  EXPECT_EQ(ReadExactly(peer.get(), 7, 2s), "one,two");
}

TEST(TcpSinkTest, SendsOverUnixSocket) {
  TempDir dir;
  const std::string path = dir.File("out.sock");
  Fd listener = UnixListener(path, SOCK_STREAM);
  TcpSink stage;
  ASSERT_TRUE(stage.configure(UnixConfig(path)));
  Fd peer = AcceptWithin(listener.get(), 2s);

  flowpipe::StageContext ctx;
  const std::string big(200000, 'z');  // more than one send() worth
  Background writer([&] { stage.consume(ctx, MakePayload(big)); });
  EXPECT_EQ(ReadExactly(peer.get(), big.size(), 5s), big);
}

TEST(TcpSinkTest, StopRequestedSkipsPayload) {
  TcpSink stage;  // not configured: would throw if it tried to send
  StopFlag stop;
  stop.Stop();
  EXPECT_NO_THROW(stage.consume(stop.ctx, MakePayload("ignored")));
}

TEST(TcpSinkTest, ConsumeWithoutConfigureThrows) {
  TcpSink stage;
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}

TEST(TcpSinkTest, PeerCloseFailsTheFlow) {
  uint16_t port = 0;
  Fd listener = TcpListener(&port);
  TcpSink stage;
  ASSERT_TRUE(stage.configure(InetConfig(port)));
  AcceptWithin(listener.get(), 2s).reset();  // accept and hang up

  // The first send after the peer closed may still succeed (it only
  // provokes the RST); one of the next ones must throw, never drop silently.
  flowpipe::StageContext ctx;
  bool threw = false;
  for (int i = 0; i < 50 && !threw; ++i) {
    try {
      stage.consume(ctx, MakePayload("data"));
      std::this_thread::sleep_for(10ms);
    } catch (const std::runtime_error&) {
      threw = true;
    }
  }
  EXPECT_TRUE(threw);
  // Once the socket is gone every later payload fails too.
  EXPECT_THROW(stage.consume(ctx, MakePayload("data")), std::runtime_error);
}

TEST(TcpSinkTest, ReconfigureReplacesConnection) {
  uint16_t port_a = 0;
  uint16_t port_b = 0;
  Fd listener_a = TcpListener(&port_a);
  Fd listener_b = TcpListener(&port_b);
  TcpSink stage;
  ASSERT_TRUE(stage.configure(InetConfig(port_a)));
  Fd peer_a = AcceptWithin(listener_a.get(), 2s);
  ASSERT_TRUE(stage.configure(InetConfig(port_b)));
  Fd peer_b = AcceptWithin(listener_b.get(), 2s);

  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("to-b"));
  EXPECT_EQ(ReadExactly(peer_b.get(), 4, 2s), "to-b");
  // The old connection was closed.
  EXPECT_EQ(ReadExactly(peer_a.get(), 1, 200ms), "");
}
