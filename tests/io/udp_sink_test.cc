#include "socket_test_support.h"
#include "stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_udp_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_udp_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_udp_sink
#include "stages/udp_sink/udp_sink.cc"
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

TEST(UdpSinkTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_udp_sink();
  EXPECT_EQ(stage->name(), "udp_sink");
  flowpipe_destroy_stage_udp_sink(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_udp_sink(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(UdpSinkTest, RejectsInvalidConfig) {
  UdpSink stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
  auto bad_host = InetConfig(9);
  Set(bad_host, "host", "256.256.256.256");
  EXPECT_FALSE(stage.configure(bad_host));
  EXPECT_FALSE(stage.configure(UnixConfig("/tmp/" + std::string(200, 'x'))));
}

TEST(UdpSinkTest, SendsDatagramsToLoopback) {
  uint16_t port = 0;
  Fd receiver = UdpReceiver(&port);
  UdpSink stage;
  Struct config;  // default host
  Set(config, "port", static_cast<int>(port));
  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("first"));
  stage.consume(ctx, flowpipe::Payload());  // empty: skipped
  stage.consume(ctx, MakePayload("second"));
  EXPECT_EQ(RecvDatagram(receiver.get(), 2s), "first");
  EXPECT_EQ(RecvDatagram(receiver.get(), 2s), "second");
}

TEST(UdpSinkTest, SendsOverUnixSocket) {
  TempDir dir;
  const std::string path = dir.File("out.sock");
  Fd receiver = UnixListener(path, SOCK_DGRAM);
  UdpSink stage;
  ASSERT_TRUE(stage.configure(UnixConfig(path)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("unix-dgram"));
  EXPECT_EQ(RecvDatagram(receiver.get(), 2s), "unix-dgram");
}

TEST(UdpSinkTest, MissingReceiverDropsDatagram) {
  // Best-effort delivery: no listener on the unix path yet is not fatal.
  TempDir dir;
  UdpSink stage;
  ASSERT_TRUE(stage.configure(UnixConfig(dir.File("nobody.sock"))));
  flowpipe::StageContext ctx;
  EXPECT_NO_THROW(stage.consume(ctx, MakePayload("lost")));
}

TEST(UdpSinkTest, OversizedDatagramFailsTheFlow) {
  uint16_t port = 0;
  Fd receiver = UdpReceiver(&port);
  UdpSink stage;
  ASSERT_TRUE(stage.configure(InetConfig(port)));
  flowpipe::StageContext ctx;
  // EMSGSIZE would fail every payload this size: it is not a transient drop.
  EXPECT_THROW(stage.consume(ctx, MakePayload(std::string(70000, 'x'))), std::runtime_error);
}

TEST(UdpSinkTest, StopAndUnconfigured) {
  UdpSink stage;
  StopFlag stop;
  stop.Stop();
  EXPECT_NO_THROW(stage.consume(stop.ctx, MakePayload("ignored")));
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}

TEST(UdpSinkTest, ReconfigureReplacesDestination) {
  uint16_t port_a = 0;
  uint16_t port_b = 0;
  Fd a = UdpReceiver(&port_a);
  Fd b = UdpReceiver(&port_b);
  UdpSink stage;
  ASSERT_TRUE(stage.configure(InetConfig(port_a)));
  ASSERT_TRUE(stage.configure(InetConfig(port_b)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("to-b"));
  EXPECT_EQ(RecvDatagram(b.get(), 2s), "to-b");
  EXPECT_EQ(RecvDatagram(a.get(), 100ms), "");
}
