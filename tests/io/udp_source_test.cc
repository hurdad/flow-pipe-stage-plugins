#include <filesystem>
#include <fstream>

#include "socket_test_support.h"
#include "stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_udp_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_udp_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_udp_source
#include "stages/udp_source/udp_source.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;
using namespace std::chrono_literals;

namespace {
Struct InetConfig(uint16_t port, int poll_timeout_ms = 20) {
  Struct config;
  Set(config, "bind_address", "127.0.0.1");
  Set(config, "port", static_cast<int>(port));
  Set(config, "poll_timeout_ms", poll_timeout_ms);
  return config;
}

Struct UnixConfig(const std::string& path) {
  Struct config;
  Set(config, "unix_socket_path", path);
  Set(config, "poll_timeout_ms", 20);
  return config;
}

bool ProduceWithin(UdpSource& stage, flowpipe::Payload& payload,
                   std::chrono::milliseconds timeout = 5s) {
  StopFlag stop;
  StopAfter guard(stop, timeout);
  return stage.produce(stop.ctx, payload);
}
}  // namespace

TEST(UdpSourceTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_udp_source();
  EXPECT_EQ(stage->name(), "udp_source");
  flowpipe_destroy_stage_udp_source(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_udp_source(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(UdpSourceTest, RejectsInvalidConfig) {
  UdpSource stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
  auto bad_address = InetConfig(FreePort(SOCK_DGRAM));
  Set(bad_address, "bind_address", "256.256.256.256");
  EXPECT_FALSE(stage.configure(bad_address));
}

TEST(UdpSourceTest, RejectsPortInUse) {
  uint16_t port = 0;
  Fd taken = UdpReceiver(&port);
  UdpSource stage;
  EXPECT_FALSE(stage.configure(InetConfig(port)));
}

TEST(UdpSourceTest, ProduceWithoutConfigureThrows) {
  UdpSource stage;
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  EXPECT_THROW(stage.produce(ctx, payload), std::runtime_error);
}

TEST(UdpSourceTest, ReceivesDatagrams) {
  const uint16_t port = FreePort(SOCK_DGRAM);
  UdpSource stage;
  ASSERT_TRUE(stage.configure(InetConfig(port)));

  SendDatagram(port, "dgram-1");
  SendDatagram(port, "");  // zero-length datagrams are payloads too
  SendDatagram(port, "dgram-2");

  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "dgram-1");
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(payload.size, 0u);
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "dgram-2");
}

TEST(UdpSourceTest, DefaultsAndPayloadCap) {
  const uint16_t port = FreePort(SOCK_DGRAM);
  UdpSource stage;
  Struct config;  // default bind address and poll timeout
  Set(config, "port", static_cast<int>(port));
  Set(config, "max_payload_size", 100000);  // capped at 65507
  ASSERT_TRUE(stage.configure(config));
  SendDatagram(port, "ok");
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "ok");
}

TEST(UdpSourceTest, IdlePollTimeoutDoesNotEndStream) {
  const uint16_t port = FreePort(SOCK_DGRAM);
  UdpSource stage;
  ASSERT_TRUE(stage.configure(InetConfig(port, 10)));

  StopFlag stop;
  const auto start = std::chrono::steady_clock::now();
  flowpipe::Payload payload;
  {
    StopAfter guard(stop, 200ms);
    EXPECT_FALSE(stage.produce(stop.ctx, payload));
  }
  EXPECT_GE(std::chrono::steady_clock::now() - start, 150ms);

  // A datagram that arrives after a run of idle polls is still delivered.
  Background sender([port] {
    std::this_thread::sleep_for(100ms);
    SendDatagram(port, "late");
  });
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "late");
}

TEST(UdpSourceTest, ReceivesOverUnixSocketAndUnlinksOnDestroy) {
  TempDir dir;
  const std::string path = dir.File("in.sock");
  {
    UdpSource stage;
    ASSERT_TRUE(stage.configure(UnixConfig(path)));
    SendUnixDatagram(path, "via-unix");
    flowpipe::Payload payload;
    ASSERT_TRUE(ProduceWithin(stage, payload));
    EXPECT_EQ(ToString(payload), "via-unix");
  }
  EXPECT_FALSE(std::filesystem::exists(path));
}

TEST(UdpSourceTest, ReplacesStaleSocketButRefusesOtherFiles) {
  TempDir dir;
  const std::string stale = dir.File("stale.sock");
  {
    Fd s = UnixListener(stale, SOCK_DGRAM);
  }
  UdpSource stage;
  EXPECT_TRUE(stage.configure(UnixConfig(stale)));

  const std::string precious = dir.File("precious.txt");
  std::ofstream(precious) << "keep me";
  UdpSource other;
  EXPECT_FALSE(other.configure(UnixConfig(precious)));
  EXPECT_TRUE(std::filesystem::exists(precious));

  EXPECT_FALSE(other.configure(UnixConfig("/tmp/" + std::string(200, 'x'))));
  EXPECT_FALSE(other.configure(UnixConfig(precious + "/sock")));  // ENOTDIR
  EXPECT_FALSE(other.configure(UnixConfig(dir.File("missing/sock"))));
}

TEST(UdpSourceTest, ReconfigureRemovesOldUnixPath) {
  TempDir dir;
  const std::string first = dir.File("a.sock");
  UdpSource stage;
  ASSERT_TRUE(stage.configure(UnixConfig(first)));
  const uint16_t port = FreePort(SOCK_DGRAM);
  ASSERT_TRUE(stage.configure(InetConfig(port)));
  EXPECT_FALSE(std::filesystem::exists(first));
  SendDatagram(port, "inet");
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "inet");
}
