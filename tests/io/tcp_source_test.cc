#include <sys/stat.h>

#include <filesystem>
#include <fstream>

#include "socket_test_support.h"
#include "stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_tcp_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_tcp_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_tcp_source
#include "stages/tcp_source/tcp_source.cc"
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

// produce() with a stop deadline so a broken stage fails the test instead of
// hanging it.
bool ProduceWithin(TcpSource& stage, flowpipe::Payload& payload,
                   std::chrono::milliseconds timeout = 5s) {
  StopFlag stop;
  StopAfter guard(stop, timeout);
  return stage.produce(stop.ctx, payload);
}

}  // namespace

TEST(TcpSourceTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_tcp_source();
  EXPECT_EQ(stage->name(), "tcp_source");
  flowpipe_destroy_stage_tcp_source(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_tcp_source(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(TcpSourceTest, RejectsInvalidConfig) {
  TcpSource stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));  // no port, no unix socket
}

TEST(TcpSourceTest, RejectsUnresolvableBindAddress) {
  TcpSource stage;
  auto config = InetConfig(FreePort(SOCK_STREAM));
  Set(config, "bind_address", "256.256.256.256");
  EXPECT_FALSE(stage.configure(config));
}

TEST(TcpSourceTest, RejectsPortInUse) {
  uint16_t port = 0;
  Fd listener = TcpListener(&port);
  TcpSource stage;
  EXPECT_FALSE(stage.configure(InetConfig(port)));
}

TEST(TcpSourceTest, ProduceWithoutConfigureThrows) {
  TcpSource stage;
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  EXPECT_THROW(stage.produce(ctx, payload), std::runtime_error);
}

TEST(TcpSourceTest, ReceivesFromLoopbackClient) {
  const uint16_t port = FreePort(SOCK_STREAM);
  TcpSource stage;
  ASSERT_TRUE(stage.configure(InetConfig(port)));

  Fd client = ConnectTcp(port);
  SendAll(client.get(), "hello");

  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "hello");
}

TEST(TcpSourceTest, DefaultBindAddressAndCappedPayloadSize) {
  const uint16_t port = FreePort(SOCK_STREAM);
  TcpSource stage;
  Struct config;
  Set(config, "port", static_cast<int>(port));
  Set(config, "max_payload_size", 4000000);  // capped at 1 MiB
  ASSERT_TRUE(stage.configure(config));

  Fd client = ConnectTcp(port);
  SendAll(client.get(), "x");
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "x");
}

TEST(TcpSourceTest, SplitsReadsAtMaxPayloadSize) {
  const uint16_t port = FreePort(SOCK_STREAM);
  TcpSource stage;
  auto config = InetConfig(port);
  Set(config, "max_payload_size", 4);
  ASSERT_TRUE(stage.configure(config));

  Fd client = ConnectTcp(port);
  SendAll(client.get(), "abcdefgh");

  std::string received;
  while (received.size() < 8) {
    flowpipe::Payload payload;
    ASSERT_TRUE(ProduceWithin(stage, payload));
    ASSERT_LE(payload.size, 4u);
    received += ToString(payload);
  }
  EXPECT_EQ(received, "abcdefgh");
}

TEST(TcpSourceTest, IdlePollTimeoutDoesNotEndStream) {
  const uint16_t port = FreePort(SOCK_STREAM);
  TcpSource stage;
  ASSERT_TRUE(stage.configure(InetConfig(port, 10)));

  StopFlag stop;
  const auto start = std::chrono::steady_clock::now();
  flowpipe::Payload payload;
  {
    StopAfter guard(stop, 200ms);
    EXPECT_FALSE(stage.produce(stop.ctx, payload));
  }
  // Many 10ms poll timeouts elapsed; only the stop request ended produce().
  EXPECT_GE(std::chrono::steady_clock::now() - start, 150ms);
}

TEST(TcpSourceTest, StopRequestedReturnsFalseImmediately) {
  const uint16_t port = FreePort(SOCK_STREAM);
  TcpSource stage;
  ASSERT_TRUE(stage.configure(InetConfig(port)));
  StopFlag stop;
  stop.Stop();
  flowpipe::Payload payload;
  EXPECT_FALSE(stage.produce(stop.ctx, payload));
}

TEST(TcpSourceTest, ClientDisconnectDoesNotEndStream) {
  const uint16_t port = FreePort(SOCK_STREAM);
  TcpSource stage;
  ASSERT_TRUE(stage.configure(InetConfig(port, 10)));

  {
    // Write and hang up at once: the bytes must still be delivered.
    Fd first = ConnectTcp(port);
    SendAll(first.get(), "first");
  }
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "first");

  // The first client is gone. produce() must keep waiting (seeing its EOF
  // and several idle polls) and pick up the next client.
  Background second_client([port] {
    std::this_thread::sleep_for(150ms);
    Fd second = ConnectTcp(port);
    SendAll(second.get(), "second");
    std::this_thread::sleep_for(100ms);
  });
  flowpipe::Payload next;
  ASSERT_TRUE(ProduceWithin(stage, next));
  EXPECT_EQ(ToString(next), "second");
}

TEST(TcpSourceTest, ReceivesOverUnixSocketAndUnlinksOnDestroy) {
  TempDir dir;
  const std::string path = dir.File("in.sock");
  {
    TcpSource stage;
    ASSERT_TRUE(stage.configure(UnixConfig(path)));
    ASSERT_TRUE(std::filesystem::exists(path));

    Fd client = ConnectUnix(path, SOCK_STREAM);
    SendAll(client.get(), "via-unix");
    flowpipe::Payload payload;
    ASSERT_TRUE(ProduceWithin(stage, payload));
    EXPECT_EQ(ToString(payload), "via-unix");
  }
  EXPECT_FALSE(std::filesystem::exists(path));
}

TEST(TcpSourceTest, ReplacesStaleUnixSocket) {
  TempDir dir;
  const std::string path = dir.File("stale.sock");
  {
    // Bound and closed without unlink: what a crashed process leaves behind.
    Fd stale = UnixListener(path, SOCK_STREAM);
  }
  ASSERT_TRUE(std::filesystem::exists(path));
  TcpSource stage;
  EXPECT_TRUE(stage.configure(UnixConfig(path)));
}

TEST(TcpSourceTest, RefusesToUnlinkNonSocketPath) {
  TempDir dir;
  const std::string path = dir.File("precious.txt");
  std::ofstream(path) << "keep me";

  TcpSource stage;
  EXPECT_FALSE(stage.configure(UnixConfig(path)));
  ASSERT_TRUE(std::filesystem::exists(path));
  std::ifstream in(path);
  std::string contents((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
  EXPECT_EQ(contents, "keep me");
}

TEST(TcpSourceTest, RejectsUnixPathTooLongOrUnbindable) {
  TcpSource stage;
  EXPECT_FALSE(stage.configure(UnixConfig("/tmp/" + std::string(200, 'x'))));
  // lstat fails with something other than ENOENT (a path component is a file).
  TempDir dir;
  const std::string file = dir.File("file");
  std::ofstream(file) << "x";
  EXPECT_FALSE(stage.configure(UnixConfig(file + "/sock")));
  // Parent directory does not exist: bind fails.
  EXPECT_FALSE(stage.configure(UnixConfig(dir.File("missing/sock"))));
}

TEST(TcpSourceTest, ReconfigureSwitchesSocketAndRemovesOldUnixPath) {
  TempDir dir;
  const std::string first = dir.File("a.sock");
  const std::string second = dir.File("b.sock");
  TcpSource stage;
  ASSERT_TRUE(stage.configure(UnixConfig(first)));
  ASSERT_TRUE(stage.configure(UnixConfig(second)));
  EXPECT_FALSE(std::filesystem::exists(first));
  EXPECT_TRUE(std::filesystem::exists(second));

  const uint16_t port = FreePort(SOCK_STREAM);
  ASSERT_TRUE(stage.configure(InetConfig(port)));
  EXPECT_FALSE(std::filesystem::exists(second));

  Fd client = ConnectTcp(port);
  SendAll(client.get(), "after-reconfigure");
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "after-reconfigure");

  // Reconfiguring with a connected client closes it.
  ASSERT_TRUE(stage.configure(InetConfig(FreePort(SOCK_STREAM))));
}

TEST(TcpSourceTest, ConnectionResetIsNotEndOfStream) {
  const uint16_t port = FreePort(SOCK_STREAM);
  TcpSource stage;
  ASSERT_TRUE(stage.configure(InetConfig(port, 10)));
  {
    // SO_LINGER{on, 0}: close() sends RST, so the stage's recv() fails with
    // ECONNRESET instead of seeing an orderly EOF.
    Fd client = ConnectTcp(port);
    linger hard_close{1, 0};
    ASSERT_EQ(setsockopt(client.get(), SOL_SOCKET, SO_LINGER, &hard_close, sizeof(hard_close)), 0);
    std::this_thread::sleep_for(50ms);  // let the stage accept it first
  }
  Background next_client([port] {
    std::this_thread::sleep_for(200ms);
    Fd client = ConnectTcp(port);
    SendAll(client.get(), "after-reset");
    std::this_thread::sleep_for(100ms);
  });
  flowpipe::Payload payload;
  ASSERT_TRUE(ProduceWithin(stage, payload));
  EXPECT_EQ(ToString(payload), "after-reset");
}
