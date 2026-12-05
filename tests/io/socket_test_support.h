#pragma once

// Raw-socket peers for the tcp/udp/http stage tests: everything runs over
// loopback or unix sockets in a temp dir, so these tests are hermetic.

#include <arpa/inet.h>
#include <gtest/gtest.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>

namespace fpsp_test {

// RAII file descriptor.
class Fd {
 public:
  Fd() = default;
  explicit Fd(int fd) : fd_(fd) {}
  Fd(const Fd&) = delete;
  Fd& operator=(const Fd&) = delete;
  Fd(Fd&& other) noexcept : fd_(other.release()) {}
  Fd& operator=(Fd&& other) noexcept {
    reset(other.release());
    return *this;
  }
  ~Fd() {
    reset();
  }
  int get() const {
    return fd_;
  }
  int release() {
    int fd = fd_;
    fd_ = -1;
    return fd;
  }
  void reset(int fd = -1) {
    if (fd_ >= 0) {
      close(fd_);
    }
    fd_ = fd;
  }
  bool valid() const {
    return fd_ >= 0;
  }

 private:
  int fd_{-1};
};

inline sockaddr_in Loopback(uint16_t port) {
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  return addr;
}

inline sockaddr_un UnixAddr(const std::string& path) {
  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  std::snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", path.c_str());
  return addr;
}

inline uint16_t PortOf(int fd) {
  sockaddr_in addr{};
  socklen_t len = sizeof(addr);
  getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &len);
  return ntohs(addr.sin_port);
}

// A loopback port nothing is bound to right now (bind to 0, read it back,
// close). Good enough for tests: the window before the stage binds is tiny.
inline uint16_t FreePort(int type) {
  Fd fd(socket(AF_INET, type, 0));
  auto addr = Loopback(0);
  if (bind(fd.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ADD_FAILURE() << "bind to an ephemeral port failed";
    return 0;
  }
  return PortOf(fd.get());
}

// Listening TCP socket on an ephemeral loopback port.
inline Fd TcpListener(uint16_t* port) {
  Fd fd(socket(AF_INET, SOCK_STREAM, 0));
  auto addr = Loopback(0);
  EXPECT_EQ(bind(fd.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  EXPECT_EQ(listen(fd.get(), 8), 0);
  *port = PortOf(fd.get());
  return fd;
}

inline Fd UnixListener(const std::string& path, int type) {
  Fd fd(socket(AF_UNIX, type, 0));
  auto addr = UnixAddr(path);
  EXPECT_EQ(bind(fd.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  if (type == SOCK_STREAM) {
    EXPECT_EQ(listen(fd.get(), 8), 0);
  }
  return fd;
}

// Bound UDP socket on an ephemeral loopback port.
inline Fd UdpReceiver(uint16_t* port) {
  Fd fd(socket(AF_INET, SOCK_DGRAM, 0));
  auto addr = Loopback(0);
  EXPECT_EQ(bind(fd.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  *port = PortOf(fd.get());
  return fd;
}

inline Fd ConnectTcp(uint16_t port) {
  Fd fd(socket(AF_INET, SOCK_STREAM, 0));
  auto addr = Loopback(port);
  EXPECT_EQ(connect(fd.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  return fd;
}

inline Fd ConnectUnix(const std::string& path, int type) {
  Fd fd(socket(AF_UNIX, type, 0));
  auto addr = UnixAddr(path);
  EXPECT_EQ(connect(fd.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  return fd;
}

inline void SendAll(int fd, const std::string& data) {
  size_t sent = 0;
  while (sent < data.size()) {
    ssize_t n = send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
    ASSERT_GT(n, 0);
    sent += static_cast<size_t>(n);
  }
}

inline void SendDatagram(uint16_t port, const std::string& data) {
  Fd fd(socket(AF_INET, SOCK_DGRAM, 0));
  auto addr = Loopback(port);
  ASSERT_EQ(sendto(fd.get(), data.data(), data.size(), 0, reinterpret_cast<sockaddr*>(&addr),
                   sizeof(addr)),
            static_cast<ssize_t>(data.size()));
}

inline void SendUnixDatagram(const std::string& path, const std::string& data) {
  Fd fd(socket(AF_UNIX, SOCK_DGRAM, 0));
  auto addr = UnixAddr(path);
  ASSERT_EQ(sendto(fd.get(), data.data(), data.size(), 0, reinterpret_cast<sockaddr*>(&addr),
                   sizeof(addr)),
            static_cast<ssize_t>(data.size()));
}

// Accepts one connection, waiting at most timeout.
inline Fd AcceptWithin(int listener, std::chrono::milliseconds timeout) {
  pollfd pfd{listener, POLLIN, 0};
  if (poll(&pfd, 1, static_cast<int>(timeout.count())) <= 0) {
    ADD_FAILURE() << "no connection within " << timeout.count() << "ms";
    return Fd();
  }
  return Fd(accept(listener, nullptr, nullptr));
}

// Reads until expected_size bytes arrived or timeout passed.
inline std::string ReadExactly(int fd, size_t expected_size, std::chrono::milliseconds timeout) {
  std::string out;
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  char buf[4096];
  while (out.size() < expected_size && std::chrono::steady_clock::now() < deadline) {
    pollfd pfd{fd, POLLIN, 0};
    if (poll(&pfd, 1, 50) <= 0) {
      continue;
    }
    ssize_t n = recv(fd, buf, sizeof(buf), 0);
    if (n <= 0) {
      break;
    }
    out.append(buf, static_cast<size_t>(n));
  }
  return out;
}

// Receives one datagram, waiting at most timeout; "" on timeout.
inline std::string RecvDatagram(int fd, std::chrono::milliseconds timeout) {
  pollfd pfd{fd, POLLIN, 0};
  if (poll(&pfd, 1, static_cast<int>(timeout.count())) <= 0) {
    return {};
  }
  char buf[65536];
  ssize_t n = recv(fd, buf, sizeof(buf), 0);
  return n > 0 ? std::string(buf, static_cast<size_t>(n)) : std::string();
}

}  // namespace fpsp_test
