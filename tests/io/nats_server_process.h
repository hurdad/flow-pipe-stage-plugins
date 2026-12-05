#pragma once

// A private nats-server process per test, for fault injection the shared
// FLOWPIPE_TEST_NATS_URL server cannot offer: stop it, restart it on the same
// port (and JetStream store dir), or freeze it with SIGSTOP.
//
// The binary is FLOWPIPE_TEST_NATS_SERVER when set, else `nats-server` on
// PATH (Ubuntu's nats-server package; CI's build-test job installs it).
// Tests GTEST_SKIP when neither is found.

#include <fcntl.h>
#include <gtest/gtest.h>
#include <nats/nats.h>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "socket_test_support.h"
#include "stage_test_support.h"

extern char** environ;

namespace fpsp_test {

// Absolute path of the nats-server binary, or "" when there is none.
inline std::string FindNatsServer() {
  const std::string configured = Env("FLOWPIPE_TEST_NATS_SERVER");
  if (!configured.empty()) {
    return access(configured.c_str(), X_OK) == 0 ? configured : std::string();
  }
  std::stringstream path(Env("PATH") + ":/usr/sbin:/usr/local/bin");
  std::string dir;
  while (std::getline(path, dir, ':')) {
    if (dir.empty()) {
      continue;
    }
    const std::string candidate = dir + "/nats-server";
    if (access(candidate.c_str(), X_OK) == 0) {
      return candidate;
    }
  }
  return {};
}

#define FPSP_REQUIRE_NATS_SERVER_BINARY()                                      \
  do {                                                                         \
    if (::fpsp_test::FindNatsServer().empty()) {                               \
      GTEST_SKIP() << "nats-server binary not found; skipping (install the "   \
                      "nats-server package or set FLOWPIPE_TEST_NATS_SERVER)"; \
    }                                                                          \
  } while (0)

class NatsServerProcess {
 public:
  NatsServerProcess() : binary_(FindNatsServer()), port_(FreePort(SOCK_STREAM)) {}
  NatsServerProcess(const NatsServerProcess&) = delete;
  NatsServerProcess& operator=(const NatsServerProcess&) = delete;
  ~NatsServerProcess() {
    Stop();
  }

  std::string url() const {
    return "nats://127.0.0.1:" + std::to_string(port_);
  }

  // Starts the server (same port and store dir every time) and waits until
  // it accepts connections.
  void Start() {
    ASSERT_FALSE(binary_.empty());
    ASSERT_LT(pid_, 0) << "already running";
    const std::string port = std::to_string(port_);
    const std::string store = dir_.File("js");
    const std::string log = dir_.File("nats-server.log");
    std::vector<std::string> args = {binary_,     "-js", "-sd", store, "-a",
                                     "127.0.0.1", "-p",  port,  "-l",  log};
    std::vector<char*> argv;
    for (auto& a : args) {
      argv.push_back(a.data());
    }
    argv.push_back(nullptr);

    posix_spawn_file_actions_t actions;
    posix_spawn_file_actions_init(&actions);
    posix_spawn_file_actions_addopen(&actions, STDOUT_FILENO, "/dev/null", O_WRONLY, 0);
    posix_spawn_file_actions_addopen(&actions, STDERR_FILENO, "/dev/null", O_WRONLY, 0);
    pid_t pid = -1;
    const int rc = posix_spawn(&pid, binary_.c_str(), &actions, nullptr, argv.data(), environ);
    posix_spawn_file_actions_destroy(&actions);
    ASSERT_EQ(rc, 0) << "posix_spawn " << binary_ << " failed";
    pid_ = pid;

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(15);
    while (std::chrono::steady_clock::now() < deadline) {
      int status = 0;
      if (waitpid(pid_, &status, WNOHANG) == pid_) {
        pid_ = -1;
        FAIL() << "nats-server exited during start-up; see " << log;
      }
      Fd fd(socket(AF_INET, SOCK_STREAM, 0));
      auto addr = Loopback(port_);
      if (connect(fd.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0) {
        return;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    FAIL() << "nats-server did not listen on " << port_ << " within 15s";
  }

  // SIGTERM (SIGKILL after 10 s) and reap. The port is free afterwards.
  void Stop() {
    if (pid_ < 0) {
      return;
    }
    kill(pid_, SIGCONT);  // in case it was frozen
    kill(pid_, SIGTERM);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    int status = 0;
    while (waitpid(pid_, &status, WNOHANG) == 0) {
      if (std::chrono::steady_clock::now() > deadline) {
        kill(pid_, SIGKILL);
        waitpid(pid_, &status, 0);
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    pid_ = -1;
  }

  // Freezes/thaws the process: connections stay open but nothing is answered.
  void Freeze() {
    ASSERT_GE(pid_, 0);
    kill(pid_, SIGSTOP);
  }
  void Thaw() {
    ASSERT_GE(pid_, 0);
    kill(pid_, SIGCONT);
  }

 private:
  std::string binary_;
  uint16_t port_;
  TempDir dir_;
  pid_t pid_{-1};
};

// A plain client connection (default nats.c options, so it reconnects the
// same way the stages do).
class NatsConn {
 public:
  explicit NatsConn(const std::string& url) {
    EXPECT_EQ(natsConnection_ConnectTo(&conn_, url.c_str()), NATS_OK) << url;
  }
  NatsConn(const NatsConn&) = delete;
  NatsConn& operator=(const NatsConn&) = delete;
  ~NatsConn() {
    if (js_ != nullptr) {
      jsCtx_Destroy(js_);
    }
    natsConnection_Destroy(conn_);
  }
  natsConnection* get() const {
    return conn_;
  }
  jsCtx* js() {
    if (js_ == nullptr) {
      EXPECT_EQ(natsConnection_JetStream(&js_, conn_, nullptr), NATS_OK);
    }
    return js_;
  }
  void Publish(const std::string& subject, const std::string& data) {
    ASSERT_EQ(
        natsConnection_Publish(conn_, subject.c_str(), data.data(), static_cast<int>(data.size())),
        NATS_OK);
    ASSERT_EQ(natsConnection_FlushTimeout(conn_, 2000), NATS_OK);
  }
  // File-backed stream capturing subject (survives a server restart).
  void AddStream(const std::string& name, const std::string& subject, int64_t max_msgs = -1,
                 bool discard_new = false) {
    jsStreamConfig cfg;
    jsStreamConfig_Init(&cfg);
    cfg.Name = name.c_str();
    const char* subjects[] = {subject.c_str()};
    cfg.Subjects = subjects;
    cfg.SubjectsLen = 1;
    cfg.Storage = js_FileStorage;
    cfg.MaxMsgs = max_msgs;
    if (discard_new) {
      cfg.Discard = js_DiscardNew;
    }
    jsStreamInfo* info = nullptr;
    jsErrCode err = static_cast<jsErrCode>(0);
    ASSERT_EQ(js_AddStream(&info, js(), &cfg, nullptr, &err), NATS_OK) << "err " << err;
    jsStreamInfo_Destroy(info);
  }
  void DeleteStream(const std::string& name) {
    ASSERT_EQ(js_DeleteStream(js(), name.c_str(), nullptr, nullptr), NATS_OK);
  }
  // Messages stored in the stream, or -1 when the lookup fails.
  int64_t StreamMessages(const std::string& name) {
    jsStreamInfo* info = nullptr;
    if (js_GetStreamInfo(&info, js(), name.c_str(), nullptr, nullptr) != NATS_OK) {
      return -1;
    }
    const auto msgs = static_cast<int64_t>(info->State.Msgs);
    jsStreamInfo_Destroy(info);
    return msgs;
  }
  // Payloads stored in the stream, in sequence order.
  std::vector<std::string> StreamContents(const std::string& name) {
    std::vector<std::string> out;
    const int64_t count = StreamMessages(name);
    for (uint64_t seq = 1; static_cast<int64_t>(out.size()) < count && seq < 10000; ++seq) {
      natsMsg* msg = nullptr;
      if (js_GetMsg(&msg, js(), name.c_str(), seq, nullptr, nullptr) != NATS_OK) {
        continue;
      }
      out.emplace_back(natsMsg_GetData(msg), static_cast<size_t>(natsMsg_GetDataLength(msg)));
      natsMsg_Destroy(msg);
    }
    return out;
  }

 private:
  natsConnection* conn_{nullptr};
  jsCtx* js_{nullptr};
};

// Polls cond every 100 ms until it holds or timeout passes.
template <typename Cond>
bool WaitFor(Cond cond, std::chrono::milliseconds timeout) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (std::chrono::steady_clock::now() < deadline) {
    if (cond()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
  }
  return cond();
}

inline double SecondsSince(std::chrono::steady_clock::time_point start) {
  return std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
}

}  // namespace fpsp_test
