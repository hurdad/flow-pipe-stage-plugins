#pragma once

// NATS helpers. Service-backed tests read FLOWPIPE_TEST_NATS_URL (a server
// started with JetStream enabled, e.g. `nats-server -js`) and skip when it
// is unset.

#include <gtest/gtest.h>
#include <nats/nats.h>

#include <string>
#include <vector>

#include "socket_test_support.h"
#include "stage_test_support.h"

namespace fpsp_test {

inline std::string NatsUrl() {
  return Env("FLOWPIPE_TEST_NATS_URL");
}

#define FPSP_REQUIRE_NATS()                                                 \
  do {                                                                      \
    if (::fpsp_test::NatsUrl().empty()) {                                   \
      GTEST_SKIP() << "FLOWPIPE_TEST_NATS_URL not set; skipping NATS test"; \
    }                                                                       \
  } while (0)

// A URL nothing listens on.
inline std::string UnreachableNatsUrl() {
  return "nats://127.0.0.1:" + std::to_string(FreePort(SOCK_STREAM));
}

// A plain client connection for publishing/subscribing around the stage.
class NatsClient {
 public:
  NatsClient() {
    EXPECT_EQ(natsConnection_ConnectTo(&conn_, NatsUrl().c_str()), NATS_OK);
  }
  ~NatsClient() {
    DeleteStreams();
    if (js_ != nullptr) {
      jsCtx_Destroy(js_);
    }
    natsConnection_Destroy(conn_);
  }
  natsConnection* conn() const {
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
  // Creates a JetStream stream capturing subject; deleted on destruction.
  void AddStream(const std::string& name, const std::string& subject) {
    jsStreamConfig cfg;
    jsStreamConfig_Init(&cfg);
    cfg.Name = name.c_str();
    const char* subjects[] = {subject.c_str()};
    cfg.Subjects = subjects;
    cfg.SubjectsLen = 1;
    cfg.Storage = js_MemoryStorage;
    jsStreamInfo* info = nullptr;
    jsErrCode err = static_cast<jsErrCode>(0);
    ASSERT_EQ(js_AddStream(&info, js(), &cfg, nullptr, &err), NATS_OK) << "err " << err;
    jsStreamInfo_Destroy(info);
    streams_.push_back(name);
  }
  uint64_t StreamMessages(const std::string& name) {
    jsStreamInfo* info = nullptr;
    EXPECT_EQ(js_GetStreamInfo(&info, js(), name.c_str(), nullptr, nullptr), NATS_OK);
    uint64_t msgs = info ? info->State.Msgs : 0;
    jsStreamInfo_Destroy(info);
    return msgs;
  }
  void DeleteStreams() {
    for (const auto& name : streams_) {
      js_DeleteStream(js(), name.c_str(), nullptr, nullptr);
    }
    streams_.clear();
  }

 private:
  natsConnection* conn_{nullptr};
  jsCtx* js_{nullptr};
  std::vector<std::string> streams_;
};

}  // namespace fpsp_test
