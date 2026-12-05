#pragma once

// Redis helpers. Service-backed tests read FLOWPIPE_TEST_REDIS_HOST and
// FLOWPIPE_TEST_REDIS_PORT (default 6379) and skip when the host is unset.
// They kill other clients for fault injection, so ctest runs them under one
// RESOURCE_LOCK.

#include <gtest/gtest.h>
#include <hiredis/hiredis.h>

#include <cstdarg>
#include <string>

#include "socket_test_support.h"
#include "stage_test_support.h"

namespace fpsp_test {

inline std::string RedisHost() {
  return Env("FLOWPIPE_TEST_REDIS_HOST");
}

inline int RedisPort() {
  const std::string port = Env("FLOWPIPE_TEST_REDIS_PORT");
  return port.empty() ? 6379 : std::stoi(port);
}

#define FPSP_REQUIRE_REDIS()                                                   \
  do {                                                                         \
    if (::fpsp_test::RedisHost().empty()) {                                    \
      GTEST_SKIP() << "FLOWPIPE_TEST_REDIS_HOST not set; skipping Redis test"; \
    }                                                                          \
  } while (0)

// host/port for a stage config pointing at the test server.
inline Struct RedisConfig() {
  Struct config;
  Set(config, "host", RedisHost());
  Set(config, "port", RedisPort());
  return config;
}

// host/port nothing listens on.
inline Struct UnreachableRedisConfig() {
  Struct config;
  Set(config, "host", "127.0.0.1");
  Set(config, "port", static_cast<int>(FreePort(SOCK_STREAM)));
  return config;
}

class RedisClient {
 public:
  RedisClient() {
    timeval timeout{2, 0};
    ctx_ = redisConnectWithTimeout(RedisHost().c_str(), RedisPort(), timeout);
    EXPECT_TRUE(ctx_ != nullptr && ctx_->err == 0);
    redisSetTimeout(ctx_, timeout);
  }
  ~RedisClient() {
    redisFree(ctx_);
  }
  redisContext* get() const {
    return ctx_;
  }

  // Runs a command and returns the reply as a string ("" for nil/arrays).
  std::string Command(const char* format, ...) {
    va_list ap;
    va_start(ap, format);
    auto* reply = static_cast<redisReply*>(redisvCommand(ctx_, format, ap));
    va_end(ap);
    std::string out;
    if (reply == nullptr) {
      ADD_FAILURE() << "redis command failed: " << ctx_->errstr;
      return out;
    }
    if (reply->type == REDIS_REPLY_STRING || reply->type == REDIS_REPLY_STATUS ||
        reply->type == REDIS_REPLY_ERROR) {
      out.assign(reply->str, reply->len);
    } else if (reply->type == REDIS_REPLY_INTEGER) {
      out = std::to_string(reply->integer);
    }
    freeReplyObject(reply);
    return out;
  }

  // Fault injection: drops every other client's connection, as a server
  // restart or a proxy timeout would.
  void KillOtherClients() {
    Command("CLIENT KILL TYPE normal SKIPME yes");
    Command("CLIENT KILL TYPE pubsub SKIPME yes");
  }

 private:
  redisContext* ctx_{nullptr};
};

}  // namespace fpsp_test
