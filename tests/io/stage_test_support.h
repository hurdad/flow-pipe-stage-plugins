#pragma once

// Shared helpers for the non-Arrow stage tests under tests/io/.
//
// Each test translation unit #includes exactly one stage .cc (with its
// flowpipe_create_stage/flowpipe_destroy_stage entry points renamed, as
// tests/file_stage_tests.cc does) so the stage class can be driven directly:
// configure() with a google::protobuf::Struct, then produce()/consume()/
// process() with a StageContext.

#include <google/protobuf/struct.pb.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <initializer_list>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

#include "flowpipe/payload.h"
#include "flowpipe/stage.h"

namespace fpsp_test {

using Struct = google::protobuf::Struct;
using Value = google::protobuf::Value;

// ------------------------------------------------------------
// Config building
// ------------------------------------------------------------
inline void Set(Struct& s, const std::string& key, const std::string& value) {
  (*s.mutable_fields())[key].set_string_value(value);
}
inline void Set(Struct& s, const std::string& key, const char* value) {
  (*s.mutable_fields())[key].set_string_value(value);
}
inline void Set(Struct& s, const std::string& key, double value) {
  (*s.mutable_fields())[key].set_number_value(value);
}
inline void Set(Struct& s, const std::string& key, int value) {
  (*s.mutable_fields())[key].set_number_value(value);
}
inline void Set(Struct& s, const std::string& key, bool value) {
  (*s.mutable_fields())[key].set_bool_value(value);
}
inline void SetStringMap(Struct& s, const std::string& key,
                         std::initializer_list<std::pair<std::string, std::string>> entries) {
  auto* inner = (*s.mutable_fields())[key].mutable_struct_value();
  for (const auto& [k, v] : entries) {
    (*inner->mutable_fields())[k].set_string_value(v);
  }
}
inline void SetNumberList(Struct& s, const std::string& key, std::initializer_list<double> values) {
  auto* list = (*s.mutable_fields())[key].mutable_list_value();
  for (double v : values) {
    list->add_values()->set_number_value(v);
  }
}
inline void SetStringList(Struct& s, const std::string& key,
                          std::initializer_list<std::string> values) {
  auto* list = (*s.mutable_fields())[key].mutable_list_value();
  for (const auto& v : values) {
    list->add_values()->set_string_value(v);
  }
}

// A field no stage config declares: ProtobufConfigParser rejects it.
inline Struct UnknownFieldConfig() {
  Struct s;
  Set(s, "definitely_not_a_field", 1);
  return s;
}

// ------------------------------------------------------------
// Payloads
// ------------------------------------------------------------
inline flowpipe::Payload MakePayload(const std::string& contents) {
  auto buffer = flowpipe::AllocatePayloadBuffer(contents.size());
  if (!contents.empty()) {
    std::memcpy(buffer.get(), contents.data(), contents.size());
  }
  return flowpipe::Payload(std::move(buffer), contents.size());
}

inline std::string ToString(const flowpipe::Payload& payload) {
  if (payload.empty()) {
    return {};
  }
  return std::string(reinterpret_cast<const char*>(payload.data()), payload.size);
}

// ------------------------------------------------------------
// Cancellation
// ------------------------------------------------------------
// Owns the stop flag a StageContext points at.
struct StopFlag {
  std::atomic<bool> flag{false};
  flowpipe::StageContext ctx;

  StopFlag() {
    ctx.stop = flowpipe::StopToken(&flag);
  }
  void Stop() {
    flag.store(true);
  }
};

// Requests stop on ctx after delay, from another thread. Leaving the scope
// first cancels the timer (without requesting stop) and joins.
class StopAfter {
 public:
  StopAfter(StopFlag& stop, std::chrono::milliseconds delay)
      : thread_([this, &stop, delay] {
          std::unique_lock<std::mutex> lock(mutex_);
          if (!cv_.wait_for(lock, delay, [this] { return cancelled_; })) {
            stop.Stop();
          }
        }) {}
  ~StopAfter() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      cancelled_ = true;
    }
    cv_.notify_all();
    thread_.join();
  }

 private:
  std::mutex mutex_;
  std::condition_variable cv_;
  bool cancelled_{false};
  std::thread thread_;
};

// Runs fn on another thread and joins it on scope exit.
class Background {
 public:
  template <typename Fn>
  explicit Background(Fn fn) : thread_(std::move(fn)) {}
  ~Background() {
    if (thread_.joinable()) {
      thread_.join();
    }
  }
  void Join() {
    thread_.join();
  }

 private:
  std::thread thread_;
};

// ------------------------------------------------------------
// Filesystem
// ------------------------------------------------------------
// A fresh directory under the system temp dir, removed on scope exit. Short
// enough for a unix socket path (sun_path is 108 bytes).
class TempDir {
 public:
  TempDir() {
    std::string templ = (std::filesystem::temp_directory_path() / "fpsp-XXXXXX").string();
    char* made = mkdtemp(templ.data());
    if (made == nullptr) {
      ADD_FAILURE() << "mkdtemp failed";
    }
    path_ = templ;
  }
  ~TempDir() {
    std::error_code ec;
    std::filesystem::remove_all(path_, ec);
  }
  const std::filesystem::path& path() const {
    return path_;
  }
  std::string File(const std::string& name) const {
    return (path_ / name).string();
  }

 private:
  std::filesystem::path path_;
};

// ------------------------------------------------------------
// Service-backed tests
// ------------------------------------------------------------
// Returns the environment variable or "" when unset.
inline std::string Env(const char* name) {
  const char* value = std::getenv(name);
  return value ? std::string(value) : std::string();
}

// Unique-per-run suffix so service-backed tests never see each other's data.
inline std::string UniqueName(const std::string& prefix) {
  static std::atomic<int> counter{0};
  return prefix + "-" + std::to_string(getpid()) + "-" +
         std::to_string(std::chrono::steady_clock::now().time_since_epoch().count()) + "-" +
         std::to_string(counter.fetch_add(1));
}

}  // namespace fpsp_test
