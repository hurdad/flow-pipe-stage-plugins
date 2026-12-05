#include <mutex>
#include <vector>

#include "socket_test_support.h"
#include "stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_http_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_http_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_http_sink
#include "stages/http_sink/http_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;
using namespace std::chrono_literals;

namespace {

struct Request {
  std::string method;
  std::string target;
  std::string headers;  // raw header block, lower-cased
  std::string body;
};

// Minimal HTTP/1.1 server on a loopback port: one request per connection,
// answers with a fixed status after an optional delay.
class TinyHttpServer {
 public:
  explicit TinyHttpServer(int status = 200, std::chrono::milliseconds delay = 0ms)
      : status_(status), delay_(delay) {
    listener_ = TcpListener(&port_);
    thread_ = std::thread([this] { Serve(); });
  }
  ~TinyHttpServer() {
    stopping_ = true;
    thread_.join();
  }

  std::string Url(const std::string& path = "/ingest") const {
    return "http://127.0.0.1:" + std::to_string(port_) + path;
  }

  std::vector<Request> requests() {
    std::lock_guard<std::mutex> lock(mutex_);
    return requests_;
  }

 private:
  void Serve() {
    while (!stopping_) {
      pollfd pfd{listener_.get(), POLLIN, 0};
      if (poll(&pfd, 1, 20) <= 0) {
        continue;
      }
      Fd conn(accept(listener_.get(), nullptr, nullptr));
      if (!conn.valid()) {
        continue;
      }
      Request request;
      if (!ReadRequest(conn.get(), request)) {
        continue;
      }
      {
        std::lock_guard<std::mutex> lock(mutex_);
        requests_.push_back(request);
      }
      const auto deadline = std::chrono::steady_clock::now() + delay_;
      while (!stopping_ && std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(5ms);
      }
      const std::string body = "RESPONSE-BODY-MUST-NOT-REACH-STDOUT";
      const std::string response = "HTTP/1.1 " + std::to_string(status_) +
                                   " Status\r\nContent-Length: " + std::to_string(body.size()) +
                                   "\r\nConnection: close\r\n\r\n" + body;
      send(conn.get(), response.data(), response.size(), MSG_NOSIGNAL);
    }
  }

  static bool ReadRequest(int fd, Request& request) {
    std::string data;
    char buf[4096];
    size_t header_end = std::string::npos;
    while ((header_end = data.find("\r\n\r\n")) == std::string::npos) {
      pollfd pfd{fd, POLLIN, 0};
      if (poll(&pfd, 1, 2000) <= 0) {
        return false;
      }
      ssize_t n = recv(fd, buf, sizeof(buf), 0);
      if (n <= 0) {
        return false;
      }
      data.append(buf, static_cast<size_t>(n));
    }
    std::string head = data.substr(0, header_end);
    for (auto& c : head) {
      c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
    }
    const size_t first_space = data.find(' ');
    const size_t second_space = data.find(' ', first_space + 1);
    request.method = data.substr(0, first_space);
    request.target = data.substr(first_space + 1, second_space - first_space - 1);
    request.headers = head;

    size_t content_length = 0;
    const size_t cl = head.find("content-length:");
    if (cl != std::string::npos) {
      content_length = std::stoul(head.substr(cl + 15));
    }
    std::string body = data.substr(header_end + 4);
    while (body.size() < content_length) {
      pollfd pfd{fd, POLLIN, 0};
      if (poll(&pfd, 1, 2000) <= 0) {
        return false;
      }
      ssize_t n = recv(fd, buf, sizeof(buf), 0);
      if (n <= 0) {
        return false;
      }
      body.append(buf, static_cast<size_t>(n));
    }
    request.body = body;
    return true;
  }

  int status_;
  std::chrono::milliseconds delay_;
  uint16_t port_{0};
  Fd listener_;
  std::atomic<bool> stopping_{false};
  std::mutex mutex_;
  std::vector<Request> requests_;
  std::thread thread_;
};

Struct UrlConfig(const std::string& url) {
  Struct config;
  Set(config, "url", url);
  return config;
}

}  // namespace

TEST(HttpSinkTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_http_sink();
  EXPECT_EQ(stage->name(), "http_sink");
  flowpipe_destroy_stage_http_sink(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_http_sink(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(HttpSinkTest, RejectsInvalidConfig) {
  HttpSink stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));  // no url
  // Only http(s): no file://, ftp://, gopher:// from a flow spec.
  EXPECT_FALSE(stage.configure(UrlConfig("file:///etc/passwd")));
  EXPECT_FALSE(stage.configure(UrlConfig("ftp://127.0.0.1/x")));
  EXPECT_FALSE(stage.configure(UrlConfig("http:/")));
  auto bad_method = UrlConfig("http://127.0.0.1/");
  Set(bad_method, "method", 7);
  EXPECT_FALSE(stage.configure(bad_method));
}

TEST(HttpSinkTest, PostsPayloadWithDefaultContentTypeAndHeaders) {
  TinyHttpServer server;
  HttpSink stage;
  auto config = UrlConfig(server.Url());
  auto* headers = (*config.mutable_fields())["headers"].mutable_list_value();
  auto* h1 = headers->add_values()->mutable_struct_value();
  Set(*h1, "name", "X-Flow");
  Set(*h1, "value", "pipe");
  auto* h2 = headers->add_values()->mutable_struct_value();
  Set(*h2, "name", "");  // ignored
  Set(*h2, "value", "orphan");
  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  const std::string body("{\"a\":1}\0binary", 14);
  stage.consume(ctx, MakePayload(body));

  auto requests = server.requests();
  ASSERT_EQ(requests.size(), 1u);
  EXPECT_EQ(requests[0].method, "POST");
  EXPECT_EQ(requests[0].target, "/ingest");
  EXPECT_NE(requests[0].headers.find("content-type: application/json"), std::string::npos);
  EXPECT_NE(requests[0].headers.find("x-flow: pipe"), std::string::npos);
  EXPECT_EQ(requests[0].headers.find("orphan"), std::string::npos);
  EXPECT_EQ(requests[0].body, body);
}

TEST(HttpSinkTest, PutWithCustomContentTypeAndUppercaseScheme) {
  TinyHttpServer server(204);
  HttpSink stage;
  std::string url = server.Url("/put");
  url.replace(0, 4, "HTTP");
  auto config = UrlConfig(url);
  Set(config, "method", "METHOD_PUT");
  Set(config, "content_type", "application/octet-stream");
  Set(config, "timeout_ms", 2000);
  Set(config, "connect_timeout_ms", 500);
  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("first"));
  stage.consume(ctx, MakePayload("second"));  // the handle is reusable

  auto requests = server.requests();
  ASSERT_EQ(requests.size(), 2u);
  EXPECT_EQ(requests[0].method, "PUT");
  EXPECT_EQ(requests[1].body, "second");
  EXPECT_NE(requests[0].headers.find("content-type: application/octet-stream"), std::string::npos);
}

TEST(HttpSinkTest, ResponseBodyIsNotWrittenToStdout) {
  TinyHttpServer server;
  HttpSink stage;
  ASSERT_TRUE(stage.configure(UrlConfig(server.Url())));
  flowpipe::StageContext ctx;
  testing::internal::CaptureStdout();
  stage.consume(ctx, MakePayload("x"));
  const std::string out = testing::internal::GetCapturedStdout();
  EXPECT_EQ(out.find("RESPONSE-BODY"), std::string::npos) << out;
}

TEST(HttpSinkTest, NonSuccessStatusThrows) {
  TinyHttpServer server(500);
  HttpSink stage;
  ASSERT_TRUE(stage.configure(UrlConfig(server.Url())));
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}

TEST(HttpSinkTest, ConnectionRefusedThrows) {
  HttpSink stage;
  ASSERT_TRUE(stage.configure(
      UrlConfig("http://127.0.0.1:" + std::to_string(FreePort(SOCK_STREAM)) + "/")));
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}

TEST(HttpSinkTest, TimeoutIsMilliseconds) {
  // timeout_ms used to be passed to CURLOPT_TIMEOUT, which takes seconds:
  // 300 meant five minutes.
  TinyHttpServer server(200, 3000ms);
  HttpSink stage;
  auto config = UrlConfig(server.Url());
  Set(config, "timeout_ms", 300);
  ASSERT_TRUE(stage.configure(config));
  flowpipe::StageContext ctx;
  const auto start = std::chrono::steady_clock::now();
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
  EXPECT_LT(std::chrono::steady_clock::now() - start, 2000ms);
}

TEST(HttpSinkTest, StopAndUnconfigured) {
  HttpSink stage;
  StopFlag stop;
  stop.Stop();
  EXPECT_NO_THROW(stage.consume(stop.ctx, MakePayload("ignored")));
  flowpipe::StageContext ctx;
  EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
}
