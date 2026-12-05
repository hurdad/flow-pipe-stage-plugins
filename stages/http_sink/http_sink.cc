#include <google/protobuf/struct.pb.h>

#include <cctype>
#include <curlpp/Easy.hpp>
#include <curlpp/Exception.hpp>
#include <curlpp/Infos.hpp>
#include <curlpp/Options.hpp>
#include <curlpp/cURLpp.hpp>
#include <list>
#include <stdexcept>
#include <string>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"
#include "http_sink.pb.h"

using namespace flowpipe;

using HttpSinkConfig = flowpipe::v1::stages::http::sink::v1::HttpSinkConfig;

namespace {
HttpSinkConfig::Method ResolveMethod(HttpSinkConfig::Method method) {
  if (method == HttpSinkConfig::METHOD_UNSPECIFIED) {
    return HttpSinkConfig::METHOD_POST;
  }
  return method;
}

std::string BuildHeader(const HttpSinkConfig::Header& header) {
  return header.name() + ": " + header.value();
}

// Only plain HTTP(S) endpoints: libcurl would otherwise follow file://,
// gopher:// and friends from a URL taken verbatim from the flow spec.
bool HasHttpScheme(const std::string& url) {
  auto starts_with = [&url](const std::string& prefix) {
    if (url.size() < prefix.size()) {
      return false;
    }
    for (size_t i = 0; i < prefix.size(); ++i) {
      if (std::tolower(static_cast<unsigned char>(url[i])) != prefix[i]) {
        return false;
      }
    }
    return true;
  };
  return starts_with("http://") || starts_with("https://");
}

// The response body is not used; without a write callback libcurl writes it
// to stdout, interleaving remote content with the runtime's own output.
size_t DiscardResponse(char*, size_t size, size_t nmemb) {
  return size * nmemb;
}
}  // namespace

// ============================================================
// HttpSink
// ============================================================
class HttpSink final : public ISinkStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "http_sink";
  }

  HttpSink() {
    FP_LOG_INFO("http_sink constructed");
  }

  ~HttpSink() override {
    FP_LOG_INFO("http_sink destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    HttpSinkConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<HttpSinkConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("http_sink invalid config: " + error);
      return false;
    }

    if (cfg.url().empty()) {
      FP_LOG_ERROR("http_sink requires url");
      return false;
    }

    if (!HasHttpScheme(cfg.url())) {
      FP_LOG_ERROR("http_sink url must be http:// or https://");
      return false;
    }

    HttpSinkConfig::Method method = ResolveMethod(cfg.method());
    if (method != HttpSinkConfig::METHOD_POST && method != HttpSinkConfig::METHOD_PUT) {
      FP_LOG_ERROR("http_sink method must be POST or PUT");
      return false;
    }

    uint32_t timeout_ms = cfg.timeout_ms();
    if (timeout_ms == 0) {
      timeout_ms = 5000;
    }
    const uint32_t connect_timeout_ms =
        cfg.connect_timeout_ms() == 0 ? timeout_ms : cfg.connect_timeout_ms();

    std::list<std::string> new_headers;
    std::string content_type = cfg.content_type();
    if (content_type.empty()) {
      content_type = "application/json";
    }
    new_headers.emplace_back("Content-Type: " + content_type);

    for (const auto& header : cfg.headers()) {
      if (header.name().empty()) {
        FP_LOG_WARN("http_sink ignoring header with empty name");
        continue;
      }
      new_headers.emplace_back(BuildHeader(header));
    }

    config_ = std::move(cfg);
    method_ = method;
    timeout_ms_ = timeout_ms;
    connect_timeout_ms_ = connect_timeout_ms;
    headers_ = std::move(new_headers);

    FP_LOG_INFO("http_sink configured");
    return true;
  }

  // ------------------------------------------------------------
  // ISinkStage
  // ------------------------------------------------------------
  void consume(StageContext& ctx, const Payload& payload) override {
    if (ctx.stop.stop_requested()) {
      FP_LOG_DEBUG("http_sink stop requested, skipping payload");
      return;
    }

    if (config_.url().empty()) {
      throw std::runtime_error("http_sink not configured");
    }

    // A transport error or a non-2xx answer means the payload was not
    // delivered: throw so the runtime fails the flow instead of dropping it.
    long response_code = 0;
    try {
      request_.reset();
      request_.setOpt(curlpp::options::Url(config_.url()));
      // CURLOPT_TIMEOUT takes seconds; the config is in milliseconds.
      request_.setOpt(curlpp::OptionTrait<long, CURLOPT_TIMEOUT_MS>(timeout_ms_));
      request_.setOpt(curlpp::OptionTrait<long, CURLOPT_CONNECTTIMEOUT_MS>(connect_timeout_ms_));
      request_.setOpt(curlpp::OptionTrait<std::string, CURLOPT_PROTOCOLS_STR>("http,https"));
      request_.setOpt(curlpp::OptionTrait<std::string, CURLOPT_REDIR_PROTOCOLS_STR>("http,https"));
      request_.setOpt(curlpp::options::NoSignal(true));
      request_.setOpt(curlpp::options::WriteFunction(DiscardResponse));
      request_.setOpt(curlpp::options::HttpHeader(headers_));

      std::string body(reinterpret_cast<const char*>(payload.data()), payload.size);
      request_.setOpt(curlpp::options::PostFields(body));
      request_.setOpt(curlpp::options::PostFieldSize(static_cast<long>(body.size())));

      if (method_ == HttpSinkConfig::METHOD_PUT) {
        request_.setOpt(curlpp::options::CustomRequest("PUT"));
      } else {
        request_.setOpt(curlpp::options::Post(true));
      }

      request_.perform();
      response_code = curlpp::infos::ResponseCode::get(request_);
    } catch (const curlpp::RuntimeError& err) {
      throw std::runtime_error(std::string("http_sink request failed: ") + err.what());
    } catch (const curlpp::LogicError& err) {
      throw std::runtime_error(std::string("http_sink curl logic error: ") + err.what());
    }

    if (response_code < 200 || response_code >= 300) {
      throw std::runtime_error("http_sink non-success response: " + std::to_string(response_code));
    }

    FP_LOG_DEBUG("http_sink sent payload");
  }

 private:
  HttpSinkConfig config_{};
  HttpSinkConfig::Method method_{HttpSinkConfig::METHOD_POST};
  uint32_t timeout_ms_{5000};
  uint32_t connect_timeout_ms_{5000};
  curlpp::Cleanup cleanup_{};
  curlpp::Easy request_{};
  std::list<std::string> headers_{};
};

// ============================================================
// Plugin entry points
// ============================================================
// Lets the runtime check that this plugin was built against compatible headers.
FLOWPIPE_DECLARE_STAGE_ABI();

extern "C" {

FLOWPIPE_PLUGIN_API
IStage* flowpipe_create_stage() {
  FP_LOG_INFO("creating http_sink stage");
  return new HttpSink();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying http_sink stage");
  delete stage;
}

}  // extern "C"
