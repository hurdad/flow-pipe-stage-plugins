#include <google/protobuf/struct.pb.h>
#include <zlib.h>

#include <fstream>
#include <stdexcept>
#include <string>

#include "file_sink.pb.h"
#include "flowpipe/configurable_stage.h"
#include "flowpipe/observability/logging.h"
#include "flowpipe/plugin.h"
#include "flowpipe/protobuf_config.h"
#include "flowpipe/stage.h"

using namespace flowpipe;

using FileSinkConfig = flowpipe::v1::stages::file::sink::v1::FileSinkConfig;

namespace file_sink_internal {
using CompressionType = FileSinkConfig::CompressionType;

bool ResolveCompression(CompressionType compression, CompressionType& out_type) {
  switch (compression) {
    case FileSinkConfig::COMPRESSION_UNSPECIFIED:
    case FileSinkConfig::COMPRESSION_NONE:
      out_type = FileSinkConfig::COMPRESSION_NONE;
      return true;
    case FileSinkConfig::COMPRESSION_GZIP:
      out_type = FileSinkConfig::COMPRESSION_GZIP;
      return true;
    default:
      return false;
  }
}

std::string BuildGzipMode(bool append, int compression_level) {
  std::string mode = append ? "ab" : "wb";
  if (compression_level > 0 && compression_level <= 9) {
    mode.push_back(static_cast<char>('0' + compression_level));
  }
  return mode;
}
}  // namespace file_sink_internal

// ============================================================
// FileSink
// ============================================================
class FileSink final : public ISinkStage, public ConfigurableStage {
 public:
  std::string name() const override {
    return "file_sink";
  }

  FileSink() {
    FP_LOG_INFO("file_sink constructed");
  }

  ~FileSink() override {
    FP_LOG_INFO("file_sink destroyed");
  }

  // ------------------------------------------------------------
  // ConfigurableStage
  // ------------------------------------------------------------
  bool configure(const google::protobuf::Struct& config) override {
    FileSinkConfig cfg;
    std::string error;
    if (!ProtobufConfigParser<FileSinkConfig>::Parse(config, &cfg, &error)) {
      FP_LOG_ERROR("file_sink invalid config: " + error);
      return false;
    }

    if (cfg.path().empty()) {
      FP_LOG_ERROR("file_sink requires path");
      return false;
    }

    file_sink_internal::CompressionType compression;
    if (!file_sink_internal::ResolveCompression(cfg.compression(), compression)) {
      FP_LOG_ERROR("file_sink unsupported compression enum value");
      return false;
    }

    config_ = std::move(cfg);
    compression_ = compression;
    wrote_since_configure_ = false;

    FP_LOG_INFO("file_sink configured");
    return true;
  }

  // ------------------------------------------------------------
  // ISinkStage
  // ------------------------------------------------------------
  void consume(StageContext& ctx, const Payload& payload) override {
    if (ctx.stop.stop_requested()) {
      FP_LOG_DEBUG("file_sink stop requested, skipping payload");
      return;
    }

    if (payload.empty()) {
      FP_LOG_DEBUG("file_sink received empty payload");
      return;
    }

    // append=false truncates once, on the first payload after configure();
    // later payloads append, so a multi-payload stream keeps every payload
    // instead of only the last one.
    const bool append = config_.append() || wrote_since_configure_;

    // A failed write loses the payload: throw so the runtime fails the flow.
    switch (compression_) {
      case FileSinkConfig::COMPRESSION_NONE: {
        std::ios_base::openmode mode = std::ios::binary;
        mode |= append ? std::ios::app : std::ios::trunc;
        std::ofstream output(config_.path(), mode);
        if (!output.is_open()) {
          throw std::runtime_error("file_sink failed to open file: " + config_.path());
        }

        output.write(reinterpret_cast<const char*>(payload.data()),
                     static_cast<std::streamsize>(payload.size));
        output.flush();
        if (!output.good()) {
          throw std::runtime_error("file_sink failed to write file: " + config_.path());
        }
        break;
      }
      case FileSinkConfig::COMPRESSION_GZIP:
      default: {
        std::string mode = file_sink_internal::BuildGzipMode(append, config_.compression_level());
        gzFile file = gzopen(config_.path().c_str(), mode.c_str());
        if (!file) {
          throw std::runtime_error("file_sink failed to open gzip file: " + config_.path());
        }

        int written = gzwrite(file, payload.data(), static_cast<unsigned int>(payload.size));
        // gzclose flushes the deflate stream; check it even when gzwrite
        // reported success, as that is where a full disk shows up.
        const int close_result = gzclose(file);
        if (written <= 0 || close_result != Z_OK) {
          throw std::runtime_error("file_sink failed to write gzip file: " + config_.path());
        }
        break;
      }
    }
    wrote_since_configure_ = true;

    FP_LOG_DEBUG("file_sink wrote payload to file");
  }

 private:
  FileSinkConfig config_{};
  file_sink_internal::CompressionType compression_{FileSinkConfig::COMPRESSION_NONE};
  bool wrote_since_configure_{false};
};

// ============================================================
// Plugin entry points
// ============================================================
// Lets the runtime check that this plugin was built against compatible headers.
FLOWPIPE_DECLARE_STAGE_ABI();

extern "C" {

FLOWPIPE_PLUGIN_API
IStage* flowpipe_create_stage() {
  FP_LOG_INFO("creating file_sink stage");
  return new FileSink();
}

FLOWPIPE_PLUGIN_API
void flowpipe_destroy_stage(IStage* stage) {
  FP_LOG_INFO("destroying file_sink stage");
  delete stage;
}

}  // extern "C"
