// Loads every Arrow plugin into one process the way flow-pipe's StageFactory
// does (dlopen RTLD_NOW | RTLD_LOCAL | RTLD_NODELETE), creates each stage and
// configures a csv_arrow_source + parquet_arrow_sink pair, as in
// flows/csv_to_parquet_arrow.yaml.
//
// The Arrow protos (arrow_common.proto and the fs protos) used to be linked
// statically into every plugin. libprotobuf is shared, so the second plugin's
// static initialisers registered the same files again in the generated pool
// and the process aborted ("File already registered"). Loading them together
// here is the regression check. Plugin paths come from the build
// (ARROW_PLUGIN_PATHS, ':'-separated, see tests/CMakeLists.txt).

#include <dlfcn.h>
#include <google/protobuf/struct.pb.h>
#include <gtest/gtest.h>

#include <chrono>
#include <filesystem>
#include <fstream>
#include <map>
#include <sstream>
#include <string>
#include <vector>

#include "flowpipe/configurable_stage.h"
#include "flowpipe/plugin.h"
#include "flowpipe/stage.h"

namespace {

std::vector<std::string> PluginPaths() {
  std::vector<std::string> paths;
  std::stringstream all(ARROW_PLUGIN_PATHS);
  std::string path;
  while (std::getline(all, path, ':')) {
    if (!path.empty()) {
      paths.push_back(path);
    }
  }
  return paths;
}

struct LoadedPlugin {
  void* handle = nullptr;
  flowpipe::CreateStageFn create = nullptr;
  flowpipe::DestroyStageFn destroy = nullptr;
};

LoadedPlugin Load(const std::string& path) {
  LoadedPlugin plugin;
  plugin.handle = dlopen(path.c_str(), RTLD_NOW | RTLD_LOCAL | RTLD_NODELETE);
  EXPECT_NE(plugin.handle, nullptr) << path << ": " << dlerror();
  if (plugin.handle == nullptr) {
    return plugin;
  }
  plugin.create = reinterpret_cast<flowpipe::CreateStageFn>(
      dlsym(plugin.handle, flowpipe::FLOWPIPE_CREATE_STAGE_SYMBOL));
  plugin.destroy = reinterpret_cast<flowpipe::DestroyStageFn>(
      dlsym(plugin.handle, flowpipe::FLOWPIPE_DESTROY_STAGE_SYMBOL));
  EXPECT_NE(plugin.create, nullptr) << path;
  EXPECT_NE(plugin.destroy, nullptr) << path;
  return plugin;
}

std::string StemOf(const std::string& path) {
  return std::filesystem::path(path).stem().string();  // libstage_<name>
}

}  // namespace

TEST(ArrowPluginDlopen, EveryArrowPluginLoadsIntoOneProcess) {
  const auto paths = PluginPaths();
  ASSERT_EQ(paths.size(), 8u);
  for (const auto& path : paths) {
    auto plugin = Load(path);
    ASSERT_NE(plugin.create, nullptr) << path;
    flowpipe::IStage* stage = plugin.create();
    ASSERT_NE(stage, nullptr) << path;
    EXPECT_FALSE(std::string(stage->name()).empty()) << path;
    plugin.destroy(stage);
  }
}

TEST(ArrowPluginDlopen, CsvSourceAndParquetSinkConfigureTogether) {
  std::map<std::string, LoadedPlugin> plugins;
  for (const auto& path : PluginPaths()) {
    plugins[StemOf(path)] = Load(path);
  }
  ASSERT_TRUE(plugins.contains("libstage_csv_arrow_source"));
  ASSERT_TRUE(plugins.contains("libstage_parquet_arrow_sink"));

  const auto dir = std::filesystem::temp_directory_path() / "flowpipe_arrow_dlopen_test" /
                   std::to_string(std::chrono::steady_clock::now().time_since_epoch().count());
  std::filesystem::create_directories(dir);
  const auto csv_path = dir / "input.csv";
  {
    std::ofstream csv(csv_path);
    csv << "id,name\n1,alpha\n2,beta\n";
  }

  google::protobuf::Struct source_config;
  (*source_config.mutable_fields())["path"].set_string_value(csv_path.string());
  google::protobuf::Struct sink_config;
  (*sink_config.mutable_fields())["path"].set_string_value((dir / "output.parquet").string());

  auto& source_plugin = plugins["libstage_csv_arrow_source"];
  auto& sink_plugin = plugins["libstage_parquet_arrow_sink"];
  ASSERT_NE(source_plugin.create, nullptr);
  ASSERT_NE(sink_plugin.create, nullptr);
  flowpipe::IStage* source = source_plugin.create();
  flowpipe::IStage* sink = sink_plugin.create();
  ASSERT_NE(source, nullptr);
  ASSERT_NE(sink, nullptr);

  auto* source_configurable = dynamic_cast<flowpipe::ConfigurableStage*>(source);
  auto* sink_configurable = dynamic_cast<flowpipe::ConfigurableStage*>(sink);
  ASSERT_NE(source_configurable, nullptr);
  ASSERT_NE(sink_configurable, nullptr);
  EXPECT_TRUE(source_configurable->configure(source_config));
  EXPECT_TRUE(sink_configurable->configure(sink_config));

  source_plugin.destroy(source);
  sink_plugin.destroy(sink);
  std::filesystem::remove_all(dir);
}
