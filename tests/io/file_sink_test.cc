#include <zlib.h>

#include <filesystem>
#include <fstream>

#include "stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_file_sink
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_file_sink
#define flowpipe_destroy_stage flowpipe_destroy_stage_file_sink
#include "stages/file_sink/file_sink.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;

namespace {
Struct SinkConfig(const std::string& path, bool append, const std::string& compression = "",
                  int level = 0) {
  Struct config;
  Set(config, "path", path);
  Set(config, "append", append);
  if (!compression.empty()) {
    Set(config, "compression", compression);
  }
  if (level != 0) {
    Set(config, "compression_level", level);
  }
  return config;
}

std::string ReadFile(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  return std::string((std::istreambuf_iterator<char>(in)), std::istreambuf_iterator<char>());
}

std::string ReadGzip(const std::string& path) {
  gzFile file = gzopen(path.c_str(), "rb");
  EXPECT_NE(file, nullptr);
  std::string out;
  char buf[4096];
  int n = 0;
  while ((n = gzread(file, buf, sizeof(buf))) > 0) {
    out.append(buf, static_cast<size_t>(n));
  }
  gzclose(file);
  return out;
}
}  // namespace

TEST(FileSinkIoTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_file_sink();
  EXPECT_EQ(stage->name(), "file_sink");
  flowpipe_destroy_stage_file_sink(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_file_sink(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(FileSinkIoTest, RejectsInvalidConfig) {
  FileSink stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
  Struct bad_enum;
  Set(bad_enum, "path", "/tmp/x");
  Set(bad_enum, "compression", 42);
  EXPECT_FALSE(stage.configure(bad_enum));
}

TEST(FileSinkIoTest, TruncateModeKeepsEveryPayloadOfTheStream) {
  TempDir dir;
  const std::string path = dir.File("out.txt");
  std::ofstream(path) << "stale contents from a previous run";

  FileSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(path, false)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("a,"));
  stage.consume(ctx, flowpipe::Payload());  // empty: skipped
  stage.consume(ctx, MakePayload("b,"));
  stage.consume(ctx, MakePayload("c"));
  // Truncated once at the start of the stream, not on every payload.
  EXPECT_EQ(ReadFile(path), "a,b,c");

  // A new configure() starts a new stream and truncates again.
  ASSERT_TRUE(stage.configure(SinkConfig(path, false, "COMPRESSION_NONE")));
  stage.consume(ctx, MakePayload("fresh"));
  EXPECT_EQ(ReadFile(path), "fresh");
}

TEST(FileSinkIoTest, AppendModeKeepsExistingContents) {
  TempDir dir;
  const std::string path = dir.File("log.txt");
  std::ofstream(path) << "existing|";
  FileSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(path, true)));
  flowpipe::StageContext ctx;
  stage.consume(ctx, MakePayload("one|"));
  stage.consume(ctx, MakePayload("two"));
  EXPECT_EQ(ReadFile(path), "existing|one|two");
}

TEST(FileSinkIoTest, GzipMultiPayloadAndLevels) {
  TempDir dir;
  flowpipe::StageContext ctx;
  for (int level : {0, 1, 9, 12}) {  // <=0 and >9 use zlib's default level
    const std::string path = dir.File("out-" + std::to_string(level) + ".gz");
    FileSink stage;
    ASSERT_TRUE(stage.configure(SinkConfig(path, false, "COMPRESSION_GZIP", level)));
    stage.consume(ctx, MakePayload("alpha "));
    stage.consume(ctx, MakePayload("beta"));
    EXPECT_EQ(ReadGzip(path), "alpha beta") << "level " << level;
  }
  const std::string appended = dir.File("appended.gz");
  {
    FileSink first;
    ASSERT_TRUE(first.configure(SinkConfig(appended, false, "COMPRESSION_GZIP")));
    first.consume(ctx, MakePayload("1"));
  }
  FileSink second;
  ASSERT_TRUE(second.configure(SinkConfig(appended, true, "COMPRESSION_GZIP")));
  second.consume(ctx, MakePayload("2"));
  EXPECT_EQ(ReadGzip(appended), "12");
}

TEST(FileSinkIoTest, WriteFailuresThrowInsteadOfDropping) {
  TempDir dir;
  flowpipe::StageContext ctx;
  {
    FileSink stage;  // parent directory does not exist
    ASSERT_TRUE(stage.configure(SinkConfig(dir.File("missing/out.txt"), false)));
    EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
  }
  {
    FileSink stage;
    ASSERT_TRUE(stage.configure(SinkConfig(dir.File("missing/out.gz"), false, "COMPRESSION_GZIP")));
    EXPECT_THROW(stage.consume(ctx, MakePayload("x")), std::runtime_error);
  }
  if (std::filesystem::exists("/dev/full")) {
    // Opens fine, every write fails with ENOSPC.
    FileSink raw;
    ASSERT_TRUE(raw.configure(SinkConfig("/dev/full", true)));
    EXPECT_THROW(raw.consume(ctx, MakePayload(std::string(1 << 16, 'x'))), std::runtime_error);
    FileSink gz;
    ASSERT_TRUE(gz.configure(SinkConfig("/dev/full", true, "COMPRESSION_GZIP")));
    EXPECT_THROW(gz.consume(ctx, MakePayload(std::string(1 << 16, 'x'))), std::runtime_error);
  }
}

TEST(FileSinkIoTest, StopRequestedSkipsPayload) {
  TempDir dir;
  const std::string path = dir.File("never.txt");
  FileSink stage;
  ASSERT_TRUE(stage.configure(SinkConfig(path, false)));
  StopFlag stop;
  stop.Stop();
  stage.consume(stop.ctx, MakePayload("x"));
  EXPECT_FALSE(std::filesystem::exists(path));
}
