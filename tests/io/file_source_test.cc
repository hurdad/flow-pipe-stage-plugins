#include <zlib.h>

#include <fstream>

#include "stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_file_source
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_file_source
#define flowpipe_destroy_stage flowpipe_destroy_stage_file_source
#include "stages/file_source/file_source.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;

namespace {
Struct PathConfig(const std::string& path, const std::string& compression = "") {
  Struct config;
  Set(config, "path", path);
  if (!compression.empty()) {
    Set(config, "compression", compression);
  }
  return config;
}

void WriteFile(const std::string& path, const std::string& contents) {
  std::ofstream out(path, std::ios::binary);
  out << contents;
}

void WriteGzip(const std::string& path, const std::string& contents) {
  gzFile file = gzopen(path.c_str(), "wb");
  ASSERT_NE(file, nullptr);
  ASSERT_EQ(gzwrite(file, contents.data(), static_cast<unsigned>(contents.size())),
            static_cast<int>(contents.size()));
  ASSERT_EQ(gzclose(file), Z_OK);
}
}  // namespace

TEST(FileSourceIoTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_file_source();
  EXPECT_EQ(stage->name(), "file_source");
  flowpipe_destroy_stage_file_source(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_file_source(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(FileSourceIoTest, RejectsInvalidConfig) {
  FileSource stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));  // no path
  Struct bad_enum;
  Set(bad_enum, "path", "/tmp/x");
  Set(bad_enum, "compression", 42);
  EXPECT_FALSE(stage.configure(bad_enum));
}

TEST(FileSourceIoTest, EmitsWholeFileOnceThenEndsStream) {
  TempDir dir;
  const std::string path = dir.File("data.bin");
  const std::string contents("line1\nline2\0tail", 16);
  WriteFile(path, contents);

  FileSource stage;
  ASSERT_TRUE(stage.configure(PathConfig(path)));
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));
  EXPECT_EQ(ToString(payload), contents);
  // A file is a finite stream: the second call is a real end-of-stream.
  flowpipe::Payload second;
  EXPECT_FALSE(stage.produce(ctx, second));
  EXPECT_FALSE(stage.produce(ctx, second));

  // Reconfiguring rearms the source.
  ASSERT_TRUE(stage.configure(PathConfig(path, "COMPRESSION_NONE")));
  ASSERT_TRUE(stage.produce(ctx, second));
  EXPECT_EQ(ToString(second), contents);
}

TEST(FileSourceIoTest, EmptyFileIsAnEmptyPayload) {
  TempDir dir;
  const std::string path = dir.File("empty");
  WriteFile(path, "");
  FileSource stage;
  ASSERT_TRUE(stage.configure(PathConfig(path)));
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  ASSERT_TRUE(stage.produce(ctx, payload));
  EXPECT_EQ(payload.size, 0u);
}

TEST(FileSourceIoTest, GzipWithMaxBytesAndAutoDetection) {
  TempDir dir;
  const std::string path = dir.File("big.gz");
  std::string contents;
  for (int i = 0; i < 5000; ++i) {
    contents += "row-" + std::to_string(i) + "\n";
  }
  WriteGzip(path, contents);

  flowpipe::StageContext ctx;
  {
    FileSource stage;  // larger than one 8 KiB read chunk
    ASSERT_TRUE(stage.configure(PathConfig(path, "COMPRESSION_AUTO")));
    flowpipe::Payload payload;
    ASSERT_TRUE(stage.produce(ctx, payload));
    EXPECT_EQ(ToString(payload), contents);
  }
  {
    FileSource stage;
    auto config = PathConfig(path, "COMPRESSION_GZIP");
    Set(config, "max_bytes", 10000);
    ASSERT_TRUE(stage.configure(config));
    flowpipe::Payload payload;
    ASSERT_TRUE(stage.produce(ctx, payload));
    EXPECT_EQ(ToString(payload), contents.substr(0, 10000));
  }
  {
    // AUTO on a name without .gz reads raw bytes.
    const std::string plain = dir.File("plain.txt");
    WriteFile(plain, "raw");
    FileSource stage;
    ASSERT_TRUE(stage.configure(PathConfig(plain, "COMPRESSION_AUTO")));
    flowpipe::Payload payload;
    ASSERT_TRUE(stage.produce(ctx, payload));
    EXPECT_EQ(ToString(payload), "raw");
  }
}

TEST(FileSourceIoTest, UnreadableFilesThrowInsteadOfEndingTheStream) {
  TempDir dir;
  flowpipe::StageContext ctx;
  flowpipe::Payload payload;
  {
    FileSource stage;
    ASSERT_TRUE(stage.configure(PathConfig(dir.File("missing.txt"))));
    EXPECT_THROW(stage.produce(ctx, payload), std::runtime_error);
  }
  {
    FileSource stage;
    ASSERT_TRUE(stage.configure(PathConfig(dir.path().string())));  // a directory
    EXPECT_THROW(stage.produce(ctx, payload), std::runtime_error);
  }
  {
    FileSource stage;
    ASSERT_TRUE(stage.configure(PathConfig(dir.File("missing.gz"), "COMPRESSION_GZIP")));
    EXPECT_THROW(stage.produce(ctx, payload), std::runtime_error);
  }
  {
    // A gzip header followed by garbage: a corrupt stream.
    const std::string corrupt = dir.File("corrupt.gz");
    WriteFile(corrupt, std::string("\x1f\x8b\x08\x00\x00\x00\x00\x00\x00\x03", 10) +
                           std::string(64, '\xff'));
    FileSource stage;
    ASSERT_TRUE(stage.configure(PathConfig(corrupt, "COMPRESSION_GZIP")));
    EXPECT_THROW(stage.produce(ctx, payload), std::runtime_error);
  }
}

TEST(FileSourceIoTest, StopRequestedEndsStream) {
  TempDir dir;
  const std::string path = dir.File("x");
  WriteFile(path, "x");
  FileSource stage;
  ASSERT_TRUE(stage.configure(PathConfig(path)));
  StopFlag stop;
  stop.Stop();
  flowpipe::Payload payload;
  EXPECT_FALSE(stage.produce(stop.ctx, payload));
}
