#include <fstream>
#include <opencv2/core.hpp>
#include <opencv2/imgcodecs.hpp>

#include "stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_opencv_dnn
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_opencv_dnn
#define flowpipe_destroy_stage flowpipe_destroy_stage_opencv_dnn
#include "stages/opencv_dnn_inference_transform/opencv_dnn_inference_transform.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;

namespace {

// ------------------------------------------------------------
// A tiny ONNX model, hand-encoded so the test needs no model download and no
// onnx Python package: input "input" float[1,3,4,4] -> Relu -> "out".
// ------------------------------------------------------------
std::string Varint(uint64_t value) {
  std::string out;
  while (value >= 0x80) {
    out.push_back(static_cast<char>((value & 0x7F) | 0x80));
    value >>= 7;
  }
  out.push_back(static_cast<char>(value));
  return out;
}

std::string VarintField(int field, uint64_t value) {
  return Varint(static_cast<uint64_t>(field) << 3) + Varint(value);
}

std::string LenField(int field, const std::string& bytes) {
  return Varint((static_cast<uint64_t>(field) << 3) | 2) + Varint(bytes.size()) + bytes;
}

std::string FloatTensorValueInfo(const std::string& name, std::initializer_list<int> dims) {
  std::string shape;
  for (int d : dims) {
    shape += LenField(1, VarintField(1, static_cast<uint64_t>(d)));  // dim { dim_value }
  }
  // TypeProto.tensor_type { elem_type = FLOAT, shape }
  const std::string tensor_type = VarintField(1, 1) + LenField(2, shape);
  return LenField(1, name) + LenField(2, LenField(1, tensor_type));
}

std::string ReluModel() {
  const std::string node =
      LenField(1, "input") + LenField(2, "out") + LenField(3, "relu") + LenField(4, "Relu");
  const std::string graph = LenField(1, node) + LenField(2, "g") +
                            LenField(11, FloatTensorValueInfo("input", {1, 3, 4, 4})) +
                            LenField(12, FloatTensorValueInfo("out", {1, 3, 4, 4}));
  return VarintField(1, 7)                  // ir_version
         + LenField(8, VarintField(2, 13))  // opset_import { version: 13 }
         + LenField(7, graph);              // graph
}

std::string WriteFile(const TempDir& dir, const std::string& name, const std::string& bytes) {
  const std::string path = dir.File(name);
  std::ofstream(path, std::ios::binary) << bytes;
  return path;
}

flowpipe::Payload GrayPng(int size, int value) {
  cv::Mat image(size, size, CV_8UC3, cv::Scalar(value, value, value));
  std::vector<uint8_t> encoded;
  EXPECT_TRUE(cv::imencode(".png", image, encoded));
  return MakePayload(std::string(encoded.begin(), encoded.end()));
}

Struct ModelConfig(const std::string& model_path) {
  Struct config;
  Set(config, "model_path", model_path);
  Set(config, "input_width", 4);
  Set(config, "input_height", 4);
  return config;
}

}  // namespace

TEST(OpenCVDnnInferenceTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_opencv_dnn();
  EXPECT_EQ(stage->name(), "opencv_dnn_inference_transform");
  flowpipe_destroy_stage_opencv_dnn(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_opencv_dnn(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(OpenCVDnnInferenceTest, RejectsInvalidConfig) {
  TempDir dir;
  OpenCVDnnInference stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));  // no model_path
  EXPECT_FALSE(stage.configure(ModelConfig(dir.File("missing.onnx"))));

  const std::string model = WriteFile(dir, "relu.onnx", ReluModel());
  auto missing_config = ModelConfig(model);
  Set(missing_config, "config_path", dir.File("missing.cfg"));
  EXPECT_FALSE(stage.configure(missing_config));

  // Exists but is not a model: readNet throws, configure reports it.
  EXPECT_FALSE(stage.configure(ModelConfig(WriteFile(dir, "garbage.onnx", "not a model"))));
}

TEST(OpenCVDnnInferenceTest, RunsInferenceAndEmitsJson) {
  TempDir dir;
  OpenCVDnnInference stage;
  auto config = ModelConfig(WriteFile(dir, "relu.onnx", ReluModel()));
  Set(config, "scale", 1.0 / 255.0);
  SetNumberList(config, "mean_values", {0.5});
  Set(config, "swap_rb", true);
  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  flowpipe::Payload output;
  stage.process(ctx, GrayPng(8, 255), output);
  const std::string json = ToString(output);
  ASSERT_FALSE(json.empty());
  EXPECT_EQ(json.rfind("{\"output\":{\"shape\":[1,3,4,4],\"data\":[", 0), 0u) << json;
  // (255 - 0.5) / 255 after Relu.
  EXPECT_NE(json.find("0.998"), std::string::npos) << json;
}

TEST(OpenCVDnnInferenceTest, NamedInputAndOutputs) {
  TempDir dir;
  OpenCVDnnInference stage;
  auto config = ModelConfig(WriteFile(dir, "relu.onnx", ReluModel()));
  Set(config, "input_name", "input");
  SetStringList(config, "output_names", {"out", "out"});
  SetNumberList(config, "mean_values", {1, 2, 3});
  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  flowpipe::Payload output;
  stage.process(ctx, GrayPng(4, 0), output);  // 0 - mean < 0: Relu clamps to 0
  const std::string json = ToString(output);
  const std::string prefix = "{\"out\":{\"shape\":[1,3,4,4],\"data\":[";
  ASSERT_EQ(json.rfind(prefix, 0), 0u) << json;
  const std::string data =
      json.substr(prefix.size(), json.find(']', prefix.size()) - prefix.size());
  EXPECT_EQ(data.find_first_of("123456789"), std::string::npos) << data;  // all (-)0
  EXPECT_NE(json.find("},\"out\":{"), std::string::npos) << json;
}

TEST(OpenCVDnnInferenceTest, DefaultSizeFromImageAndForwardErrors) {
  TempDir dir;
  const std::string model = WriteFile(dir, "relu.onnx", ReluModel());
  flowpipe::StageContext ctx;
  {
    // No input size configured: the 4x4 image's own size is used.
    OpenCVDnnInference stage;
    Struct config;
    Set(config, "model_path", model);
    SetNumberList(config, "mean_values", {1, 2});
    ASSERT_TRUE(stage.configure(config));
    flowpipe::Payload output;
    stage.process(ctx, GrayPng(4, 9), output);
    EXPECT_FALSE(output.empty());
  }
  {
    // Unknown output layer: forward() throws, the payload is skipped.
    OpenCVDnnInference stage;
    auto config = ModelConfig(model);
    SetStringList(config, "output_names", {"no_such_layer"});
    ASSERT_TRUE(stage.configure(config));
    flowpipe::Payload output;
    stage.process(ctx, GrayPng(4, 9), output);
    EXPECT_TRUE(output.empty());
  }
  {
    // Unknown input name.
    OpenCVDnnInference stage;
    auto config = ModelConfig(model);
    Set(config, "input_name", "no_such_input");
    ASSERT_TRUE(stage.configure(config));
    flowpipe::Payload output;
    stage.process(ctx, GrayPng(4, 9), output);
    EXPECT_TRUE(output.empty());
  }
}

TEST(OpenCVDnnInferenceTest, UndecodableEmptyAndStoppedInputsProduceNothing) {
  TempDir dir;
  OpenCVDnnInference stage;
  ASSERT_TRUE(stage.configure(ModelConfig(WriteFile(dir, "relu.onnx", ReluModel()))));
  flowpipe::StageContext ctx;
  flowpipe::Payload output;
  stage.process(ctx, MakePayload("not an image"), output);
  EXPECT_TRUE(output.empty());
  stage.process(ctx, flowpipe::Payload(), output);
  EXPECT_TRUE(output.empty());
  StopFlag stop;
  stop.Stop();
  stage.process(stop.ctx, GrayPng(4, 1), output);
  EXPECT_TRUE(output.empty());
}
