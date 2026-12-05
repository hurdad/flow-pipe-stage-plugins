#include <opencv2/core.hpp>
#include <opencv2/imgcodecs.hpp>

#include "stage_test_support.h"

#define flowpipe_create_stage flowpipe_create_stage_opencv_resize
#define flowpipe_stage_abi_version flowpipe_stage_abi_version_opencv_resize
#define flowpipe_destroy_stage flowpipe_destroy_stage_opencv_resize
#include "stages/opencv_resize_letterbox_transform/opencv_resize_letterbox_transform.cc"
#undef flowpipe_create_stage
#undef flowpipe_stage_abi_version
#undef flowpipe_destroy_stage

using namespace fpsp_test;

namespace {
// A width x height image, solid BGR colour, PNG-encoded.
flowpipe::Payload SolidPng(int width, int height, const cv::Scalar& bgr) {
  cv::Mat image(height, width, CV_8UC3, bgr);
  std::vector<uint8_t> encoded;
  EXPECT_TRUE(cv::imencode(".png", image, encoded));
  return MakePayload(std::string(encoded.begin(), encoded.end()));
}

cv::Mat Decode(const flowpipe::Payload& payload) {
  cv::Mat raw(1, static_cast<int>(payload.size), CV_8U, const_cast<uint8_t*>(payload.data()));
  return cv::imdecode(raw, cv::IMREAD_COLOR);
}

Struct SizeConfig(int width, int height) {
  Struct config;
  Set(config, "output_width", width);
  Set(config, "output_height", height);
  Set(config, "output_format", "png");  // lossless, so pixels can be checked
  return config;
}
}  // namespace

TEST(OpenCVResizeLetterboxTest, NameAndFactory) {
  flowpipe::IStage* stage = flowpipe_create_stage_opencv_resize();
  EXPECT_EQ(stage->name(), "opencv_resize_letterbox_transform");
  flowpipe_destroy_stage_opencv_resize(stage);
  EXPECT_EQ(flowpipe_stage_abi_version_opencv_resize(), FLOWPIPE_STAGE_ABI_VERSION);
}

TEST(OpenCVResizeLetterboxTest, RejectsInvalidConfig) {
  OpenCVResizeLetterbox stage;
  EXPECT_FALSE(stage.configure(UnknownFieldConfig()));
  EXPECT_FALSE(stage.configure(Struct()));
  EXPECT_FALSE(stage.configure(SizeConfig(0, 10)));
  EXPECT_FALSE(stage.configure(SizeConfig(10, -1)));
  auto bad_format = SizeConfig(8, 8);
  Set(bad_format, "output_format", "definitely-not-an-image-format");
  EXPECT_FALSE(stage.configure(bad_format));
}

TEST(OpenCVResizeLetterboxTest, LetterboxesWithSingleValuePadColor) {
  OpenCVResizeLetterbox stage;
  auto config = SizeConfig(32, 32);
  SetNumberList(config, "pad_color", {114});
  ASSERT_TRUE(stage.configure(config));

  flowpipe::StageContext ctx;
  flowpipe::Payload output;
  stage.process(ctx, SolidPng(40, 20, cv::Scalar(0, 0, 255)), output);
  ASSERT_FALSE(output.empty());

  cv::Mat image = Decode(output);
  ASSERT_EQ(image.cols, 32);
  ASSERT_EQ(image.rows, 32);
  // 40x20 scales to 32x16, centred: rows 0-7 and 24-31 are padding.
  EXPECT_EQ(image.at<cv::Vec3b>(0, 16), cv::Vec3b(114, 114, 114));
  EXPECT_EQ(image.at<cv::Vec3b>(31, 16), cv::Vec3b(114, 114, 114));
  EXPECT_EQ(image.at<cv::Vec3b>(16, 16), cv::Vec3b(0, 0, 255));
}

TEST(OpenCVResizeLetterboxTest, PadColorChannels) {
  OpenCVResizeLetterbox stage;
  auto config = SizeConfig(16, 16);
  SetNumberList(config, "pad_color", {10, 20, 30, 40});  // extra values ignored
  Set(config, "resize_mode", "letterbox");
  ASSERT_TRUE(stage.configure(config));
  flowpipe::StageContext ctx;
  flowpipe::Payload output;
  stage.process(ctx, SolidPng(16, 8, cv::Scalar(255, 255, 255)), output);
  cv::Mat image = Decode(output);
  ASSERT_FALSE(image.empty());
  EXPECT_EQ(image.at<cv::Vec3b>(0, 0), cv::Vec3b(10, 20, 30));

  auto two = SizeConfig(16, 16);
  SetNumberList(two, "pad_color", {50, 60});  // missing channels are 0
  ASSERT_TRUE(stage.configure(two));
  stage.process(ctx, SolidPng(16, 8, cv::Scalar(255, 255, 255)), output);
  EXPECT_EQ(Decode(output).at<cv::Vec3b>(0, 0), cv::Vec3b(50, 60, 0));
}

TEST(OpenCVResizeLetterboxTest, StretchModeWithEveryInterpolation) {
  flowpipe::StageContext ctx;
  for (const char* interpolation :
       {"INTERPOLATION_UNSPECIFIED", "INTERPOLATION_NEAREST", "INTERPOLATION_LINEAR",
        "INTERPOLATION_AREA", "INTERPOLATION_CUBIC", "INTERPOLATION_LANCZOS4"}) {
    OpenCVResizeLetterbox stage;
    auto config = SizeConfig(24, 10);
    Set(config, "resize_mode", "stretch");
    Set(config, "interpolation", interpolation);
    ASSERT_TRUE(stage.configure(config)) << interpolation;
    flowpipe::Payload output;
    stage.process(ctx, SolidPng(13, 7, cv::Scalar(1, 2, 3)), output);
    cv::Mat image = Decode(output);
    EXPECT_EQ(image.cols, 24) << interpolation;
    EXPECT_EQ(image.rows, 10) << interpolation;
  }
}

TEST(OpenCVResizeLetterboxTest, DefaultJpegOutputWithParams) {
  OpenCVResizeLetterbox stage;
  Struct config;
  Set(config, "output_width", 8);
  Set(config, "output_height", 8);
  auto* params = (*config.mutable_fields())["output_params"].mutable_list_value();
  params->add_values()->set_number_value(cv::IMWRITE_JPEG_QUALITY);
  params->add_values()->set_number_value(50);
  ASSERT_TRUE(stage.configure(config));
  flowpipe::StageContext ctx;
  flowpipe::Payload output;
  stage.process(ctx, SolidPng(4, 4, cv::Scalar(0, 255, 0)), output);
  ASSERT_GE(output.size, 3u);
  EXPECT_EQ(output.data()[0], 0xFF);  // JPEG SOI marker
  EXPECT_EQ(output.data()[1], 0xD8);

  Set(config, "output_format", ".png");
  ASSERT_TRUE(stage.configure(config));
  flowpipe::Payload png;
  stage.process(ctx, SolidPng(4, 4, cv::Scalar(0, 255, 0)), png);
  EXPECT_EQ(Decode(png).cols, 8);
}

TEST(OpenCVResizeLetterboxTest, UndecodableEmptyAndStoppedInputsProduceNothing) {
  OpenCVResizeLetterbox stage;
  ASSERT_TRUE(stage.configure(SizeConfig(8, 8)));
  flowpipe::StageContext ctx;
  flowpipe::Payload output;
  stage.process(ctx, MakePayload("this is not an image"), output);
  EXPECT_TRUE(output.empty());
  stage.process(ctx, flowpipe::Payload(), output);
  EXPECT_TRUE(output.empty());
  StopFlag stop;
  stop.Stop();
  stage.process(stop.ctx, SolidPng(4, 4, cv::Scalar(0, 0, 0)), output);
  EXPECT_TRUE(output.empty());
}
