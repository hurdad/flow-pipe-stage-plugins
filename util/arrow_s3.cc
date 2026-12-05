// AWS SDK lifetime for the Arrow plugins. Compiled into libstage_arrow_proto
// (not into each plugin): every Arrow plugin links that one shared library, so
// there is a single finalizer per process however many Arrow plugins are
// loaded, and it runs when the last of them is unloaded (dlclose) or at exit.
//
// Arrow requires FinalizeS3() once S3 was initialised; without it libarrow_s3
// warns at exit ("arrow::fs::FinalizeS3 was not called even though S3 was
// initialized. This could lead to a segmentation fault at exit") because the
// AWS SDK would otherwise be torn down by static destructors in arbitrary
// order. This library links libarrow_s3, so its static destructors run before
// libarrow_s3's.

#include <arrow/filesystem/s3fs.h>
#include <arrow/status.h>

#include <mutex>

#include "util/arrow.h"

namespace flowpipe_arrow_internal {
namespace {

// Arrow wants InitializeS3/FinalizeS3 calls serialised.
std::mutex& S3LifecycleMutex() {
  static std::mutex mutex;
  return mutex;
}

class S3Finalizer {
 public:
  ~S3Finalizer() {
    std::lock_guard<std::mutex> lock(S3LifecycleMutex());
    // Idempotent: someone else (a test, the host program) may have finalised
    // already, and EnsureS3Finalized() is a no-op then.
    if (!arrow::fs::IsS3Finalized()) {
      (void)arrow::fs::EnsureS3Finalized();
    }
  }
};

}  // namespace

arrow::Status EnsureS3InitializedWithFinalizer() {
  std::lock_guard<std::mutex> lock(S3LifecycleMutex());
  if (arrow::fs::IsS3Initialized()) {
    return arrow::Status::OK();
  }
  if (arrow::fs::IsS3Finalized()) {
    return arrow::Status::Invalid("s3: the AWS SDK was already finalized in this process");
  }
  ARROW_RETURN_NOT_OK(arrow::fs::EnsureS3Initialized());
  // We initialised S3, so we finalise it. Constructed after the SDK's own
  // state, so destroyed before it. Only reached once: later calls return
  // above while S3 stays initialised.
  static S3Finalizer finalizer;
  return arrow::Status::OK();
}

}  // namespace flowpipe_arrow_internal
