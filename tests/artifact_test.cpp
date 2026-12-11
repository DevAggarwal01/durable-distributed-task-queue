#include <gtest/gtest.h>

#include <chrono>
#include <cstdlib>

#include "ddtq/artifacts.hpp"

TEST(Artifacts, ImmutableObjectsAndDigestValidation) {
  ddtq::Artifacts objects;
  auto key = "inputs/" + ddtq::uuid();
  auto ref = objects.put(key, "bytes");
  EXPECT_EQ(objects.get(ref), "bytes");
  EXPECT_EQ(ddtq::json(objects.put(key, "bytes")), ddtq::json(ref));
  EXPECT_THROW(objects.put(key, "changed"), ddtq::Error);
  auto corrupt = ref;
  corrupt.set_sha256(std::string(64, '0'));
  EXPECT_THROW(objects.get(corrupt), ddtq::Error);
  auto missing = ref;
  missing.set_key("inputs/" + ddtq::uuid());
  EXPECT_THROW(objects.get(missing), ddtq::Error);
}
TEST(Artifacts, ManifestOwnershipConfigurationAndPrefix) {
  ddtq::Artifacts objects;
  ddtq::v1::JobSpec spec;
  spec.set_schema_version(1);
  spec.set_handler("synthetic");
  spec.set_segments(4);
  spec.set_segment_ms(10);
  ddtq::Attempt attempt;
  attempt.id = ddtq::uuid();
  attempt.job_id = ddtq::uuid();
  attempt.payload = ddtq::json(spec);
  auto base = "jobs/" + attempt.job_id + "/attempts/" + attempt.id + "/";
  ddtq::v1::Manifest m;
  m.set_schema_version(1);
  m.set_job_id(attempt.job_id);
  m.set_attempt_id(attempt.id);
  m.set_total_segments(4);
  m.set_configuration_sha256(ddtq::fingerprint(attempt.payload));
  *m.add_segments() = objects.put(base + "segments/0-" + ddtq::fingerprint("segment"), "segment");
  auto put = [&] {
    auto bytes = m.SerializeAsString();
    return objects.put(base + "manifests/" + ddtq::fingerprint(bytes), bytes);
  };
  auto good = put();
  EXPECT_EQ(objects.validate(good, attempt, false), 1);
  EXPECT_THROW(objects.validate(good, attempt, true), ddtq::Error);
  m.set_configuration_sha256("wrong");
  EXPECT_THROW(objects.validate(put(), attempt, false), ddtq::Error);
  m.set_configuration_sha256(ddtq::fingerprint(attempt.payload));
  m.mutable_segments(0)->set_key("inputs/wrong-order");
  EXPECT_THROW(objects.validate(put(), attempt, false), ddtq::Error);
  auto foreign = attempt;
  foreign.id = ddtq::uuid();
  EXPECT_THROW(objects.validate(good, foreign, false), ddtq::Error);
}
TEST(Artifacts, RejectsMalformedSpecifications) {
  EXPECT_THROW(ddtq::specification("{}"), ddtq::Error);
  EXPECT_THROW(ddtq::reference("{}"), ddtq::Error);
}
TEST(Artifacts, SubprocessCancellationStopsTheProcessGroup) {
  auto start = std::chrono::steady_clock::now();
  EXPECT_THROW(
      ddtq::process(
          {"sleep", "10"},
          [&] { return std::chrono::steady_clock::now() - start > std::chrono::milliseconds(50); }),
      ddtq::Error);
  EXPECT_LT(std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count(), 2);
}
int main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  if (!std::getenv("DDTQ_S3_TEST")) return 77;
  return RUN_ALL_TESTS();
}
