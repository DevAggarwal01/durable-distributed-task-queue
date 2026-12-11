#pragma once
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>

#include "ddtq/common.hpp"

namespace ddtq {
struct Config {
  int lease_seconds = 30;
  int runtime_seconds = 7200;
  int pool_size = 8;
  std::string policy = "off";
  double stall_seconds = 30;
  double minimum_runtime = 60;
  int speculation_cap = 2;
  double replacement_overhead = 0.05;
  int minimum_samples = 30;
  int video_runtime_seconds = 0;  // zero uses runtime_seconds
};
struct EnqueueMetadata {
  std::string handler = "legacy";
  int segments = 0;
};
struct Job {
  std::string id, state, payload, result, winner, error;
  int round = 0;
  std::string checkpoint;
  int checkpoint_prefix = 0;
  std::string handler = "legacy";
  int segments = 0;
};
struct Attempt {
  std::string id, job_id, payload;
  int round = 0;
  int64_t deadline_ms = 0;
  std::string checkpoint;
  int starting_prefix = 0;
  std::string kind = "primary";
};
struct ArtifactRoots {
  std::vector<std::string> manifests;
  std::vector<std::string> collectible_prefixes;
};
class Store {
 public:
  explicit Store(std::string url, Config config = {});
  ~Store();
  Job enqueue(const std::string& queue, const std::string& key, const std::string& payload,
              EnqueueMetadata metadata = {});
  Job get(const std::string& job_id);
  std::optional<Job> existing_job(const std::string& queue, const std::string& key,
                                  const std::string& payload);
  std::vector<Attempt> claim(const std::string& queue, const std::string& worker, int capacity,
                             const std::string& host = "");
  Attempt attempt(const std::string& id);
  void checkpoint(const std::string& id, const std::string& request_id,
                  const std::string& reference, int prefix);
  bool completion_recorded(const std::string& id, const std::string& result);
  bool checkpoint_recorded(const std::string& id, const std::string& request,
                           const std::string& reference);
  ArtifactRoots artifact_roots(int grace_seconds = 86400);
  std::string metrics();
  int64_t heartbeat(const std::string& attempt_id, int64_t progress);
  void complete(const std::string& attempt_id, const std::string& result);
  void fail(const std::string& attempt_id, const std::string& error, bool permanent = false);
  int reap(int limit = 100);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};
void migrate(const std::string& url, const std::string& directory);
}  // namespace ddtq
