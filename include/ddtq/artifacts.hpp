#pragma once
#include <functional>
#include <string>
#include <vector>

#include "ddtq/store.hpp"
#include "queue.pb.h"

namespace ddtq {
std::string json(const google::protobuf::Message& message);
v1::ObjectRef reference(const std::string& text);
v1::JobSpec specification(const std::string& payload);
struct S3Config {
  std::string endpoint, bucket, access, secret;
  static S3Config environment();
};
class Artifacts {
 public:
  explicit Artifacts(S3Config config = S3Config::environment());
  void initialize();
  v1::ObjectRef put(const std::string& key, const std::string& bytes) const;
  std::string get(const v1::ObjectRef& reference) const;
  v1::ObjectRef head(const std::string& key) const;
  std::vector<std::string> list(const std::string& prefix) const;
  void remove(const v1::ObjectRef& reference) const;
  v1::Manifest manifest(const v1::ObjectRef& reference) const;
  int validate(const v1::ObjectRef& reference, const Attempt& attempt, bool complete) const;

 private:
  struct Response {
    long code = 0;
    std::string body, version;
    uint64_t size = 0;
  };
  S3Config config_;
  Response request(const std::string& method, const std::string& path, const std::string& body = "",
                   bool conditional = false) const;
};
// posix_spawn owns a process group; cancellation escalates TERM to KILL after 500ms.
void process(const std::vector<std::string>& arguments, const std::function<bool()>& cancelled);
std::string read_file(const std::string& path);
void validate_video(const std::string& bytes, const v1::JobSpec& spec);
void write_file(const std::string& path, const std::string& bytes);
}  // namespace ddtq
