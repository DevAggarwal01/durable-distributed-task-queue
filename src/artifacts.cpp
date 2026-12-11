#include "ddtq/artifacts.hpp"

#include <curl/curl.h>
#include <google/protobuf/util/json_util.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cmath>
#include <csignal>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <memory>
#include <regex>
#include <sstream>
#include <thread>
extern char** environ;

namespace ddtq {
namespace {
constexpr size_t maximum_object = 64 * 1024 * 1024;
void check(bool condition, const std::string& message) {
  if (!condition) throw Error(ErrorCode::invalid, message);
}
std::string env(const char* key, const std::string& fallback = "") {
  // Concurrent getenv reads are safe here: no application thread calls setenv/putenv.
  const auto* p = std::getenv(key);  // NOLINT(concurrency-mt-unsafe)
  return p ? p : fallback;
}
bool safe_key(const std::string& key) {
  return !key.empty() && key.size() < 2048 &&
         std::all_of(key.begin(), key.end(),
                     [](unsigned char c) {
                       return std::isalnum(c) || c == '/' || c == '-' || c == '_' || c == '.';
                     }) &&
         key.find("..") == std::string::npos && key.front() != '/';
}
std::string escape(const std::string& value) {
  auto* curl = curl_easy_init();
  auto* escaped = curl_easy_escape(curl, value.data(), static_cast<int>(value.size()));
  if (!escaped) {
    curl_easy_cleanup(curl);
    throw std::runtime_error("URL encoding failed");
  }
  std::string result = escaped;
  curl_free(escaped);
  curl_easy_cleanup(curl);
  return result;
}
std::string xml_value(const std::string& xml, const std::string& name, size_t from = 0) {
  auto begin = xml.find("<" + name + ">", from);
  if (begin == std::string::npos) return {};
  begin += name.size() + 2;
  auto end = xml.find("</" + name + ">", begin);
  if (end == std::string::npos) throw std::runtime_error("malformed S3 XML");
  auto value = xml.substr(begin, end - begin);
  for (const auto& [entity, plain] : std::vector<std::pair<std::string, std::string>>{
           {"&amp;", "&"}, {"&lt;", "<"}, {"&gt;", ">"}, {"&quot;", "\""}, {"&apos;", "'"}}) {
    size_t at = 0;
    while ((at = value.find(entity, at)) != std::string::npos) {
      value.replace(at, entity.size(), plain);
      at += plain.size();
    }
  }
  return value;
}
}  // namespace
std::string json(const google::protobuf::Message& message) {
  std::string out;
  auto status = google::protobuf::util::MessageToJsonString(message, &out);
  if (!status.ok()) throw std::runtime_error("protobuf JSON encoding failed");
  return out;
}
v1::ObjectRef reference(const std::string& text) {
  v1::ObjectRef ref;
  check(google::protobuf::util::JsonStringToMessage(text, &ref).ok(), "invalid object reference");
  check(safe_key(ref.key()) && !ref.version().empty() && ref.version() != "null" &&
            ref.sha256().size() == 64 && ref.size() <= maximum_object,
        "invalid versioned reference");
  return ref;
}
v1::JobSpec specification(const std::string& payload) {
  v1::JobSpec spec;
  check(google::protobuf::util::JsonStringToMessage(payload, &spec).ok(),
        "invalid job specification");
  check(spec.schema_version() == 1 && spec.segments() > 0 && spec.segments() <= 10000,
        "unsupported specification or segment count");
  check(spec.handler() == "synthetic" || spec.handler() == "ffmpeg", "unsupported handler");
  check(spec.checkpoint_interval() <= 10000, "checkpoint interval too large");
  if (spec.handler() == "synthetic")
    check(spec.segment_ms() > 0 && spec.segment_ms() <= 60000, "invalid segment duration");
  else {
    reference(json(spec.input()));
    check(spec.input().key().starts_with("inputs/") && spec.codec() == "libx264" &&
              spec.video_segment_seconds() > 0 && spec.video_segment_seconds() <= 600,
          "invalid encoding configuration");
  }
  return spec;
}
S3Config S3Config::environment() {
  return {env("S3_ENDPOINT", "http://127.0.0.1:9000"), env("S3_BUCKET", "queue"),
          env("S3_ACCESS_KEY", "ddtq-local"), env("S3_SECRET_KEY", "ddtq-local-secret")};
}
Artifacts::Artifacts(S3Config config) : config_(std::move(config)) {
  static const auto initialized = curl_global_init(CURL_GLOBAL_DEFAULT);
  if (initialized != CURLE_OK) throw std::runtime_error("curl initialization failed");
  check(config_.endpoint.starts_with("http://") || config_.endpoint.starts_with("https://"),
        "invalid S3 endpoint");
  check(safe_key(config_.bucket) && config_.bucket.find('/') == std::string::npos,
        "invalid S3 bucket");
}
Artifacts::Response Artifacts::request(const std::string& method, const std::string& path,
                                       const std::string& body, bool conditional) const {
  std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> curl(curl_easy_init(), curl_easy_cleanup);
  if (!curl) throw std::runtime_error("curl allocation failed");
  auto url = config_.endpoint + "/" + config_.bucket + path;
  auto credentials = config_.access + ":" + config_.secret;
  Response response;
  curl_easy_setopt(curl.get(), CURLOPT_URL, url.c_str());
  curl_easy_setopt(curl.get(), CURLOPT_AWS_SIGV4, "aws:amz:us-east-1:s3");
  curl_easy_setopt(curl.get(), CURLOPT_USERPWD, credentials.c_str());
  curl_easy_setopt(curl.get(), CURLOPT_CUSTOMREQUEST, method.c_str());
  curl_easy_setopt(curl.get(), CURLOPT_NOSIGNAL, 1L);
  curl_easy_setopt(curl.get(), CURLOPT_CONNECTTIMEOUT, 3L);
  curl_easy_setopt(curl.get(), CURLOPT_TIMEOUT, 30L);
  curl_easy_setopt(curl.get(), CURLOPT_NOPROXY, "*");
  curl_easy_setopt(
      curl.get(), CURLOPT_WRITEFUNCTION,
      +[](char* data, size_t size, size_t count, void* context) -> size_t {
        auto& output = *static_cast<std::string*>(context);
        auto bytes = size * count;
        if (output.size() + bytes > maximum_object) return 0;
        output.append(data, bytes);
        return bytes;
      });
  curl_easy_setopt(curl.get(), CURLOPT_WRITEDATA, &response.body);
  curl_easy_setopt(
      curl.get(), CURLOPT_HEADERFUNCTION,
      +[](char* data, size_t size, size_t count, void* context) -> size_t {
        auto& r = *static_cast<Response*>(context);
        std::string header(data, size * count);
        auto colon = header.find(':');
        if (colon != std::string::npos) {
          auto name = header.substr(0, colon);
          std::transform(name.begin(), name.end(), name.begin(),
                         [](unsigned char c) { return std::tolower(c); });
          auto value = header.substr(colon + 1);
          value.erase(0, value.find_first_not_of(" \t"));
          value.erase(value.find_last_not_of("\r\n \t") + 1);
          if (name == "x-amz-version-id") r.version = value;
          if (name == "content-length") {
            try {
              r.size = std::stoull(value);
            } catch (...) {
              return 0;
            }
          }
        }
        return size * count;
      });
  curl_easy_setopt(curl.get(), CURLOPT_HEADERDATA, &response);
  struct curl_slist* headers = nullptr;
  auto digest = "x-amz-content-sha256: " + fingerprint(body);
  headers = curl_slist_append(headers, digest.c_str());
  if (conditional) headers = curl_slist_append(headers, "If-None-Match: *");
  headers = curl_slist_append(headers, "Content-Type: application/octet-stream");
  std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)> owned(headers, curl_slist_free_all);
  curl_easy_setopt(curl.get(), CURLOPT_HTTPHEADER, headers);
  if (method == "PUT") {
    curl_easy_setopt(curl.get(), CURLOPT_POSTFIELDS, body.data());
    curl_easy_setopt(curl.get(), CURLOPT_POSTFIELDSIZE_LARGE, static_cast<curl_off_t>(body.size()));
  }
  if (method == "HEAD") curl_easy_setopt(curl.get(), CURLOPT_NOBODY, 1L);
  auto status = curl_easy_perform(curl.get());
  if (status != CURLE_OK)
    throw Error(ErrorCode::unavailable, std::string("S3 transport: ") + curl_easy_strerror(status));
  curl_easy_getinfo(curl.get(), CURLINFO_RESPONSE_CODE, &response.code);
  return response;
}
void Artifacts::initialize() {
  auto bucket = request("PUT", "");
  check(bucket.code == 200 || bucket.code == 409, "cannot create S3 bucket");
  auto version = request("PUT", "?versioning",
                         "<VersioningConfiguration "
                         "xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Status>Enabled</"
                         "Status></VersioningConfiguration>");
  check(version.code == 200, "cannot enable bucket versioning");
}
v1::ObjectRef Artifacts::put(const std::string& key, const std::string& bytes) const {
  check(safe_key(key) && bytes.size() <= maximum_object, "invalid object key/size");
  auto r = request("PUT", "/" + key, bytes, true);
  if (r.code == 412) {
    auto existing = head(key);
    check(get(existing) == bytes, "immutable key collision");
    return existing;
  }
  if (r.code != 200)
    throw Error(ErrorCode::unavailable, "S3 PUT failed: " + std::to_string(r.code));
  v1::ObjectRef ref;
  ref.set_key(key);
  ref.set_version(r.version);
  ref.set_size(bytes.size());
  ref.set_sha256(fingerprint(bytes));
  reference(json(ref));
  return ref;
}
v1::ObjectRef Artifacts::head(const std::string& key) const {
  check(safe_key(key), "invalid object key");
  auto r = request("HEAD", "/" + key);
  if (r.code != 200) throw Error(ErrorCode::missing, "S3 object missing");
  // HEAD gives version/size, GET establishes a trusted content digest.
  auto data = request("GET", "/" + key + "?versionId=" + escape(r.version));
  if (data.code != 200) throw Error(ErrorCode::missing, "S3 object version missing");
  v1::ObjectRef ref;
  ref.set_key(key);
  ref.set_version(r.version);
  ref.set_size(data.body.size());
  ref.set_sha256(fingerprint(data.body));
  return ref;
}
std::string Artifacts::get(const v1::ObjectRef& ref) const {
  reference(json(ref));
  auto r = request("GET", "/" + ref.key() + "?versionId=" + escape(ref.version()));
  if (r.code != 200)
    throw Error(ErrorCode::unavailable, "S3 GET failed: " + std::to_string(r.code));
  check(r.body.size() == ref.size() && fingerprint(r.body) == ref.sha256(),
        "object size/digest mismatch");
  return r.body;
}
v1::Manifest Artifacts::manifest(const v1::ObjectRef& ref) const {
  v1::Manifest manifest;
  check(manifest.ParseFromString(get(ref)), "malformed manifest");
  return manifest;
}
int Artifacts::validate(const v1::ObjectRef& ref, const Attempt& attempt, bool complete) const {
  auto spec = specification(attempt.payload);
  auto m = manifest(ref);
  auto base = "jobs/" + attempt.job_id + "/attempts/" + attempt.id + "/";
  check(ref.key().starts_with(base + "manifests/"), "manifest belongs to another attempt");
  check(m.schema_version() == 1 && m.job_id() == attempt.job_id && m.attempt_id() == attempt.id &&
            m.configuration_sha256() == fingerprint(attempt.payload) &&
            m.total_segments() == spec.segments(),
        "manifest configuration mismatch");
  check(m.segments_size() > 0 && m.segments_size() <= static_cast<int>(spec.segments()) &&
            m.segments_size() >= attempt.starting_prefix,
        "invalid contiguous prefix");
  if (complete)
    check(m.segments_size() == static_cast<int>(spec.segments()), "incomplete final manifest");
  v1::Manifest inherited;
  if (!attempt.checkpoint.empty()) inherited = manifest(reference(attempt.checkpoint));
  check(inherited.segments_size() == attempt.starting_prefix, "invalid pinned checkpoint");
  for (int i = 0; i < m.segments_size(); ++i) {
    const auto& segment = m.segments(i);
    if (i < attempt.starting_prefix)
      check(json(segment) == json(inherited.segments(i)), "inherited prefix modified");
    else
      check(segment.key() == base + "segments/" + std::to_string(i) + "-" + segment.sha256(),
            "segment order or ownership mismatch");
    get(segment);
  }
  return m.segments_size();
}
std::vector<std::string> Artifacts::list(const std::string& prefix) const {
  check(safe_key(prefix), "invalid prefix");
  std::vector<std::string> keys;
  std::string token;
  do {
    auto r = request("GET", "?list-type=2&prefix=" + escape(prefix) +
                                (token.empty() ? "" : "&continuation-token=" + escape(token)));
    if (r.code != 200) throw Error(ErrorCode::unavailable, "S3 list failed");
    size_t at = 0;
    while ((at = r.body.find("<Key>", at)) != std::string::npos) {
      keys.push_back(xml_value(r.body, "Key", at));
      at += 5;
    }
    token = xml_value(r.body, "NextContinuationToken");
  } while (!token.empty());
  return keys;
}
void Artifacts::remove(const v1::ObjectRef& ref) const {
  reference(json(ref));
  auto r = request("DELETE", "/" + ref.key() + "?versionId=" + escape(ref.version()));
  if (r.code != 204 && r.code != 200) throw Error(ErrorCode::unavailable, "S3 DELETE failed");
}
std::string read_file(const std::string& path) {
  std::ifstream input(path, std::ios::binary);
  if (!input) throw std::runtime_error("cannot read file: " + path);
  input.seekg(0, std::ios::end);
  auto length = input.tellg();
  check(length >= 0 && static_cast<uint64_t>(length) <= maximum_object, "file exceeds 64MiB limit");
  input.seekg(0);
  std::string data(static_cast<size_t>(length), '\0');
  input.read(data.data(), data.size());
  if (!input && !data.empty()) throw std::runtime_error("file read failed");
  return data;
}
void write_file(const std::string& path, const std::string& bytes) {
  std::ofstream out(path, std::ios::binary);
  out.write(bytes.data(), bytes.size());
  if (!out) throw std::runtime_error("file write failed");
}
void validate_video(const std::string& bytes, const v1::JobSpec& spec) {
  char directory[] = "/tmp/ddtq-probe-XXXXXX";
  auto* created = mkdtemp(directory);
  if (!created) throw std::runtime_error("probe temporary directory failed");
  struct Temp {
    std::string path;
    ~Temp() {
      std::error_code ignored;
      std::filesystem::remove_all(path, ignored);
    }
  } temp{created};
  write_file(temp.path + "/input", bytes);
  auto began = std::chrono::steady_clock::now();
  try {
    process({"ffprobe", "-v", "error", "-select_streams", "v:0", "-show_entries", "stream=duration",
             "-of", "default=noprint_wrappers=1:nokey=1", "-o", temp.path + "/duration",
             temp.path + "/input"},
            [&] { return std::chrono::steady_clock::now() - began > std::chrono::seconds(10); });
    const double duration = std::stod(read_file(temp.path + "/duration"));
    check(std::isfinite(duration) && duration > 0 &&
              std::ceil(duration / spec.video_segment_seconds() - 0.001) == spec.segments(),
          "segment boundaries do not cover input duration");
  } catch (const std::exception&) {
    throw Error(ErrorCode::invalid, "unsupported video or segment boundaries");
  }
}
void process(const std::vector<std::string>& arguments, const std::function<bool()>& cancelled) {
  check(!arguments.empty(), "empty subprocess command");
  std::vector<char*> argv;
  for (const auto& a : arguments) argv.push_back(const_cast<char*>(a.c_str()));
  argv.push_back(nullptr);
  posix_spawnattr_t attributes;
  posix_spawnattr_init(&attributes);
  posix_spawnattr_setflags(&attributes, POSIX_SPAWN_SETPGROUP);
  posix_spawnattr_setpgroup(&attributes, 0);
  pid_t pid = 0;
  auto error = posix_spawnp(&pid, argv[0], nullptr, &attributes, argv.data(), environ);
  posix_spawnattr_destroy(&attributes);
  if (error) throw std::runtime_error("cannot start " + arguments[0]);
  int status = 0;
  int ticks = 0;
  for (;;) {
    auto waited = waitpid(pid, &status, WNOHANG);
    if (waited == pid) break;
    if (waited < 0) {
      if (errno == EINTR) continue;
      kill(-pid, SIGKILL);
      throw std::runtime_error("waitpid failed");
    }
    if (cancelled()) {
      kill(-pid, ticks++ < 10 ? SIGTERM : SIGKILL);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  if (cancelled()) throw Error(ErrorCode::stale, "handler cancelled");
  if (!WIFEXITED(status) || WEXITSTATUS(status) != 0)
    throw std::runtime_error("subprocess failed: " + arguments[0]);
}
}  // namespace ddtq
