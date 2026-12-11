#include "ddtq/common.hpp"

#include <openssl/evp.h>
#include <openssl/rand.h>

#include <array>
#include <charconv>
#include <chrono>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>

namespace ddtq {
std::string uuid() {
  std::array<unsigned char, 16> bytes{};
  if (RAND_bytes(bytes.data(), bytes.size()) != 1) throw std::runtime_error("UUID entropy failure");
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  std::ostringstream out;
  out << std::hex << std::setfill('0');
  for (size_t i = 0; i < bytes.size(); ++i) {
    if (i == 4 || i == 6 || i == 8 || i == 10) out << '-';
    out << std::setw(2) << static_cast<int>(bytes[i]);
  }
  return out.str();
}
bool valid_uuid(const std::string& value) {
  if (value.size() != 36) return false;
  for (size_t i = 0; i < value.size(); ++i) {
    if (i == 8 || i == 13 || i == 18 || i == 23) {
      if (value[i] != '-') return false;
    } else if (!((value[i] >= '0' && value[i] <= '9') || (value[i] >= 'a' && value[i] <= 'f') ||
                 (value[i] >= 'A' && value[i] <= 'F')))
      return false;
  }
  return true;
}
std::string fingerprint(const std::string& value) {
  std::array<unsigned char, EVP_MAX_MD_SIZE> hash{};
  unsigned int length = 0;
  if (EVP_Digest(value.data(), value.size(), hash.data(), &length, EVP_sha256(), nullptr) != 1)
    throw std::runtime_error("SHA-256 failure");
  std::ostringstream out;
  out << std::hex << std::setfill('0');
  for (unsigned int i = 0; i < length; ++i) out << std::setw(2) << static_cast<int>(hash[i]);
  return out.str();
}
void log(const std::string& event, const std::string& detail) {
  static std::mutex mutex;
  std::lock_guard guard(mutex);
  // std::quoted escapes quotes and slashes; replace control characters for valid JSON.
  auto clean = [](std::string s) {
    for (char& c : s)
      if (static_cast<unsigned char>(c) < 32) c = ' ';
    return s;
  };
  std::clog << "{\"time_unix_ms\":"
            << std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::system_clock::now().time_since_epoch())
                   .count()
            << ",\"event\":" << std::quoted(clean(event))
            << ",\"detail\":" << std::quoted(clean(detail)) << "}\n";
}
Args::Args(int argc, char** argv) {
  for (int i = 1; i < argc; i += 2) {
    std::string key = argv[i];
    if (!key.starts_with("--") || i + 1 >= argc)
      throw Error(ErrorCode::invalid, "arguments must be --name value pairs");
    if (!values_.emplace(key.substr(2), argv[i + 1]).second)
      throw Error(ErrorCode::invalid, "duplicate argument: " + key);
  }
}
std::string Args::get(const std::string& key, const std::string& fallback) const {
  auto found = values_.find(key);
  return found == values_.end() ? fallback : found->second;
}
int Args::number(const std::string& key, int fallback) const {
  auto value = get(key, std::to_string(fallback));
  int result = 0;
  auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
  if (error != std::errc{} || end != value.data() + value.size() || result <= 0)
    throw Error(ErrorCode::invalid, "invalid positive integer: " + key);
  return result;
}
std::string database_url() {
  // Called during process startup; the applications never mutate their environment.
  auto* value = std::getenv("DATABASE_URL");  // NOLINT(concurrency-mt-unsafe)
  if (!value || !*value) throw Error(ErrorCode::invalid, "DATABASE_URL is required");
  return value;
}
}  // namespace ddtq
