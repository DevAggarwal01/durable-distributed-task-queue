#pragma once
#include <map>
#include <stdexcept>
#include <string>

namespace ddtq {
enum class ErrorCode { invalid, missing, conflict, stale, unavailable };
struct Error : std::runtime_error {
  ErrorCode code;
  Error(ErrorCode code, const std::string& message) : std::runtime_error(message), code(code) {}
};
std::string uuid();
bool valid_uuid(const std::string& value);
std::string fingerprint(const std::string& value);
void log(const std::string& event, const std::string& detail);
class Args {
 public:
  Args(int argc, char** argv);
  std::string get(const std::string& key, const std::string& fallback = "") const;
  int number(const std::string& key, int fallback) const;

 private:
  std::map<std::string, std::string> values_;
};
std::string database_url();
}  // namespace ddtq
