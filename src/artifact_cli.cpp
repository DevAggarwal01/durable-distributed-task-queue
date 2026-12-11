#include <chrono>
#include <iostream>
#include <set>
#include <thread>

#include "ddtq/artifacts.hpp"
int main(int argc, char** argv) {
  try {
    ddtq::Args args(argc, argv);
    ddtq::Artifacts objects;
    auto action = args.get("action");
    if (action == "init") {
      for (int retry = 0;; ++retry) {
        try {
          objects.initialize();
          break;
        } catch (...) {
          if (retry >= 59) throw;
          std::this_thread::sleep_for(std::chrono::milliseconds(500));
        }
      }
    } else if (action == "put") {
      auto bytes = ddtq::read_file(args.get("file"));
      auto key = args.get("key", "inputs/" + ddtq::fingerprint(bytes));
      std::cout << ddtq::json(objects.put(key, bytes)) << '\n';
    } else if (action == "get") {
      auto ref = ddtq::reference(args.get("ref"));
      ddtq::write_file(args.get("file"), objects.get(ref));
    } else if (action == "manifest")
      std::cout << ddtq::json(objects.manifest(ddtq::reference(args.get("ref")))) << '\n';
    else if (action == "verify") {
      auto manifest = objects.manifest(ddtq::reference(args.get("ref")));
      for (const auto& ref : manifest.segments()) objects.get(ref);
      std::cout << "verified " << manifest.segments_size() << " segments\n";
    } else if (action == "gc") {
      ddtq::Store store(ddtq::database_url());
      auto roots = store.artifact_roots(args.number("grace-seconds", 86400));
      std::set<std::string> marked;
      for (const auto& text : roots.manifests) {
        auto ref = ddtq::reference(text);
        marked.insert(ddtq::json(ref));
        auto m = objects.manifest(ref);
        for (const auto& segment : m.segments()) marked.insert(ddtq::json(segment));
      }
      int candidates = 0, removed = 0;
      for (const auto& prefix : roots.collectible_prefixes)
        for (const auto& key : objects.list(prefix)) {
          auto ref = objects.head(key);
          if (marked.contains(ddtq::json(ref))) continue;
          ++candidates;
          std::cout << (args.get("delete") == "true" ? "delete " : "would-delete ")
                    << ddtq::json(ref) << '\n';
          if (args.get("delete") == "true") {
            objects.remove(ref);
            ++removed;
          }
        }
      std::cout << "candidates=" << candidates << " deleted=" << removed << '\n';
    } else
      throw std::runtime_error("use --action init|put|get|manifest|gc");
  } catch (const std::exception& e) {
    std::cerr << e.what() << '\n';
    return 1;
  }
}
