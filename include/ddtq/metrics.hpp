#pragma once
#include <prometheus/collectable.h>
#include <prometheus/counter.h>
#include <prometheus/exposer.h>
#include <prometheus/histogram.h>
#include <prometheus/registry.h>

#include <map>
#include <regex>
#include <sstream>

#include "ddtq/store.hpp"

namespace ddtq {
class DatabaseMetrics : public prometheus::Collectable {
 public:
  explicit DatabaseMetrics(Store& store) : store_(store) {}
  std::vector<prometheus::MetricFamily> Collect() const override {
    std::map<std::string, prometheus::MetricFamily> families;
    std::istringstream input(store_.metrics());
    std::string line;
    const std::regex label("([a-z_]+)=\"([^\"]*)\"");
    while (std::getline(input, line)) {
      auto space = line.rfind(' ');
      if (space == std::string::npos) continue;
      auto name = line.substr(0, line.find_first_of("{ "));
      auto& family = families[name];
      family.name = name;
      family.help = "Durable queue database state";
      family.type = prometheus::MetricType::Gauge;
      prometheus::ClientMetric metric;
      metric.gauge.value = std::stod(line.substr(space + 1));
      for (std::sregex_iterator i(line.begin(), line.end(), label), end; i != end; ++i)
        metric.label.push_back({(*i)[1], (*i)[2]});
      family.metric.push_back(metric);
    }
    std::vector<prometheus::MetricFamily> result;
    for (auto& [name, family] : families) result.push_back(std::move(family));
    return result;
  }

 private:
  Store& store_;
};
struct RpcMetrics {
  std::shared_ptr<prometheus::Registry> registry = std::make_shared<prometheus::Registry>();
  prometheus::Counter& requests = prometheus::BuildCounter()
                                      .Name("ddtq_rpc_requests_total")
                                      .Help("RPC calls")
                                      .Register(*registry)
                                      .Add({});
  prometheus::Counter& errors = prometheus::BuildCounter()
                                    .Name("ddtq_rpc_errors_total")
                                    .Help("Failed RPC calls")
                                    .Register(*registry)
                                    .Add({});
  prometheus::Histogram& latency =
      prometheus::BuildHistogram()
          .Name("ddtq_rpc_seconds")
          .Help("RPC duration")
          .Register(*registry)
          .Add({}, prometheus::Histogram::BucketBoundaries{.001, .005, .01, .05, .1, .5, 1, 5, 30});
};
}  // namespace ddtq
