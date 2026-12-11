#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <csignal>
#include <iostream>
#include <thread>

#include "ddtq/artifacts.hpp"
#include "ddtq/metrics.hpp"
#include "ddtq/store.hpp"
#include "queue.grpc.pb.h"

namespace {
std::atomic<bool> stopping = false;
static_assert(std::atomic<bool>::is_always_lock_free);
void stop(int) { stopping.store(true); }
ddtq::RpcMetrics* rpc_metrics = nullptr;
template <class F>
grpc::Status call(F&& fn) {
  const auto start = std::chrono::steady_clock::now();
  struct Timer {
    std::chrono::steady_clock::time_point start;
    ~Timer() {
      if (rpc_metrics)
        rpc_metrics->latency.Observe(
            std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count());
    }
  } timer{start};
  if (rpc_metrics) rpc_metrics->requests.Increment();
  try {
    fn();
    return grpc::Status::OK;
  } catch (const ddtq::Error& e) {
    if (rpc_metrics) rpc_metrics->errors.Increment();
    auto code = grpc::StatusCode::INVALID_ARGUMENT;
    if (e.code == ddtq::ErrorCode::missing) code = grpc::StatusCode::NOT_FOUND;
    if (e.code == ddtq::ErrorCode::conflict) code = grpc::StatusCode::ALREADY_EXISTS;
    if (e.code == ddtq::ErrorCode::stale) code = grpc::StatusCode::FAILED_PRECONDITION;
    if (e.code == ddtq::ErrorCode::unavailable) code = grpc::StatusCode::UNAVAILABLE;
    return {code, e.what()};
  } catch (const std::exception& e) {
    if (rpc_metrics) rpc_metrics->errors.Increment();
    ddtq::log("rpc_error", e.what());
    return {grpc::StatusCode::INTERNAL, "internal operation failed"};
  }
}
void copy(const ddtq::Job& from, ddtq::v1::Job* to) {
  to->set_job_id(from.id);
  to->set_state(from.state);
  to->set_round(from.round);
  to->set_payload(from.payload);
  to->set_result(from.result);
  to->set_winning_attempt_id(from.winner);
  to->set_last_error(from.error);
  to->set_checkpoint(from.checkpoint);
  to->set_checkpoint_prefix(from.checkpoint_prefix);
}
class Service final : public ddtq::v1::Queue::Service {
 public:
  explicit Service(ddtq::Store& store) : store_(store) {}
  grpc::Status Enqueue(grpc::ServerContext*, const ddtq::v1::EnqueueRequest* r,
                       ddtq::v1::Job* out) override {
    return call([&] {
      auto payload = r->payload();
      ddtq::EnqueueMetadata metadata;
      if (payload.starts_with("{")) {
        auto spec = ddtq::specification(payload);
        payload = ddtq::json(spec);
        if (auto existing = store_.existing_job(r->queue(), r->idempotency_key(), payload)) {
          copy(*existing, out);
          return;
        }
        if (spec.handler() == "ffmpeg") ddtq::validate_video(artifacts_.get(spec.input()), spec);
        metadata = {spec.handler(), static_cast<int>(spec.segments())};
      }
      copy(store_.enqueue(r->queue(), r->idempotency_key(), payload, metadata), out);
    });
  }
  grpc::Status GetJob(grpc::ServerContext*, const ddtq::v1::GetJobRequest* r,
                      ddtq::v1::Job* out) override {
    return call([&] { copy(store_.get(r->job_id()), out); });
  }
  grpc::Status Claim(grpc::ServerContext*, const ddtq::v1::ClaimRequest* r,
                     ddtq::v1::ClaimResponse* out) override {
    return call([&] {
      for (const auto& a : store_.claim(r->queue(), r->worker_id(), r->capacity(), r->host_id())) {
        auto* item = out->add_attempts();
        item->set_attempt_id(a.id);
        item->set_job_id(a.job_id);
        item->set_payload(a.payload);
        item->set_round(a.round);
        item->set_lease_deadline_unix_ms(a.deadline_ms);
        item->set_checkpoint(a.checkpoint);
        item->set_starting_prefix(a.starting_prefix);
        item->set_kind(a.kind);
      }
    });
  }
  grpc::Status Heartbeat(grpc::ServerContext*, const ddtq::v1::HeartbeatRequest* r,
                         ddtq::v1::HeartbeatResponse* out) override {
    return call(
        [&] { out->set_lease_deadline_unix_ms(store_.heartbeat(r->attempt_id(), r->progress())); });
  }
  grpc::Status Complete(grpc::ServerContext*, const ddtq::v1::CompleteRequest* r,
                        ddtq::v1::OperationResponse* out) override {
    return call([&] {
      if (store_.completion_recorded(r->attempt_id(), r->result())) {
        out->set_applied(true);
        return;
      }
      auto attempt = store_.attempt(r->attempt_id());
      if (attempt.payload.starts_with("{"))
        artifacts_.validate(ddtq::reference(r->result()), attempt, true);
      store_.complete(r->attempt_id(), r->result());
      out->set_applied(true);
    });
  }
  grpc::Status PublishCheckpoint(grpc::ServerContext*, const ddtq::v1::CheckpointRequest* r,
                                 ddtq::v1::OperationResponse* out) override {
    return call([&] {
      if (store_.checkpoint_recorded(r->attempt_id(), r->request_id(), ddtq::json(r->manifest()))) {
        out->set_applied(true);
        return;
      }
      auto attempt = store_.attempt(r->attempt_id());
      auto prefix = artifacts_.validate(r->manifest(), attempt, false);
      store_.checkpoint(r->attempt_id(), r->request_id(), ddtq::json(r->manifest()), prefix);
      out->set_applied(true);
    });
  }
  grpc::Status Fail(grpc::ServerContext*, const ddtq::v1::FailRequest* r,
                    ddtq::v1::OperationResponse* out) override {
    return call([&] {
      store_.fail(r->attempt_id(), r->error(), r->permanent());
      out->set_applied(true);
    });
  }

 private:
  ddtq::Store& store_;
  ddtq::Artifacts artifacts_;
};
}  // namespace
int main(int argc, char** argv) {
  try {
    ddtq::Args args(argc, argv);
    ddtq::Config config{args.number("lease-seconds", 30), args.number("runtime-seconds", 7200),
                        args.number("pool-size", 8)};
    config.policy = args.get("policy", "off");
    if (config.policy != "off" && config.policy != "fixed" && config.policy != "adaptive")
      throw std::runtime_error("invalid speculation policy");
    config.stall_seconds = args.number("stall-ms", 30000) / 1000.0;
    config.minimum_runtime = args.number("minimum-runtime-ms", 60000) / 1000.0;
    config.minimum_samples = args.number("minimum-samples", 30);
    config.video_runtime_seconds = args.number("video-runtime-seconds", config.runtime_seconds);
    config.speculation_cap = args.number("speculation-cap", 2);
    if (config.speculation_cap > 2)
      throw std::runtime_error("deployment has two slots; cap must be 1 or 2");
    ddtq::Store store(ddtq::database_url(), config);
    Service service(store);
    ddtq::RpcMetrics metrics;
    rpc_metrics = &metrics;
    auto database_metrics = std::make_shared<ddtq::DatabaseMetrics>(store);
    std::unique_ptr<prometheus::Exposer> exposer;
    if (!args.get("metrics").empty()) {
      exposer = std::make_unique<prometheus::Exposer>(args.get("metrics"));
      exposer->RegisterCollectable(metrics.registry);
      exposer->RegisterCollectable(database_metrics);
    }
    grpc::ServerBuilder builder;
    auto address = args.get("listen", "0.0.0.0:50051");
    builder.AddListeningPort(address, grpc::InsecureServerCredentials());
    builder.RegisterService(&service);
    builder.SetMaxReceiveMessageSize(2 * 1024 * 1024);
    auto server = builder.BuildAndStart();
    if (!server) throw std::runtime_error("could not bind queue server");
    std::signal(SIGINT, stop);
    std::signal(SIGTERM, stop);
    ddtq::log("server_started", address);
    std::jthread reaper([&](std::stop_token token) {
      while (!token.stop_requested()) {
        try {
          store.reap();
        } catch (const std::exception& e) {
          ddtq::log("reaper_error", e.what());
        }
        for (int i = 0; i < 20 && !token.stop_requested(); ++i)
          std::this_thread::sleep_for(std::chrono::milliseconds(100));
      }
    });
    while (!stopping) std::this_thread::sleep_for(std::chrono::milliseconds(100));
    reaper.request_stop();
    server->Shutdown(std::chrono::system_clock::now() + std::chrono::seconds(5));
    server->Wait();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
