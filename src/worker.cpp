#include <grpcpp/grpcpp.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <filesystem>
#include <iostream>
#include <optional>
#include <thread>

#include "ddtq/artifacts.hpp"
#include "ddtq/common.hpp"
#include "queue.grpc.pb.h"

namespace {
std::atomic<bool> stopping = false;
static_assert(std::atomic<bool>::is_always_lock_free);
void stop(int) { stopping.store(true); }
void deadline(grpc::ClientContext& c) {
  c.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(3));
}
void execute(ddtq::v1::Queue::Stub& stub, const ddtq::v1::Attempt& attempt, int segments,
             int segment_ms, int heartbeat_ms, const ddtq::Args& args) {
  std::optional<ddtq::v1::JobSpec> spec;
  if (attempt.payload().starts_with("{")) {
    spec = ddtq::specification(attempt.payload());
    segments = spec->segments();
    segment_ms = spec->segment_ms();
  }
  std::atomic<int64_t> progress = attempt.starting_prefix();
  std::atomic<bool> cancelled = false;
  ddtq::log("worker_start", attempt.job_id() + " attempt=" + attempt.attempt_id() +
                                " round=" + std::to_string(attempt.round()) +
                                " prefix=" + std::to_string(attempt.starting_prefix()) +
                                " kind=" + attempt.kind());
  std::jthread heartbeat([&](std::stop_token token) {
    int elapsed = 0;
    while (!token.stop_requested() && !stopping) {
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
      elapsed += 50;
      if (elapsed < heartbeat_ms) continue;
      elapsed = 0;
      ddtq::v1::HeartbeatRequest req;
      req.set_attempt_id(attempt.attempt_id());
      req.set_progress(progress.load());
      ddtq::v1::HeartbeatResponse out;
      grpc::ClientContext context;
      deadline(context);
      auto status = stub.Heartbeat(&context, req, &out);
      if (!status.ok()) {
        // Conservatively stop even on an uncertain renewal. Database fencing still protects
        // publication.
        cancelled = true;
        ddtq::log("heartbeat_stop", attempt.attempt_id() + " " + status.error_message());
        return;
      }
    }
  });
  try {
    ddtq::Artifacts objects;
    ddtq::v1::Manifest manifest;
    manifest.set_schema_version(1);
    manifest.set_job_id(attempt.job_id());
    manifest.set_attempt_id(attempt.attempt_id());
    manifest.set_configuration_sha256(ddtq::fingerprint(attempt.payload()));
    manifest.set_total_segments(segments);
    if (!attempt.checkpoint().empty()) {
      auto previous = objects.manifest(ddtq::reference(attempt.checkpoint()));
      if (previous.configuration_sha256() != manifest.configuration_sha256() ||
          previous.segments_size() != attempt.starting_prefix())
        throw std::runtime_error("pinned checkpoint mismatch");
      for (const auto& segment : previous.segments()) {
        objects.get(segment);
        *manifest.add_segments() = segment;
      }
    }
    struct Temp {
      std::string path;
      ~Temp() {
        if (!path.empty()) {
          std::error_code ignored;
          std::filesystem::remove_all(path, ignored);
        }
      }
    } temp;
    if (spec && spec->handler() == "ffmpeg") {
      char directory[] = "/tmp/ddtq-worker-XXXXXX";
      auto* created = mkdtemp(directory);
      if (!created) throw std::runtime_error("temporary directory failed");
      temp.path = created;
      ddtq::write_file(temp.path + "/input", objects.get(spec->input()));
    }
    const int slowdown = args.number("slowdown", 1);
    auto interrupted = [&] { return stopping.load() || cancelled.load(); };
    auto publish = [&] {
      auto bytes = manifest.SerializeAsString();
      return objects.put("jobs/" + attempt.job_id() + "/attempts/" + attempt.attempt_id() +
                             "/manifests/" + ddtq::fingerprint(bytes),
                         bytes);
    };
    for (int segment = attempt.starting_prefix(); segment < segments && !interrupted(); ++segment) {
      auto began = std::chrono::steady_clock::now();
      std::string bytes;
      if (spec && spec->handler() == "ffmpeg") {
        auto output = temp.path + "/segment.ts";
        ddtq::process({"ffmpeg",
                       "-hide_banner",
                       "-loglevel",
                       "error",
                       "-y",
                       "-i",
                       temp.path + "/input",
                       "-ss",
                       std::to_string(segment * spec->video_segment_seconds()),
                       "-t",
                       std::to_string(spec->video_segment_seconds()),
                       "-an",
                       "-c:v",
                       "libx264",
                       "-preset",
                       "ultrafast",
                       "-pix_fmt",
                       "yuv420p",
                       "-threads",
                       "1",
                       "-fflags",
                       "+bitexact",
                       "-flags:v",
                       "+bitexact",
                       "-f",
                       "mpegts",
                       output},
                      interrupted);
        bytes = ddtq::read_file(output);
        if (bytes.empty()) throw std::runtime_error("empty encoded segment");
      } else if (spec)
        bytes = ddtq::fingerprint(spec->content() + ":" + std::to_string(segment));
      const int effective = segment < std::stoi(args.get("slow-after", "0")) ? 1 : slowdown;
      const int delay =
          spec && spec->handler() == "ffmpeg" ? (effective - 1) * 100 : segment_ms * effective;
      while (!interrupted() &&
             std::chrono::steady_clock::now() - began < std::chrono::milliseconds(delay))
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
      if (!stopping && !cancelled) {
        if (spec) {
          auto ref = objects.put("jobs/" + attempt.job_id() + "/attempts/" + attempt.attempt_id() +
                                     "/segments/" + std::to_string(segment) + "-" +
                                     ddtq::fingerprint(bytes),
                                 bytes);
          *manifest.add_segments() = ref;
          if (args.get("crash-after-upload") == std::to_string(segment + 1)) std::_Exit(77);
        }
        ++progress;
        ddtq::log("segment", attempt.attempt_id() + " prefix=" + std::to_string(progress.load()));
        ddtq::v1::HeartbeatRequest report;
        report.set_attempt_id(attempt.attempt_id());
        report.set_progress(progress.load());
        ddtq::v1::HeartbeatResponse reported;
        grpc::ClientContext context;
        deadline(context);
        if (!stub.Heartbeat(&context, report, &reported).ok()) {
          cancelled = true;
          break;
        }
        if (spec && spec->checkpoint_interval() > 0 &&
            progress % spec->checkpoint_interval() == 0) {
          auto ref = publish();
          ddtq::v1::CheckpointRequest request;
          request.set_attempt_id(attempt.attempt_id());
          request.set_request_id(ddtq::uuid());
          *request.mutable_manifest() = ref;
          bool accepted = false;
          for (int retry = 0; retry < 3 && !accepted; ++retry) {
            ddtq::v1::OperationResponse out;
            grpc::ClientContext checkpoint_context;
            deadline(checkpoint_context);
            auto status = stub.PublishCheckpoint(&checkpoint_context, request, &out);
            if (status.ok())
              accepted = true;
            else if (status.error_code() != grpc::StatusCode::UNAVAILABLE &&
                     status.error_code() != grpc::StatusCode::DEADLINE_EXCEEDED)
              throw ddtq::Error(ddtq::ErrorCode::stale, status.error_message());
          }
          if (!accepted) throw std::runtime_error("checkpoint retries exhausted");
          ddtq::log("worker_checkpoint",
                    attempt.attempt_id() + " prefix=" + std::to_string(progress.load()));
          if (args.get("crash-after-checkpoint") == std::to_string(progress.load())) std::_Exit(78);
        }
        if (args.get("crash-after-segment") == std::to_string(progress.load())) std::_Exit(79);
      }
    }
    if (stopping || cancelled) {
      heartbeat.request_stop();
      ddtq::log("worker_stopped", attempt.attempt_id());
      return;
    }
    ddtq::v1::CompleteRequest req;
    req.set_attempt_id(attempt.attempt_id());
    req.set_result(spec ? ddtq::json(publish()) : "sha256:" + ddtq::fingerprint(attempt.payload()));
    for (int retry = 0; retry < 3 && !stopping; ++retry) {
      ddtq::v1::OperationResponse out;
      grpc::ClientContext context;
      deadline(context);
      auto status = stub.Complete(&context, req, &out);
      if (status.ok()) {
        ddtq::log("worker_complete", attempt.attempt_id());
        break;
      }
      if (status.error_code() != grpc::StatusCode::UNAVAILABLE &&
          status.error_code() != grpc::StatusCode::DEADLINE_EXCEEDED) {
        ddtq::log("completion_rejected", attempt.attempt_id() + " " + status.error_message());
        break;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    heartbeat.request_stop();
  } catch (const std::exception& e) {
    heartbeat.request_stop();
    ddtq::log("handler_error", attempt.attempt_id() + " " + e.what());
    if (!stopping && !cancelled) {
      ddtq::v1::FailRequest request;
      request.set_attempt_id(attempt.attempt_id());
      request.set_error(e.what());
      auto* error = dynamic_cast<const ddtq::Error*>(&e);
      request.set_permanent(error && error->code == ddtq::ErrorCode::invalid);
      ddtq::v1::OperationResponse out;
      grpc::ClientContext context;
      deadline(context);
      stub.Fail(&context, request, &out);
    }
  }
}
}  // namespace
int main(int argc, char** argv) {
  try {
    ddtq::Args args(argc, argv);
    std::signal(SIGINT, stop);
    std::signal(SIGTERM, stop);
    const int slots = args.number("slots", 1), segments = args.number("segments", 20);
    const int segment_ms = args.number("segment-ms", 250),
              heartbeat_ms = args.number("heartbeat-ms", 10000);
    if (slots > 64) throw std::runtime_error("slots must be at most 64");
    grpc::ChannelArguments channel_args;
    channel_args.SetInt("grpc.enable_retries", 0);
    auto channel = grpc::CreateCustomChannel(args.get("server", "localhost:50051"),
                                             grpc::InsecureChannelCredentials(), channel_args);
    auto stub = ddtq::v1::Queue::NewStub(channel);
    auto worker = args.get("worker-id", ddtq::uuid());
    auto queue = args.get("queue", "default");
    std::vector<std::jthread> threads;
    for (int slot = 0; slot < slots; ++slot)
      threads.emplace_back([&] {
        while (!stopping) {
          ddtq::v1::ClaimRequest req;
          req.set_queue(queue);
          req.set_worker_id(worker);
          req.set_capacity(1);
          char hostname[256]{};
          if (gethostname(hostname, sizeof(hostname) - 1) != 0)
            throw std::runtime_error("hostname lookup failed");
          req.set_host_id(args.get("host-id", hostname));
          ddtq::v1::ClaimResponse out;
          grpc::ClientContext context;
          deadline(context);
          auto status = stub->Claim(&context, req, &out);
          if (status.ok() && out.attempts_size() > 0)
            execute(*stub, out.attempts(0), segments, segment_ms, heartbeat_ms, args);
          else {
            if (!status.ok()) ddtq::log("claim_error", status.error_message());
            std::this_thread::sleep_for(std::chrono::milliseconds(250));
          }
        }
      });
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
