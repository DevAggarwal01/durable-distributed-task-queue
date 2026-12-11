#include <grpcpp/grpcpp.h>

#include <chrono>
#include <iostream>

#include "ddtq/artifacts.hpp"
#include "ddtq/common.hpp"
#include "queue.grpc.pb.h"

int main(int argc, char** argv) {
  try {
    ddtq::Args args(argc, argv);
    grpc::ChannelArguments channel_args;
    channel_args.SetInt("grpc.enable_retries", 0);
    auto stub = ddtq::v1::Queue::NewStub(grpc::CreateCustomChannel(
        args.get("server", "localhost:50051"), grpc::InsecureChannelCredentials(), channel_args));
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
    ddtq::v1::Job job;
    grpc::Status status;
    if (args.get("action") == "complete" || args.get("action") == "checkpoint") {
      ddtq::v1::OperationResponse out;
      if (args.get("action") == "complete") {
        ddtq::v1::CompleteRequest request;
        request.set_attempt_id(args.get("attempt"));
        request.set_result(args.get("result"));
        status = stub->Complete(&context, request, &out);
      } else {
        ddtq::v1::CheckpointRequest request;
        request.set_attempt_id(args.get("attempt"));
        request.set_request_id(args.get("request-id"));
        *request.mutable_manifest() = ddtq::reference(args.get("ref"));
        status = stub->PublishCheckpoint(&context, request, &out);
      }
      if (!status.ok())
        throw std::runtime_error(std::to_string(status.error_code()) + ": " +
                                 status.error_message());
      std::cout << out.DebugString();
      return 0;
    }
    if (args.get("action") == "enqueue") {
      ddtq::v1::EnqueueRequest request;
      request.set_queue(args.get("queue", "default"));
      request.set_idempotency_key(args.get("key", ddtq::uuid()));
      if (!args.get("handler").empty()) {
        ddtq::v1::JobSpec spec;
        spec.set_schema_version(1);
        spec.set_handler(args.get("handler"));
        spec.set_segments(args.number("segments", 20));
        spec.set_segment_ms(args.number("segment-ms", 250));
        spec.set_checkpoint_interval(
            args.get("checkpoint-interval") == "0" ? 0 : args.number("checkpoint-interval", 2));
        spec.set_content(args.get("payload", "synthetic-job"));
        if (spec.handler() == "ffmpeg") {
          ddtq::Artifacts objects;
          auto bytes = ddtq::read_file(args.get("input"));
          *spec.mutable_input() = objects.put("inputs/" + ddtq::fingerprint(bytes), bytes);
          spec.set_codec("libx264");
          spec.set_video_segment_seconds(args.number("video-segment-seconds", 1));
        }
        request.set_payload(ddtq::json(spec));
      } else
        request.set_payload(args.get("payload", "synthetic-job"));
      status = stub->Enqueue(&context, request, &job);
    } else if (args.get("action") == "get") {
      ddtq::v1::GetJobRequest request;
      request.set_job_id(args.get("job"));
      status = stub->GetJob(&context, request, &job);
    } else
      throw std::runtime_error(
          "use --action enqueue [--key KEY --payload TEXT] or --action get --job UUID");
    if (!status.ok())
      throw std::runtime_error(std::to_string(status.error_code()) + ": " + status.error_message());
    if (args.get("json") == "true")
      std::cout << ddtq::json(job) << '\n';
    else if (args.get("id-only") == "true")
      std::cout << job.job_id() << '\n';
    else
      std::cout << job.DebugString();
  } catch (const std::exception& error) {
    std::cerr << error.what() << '\n';
    return 1;
  }
}
