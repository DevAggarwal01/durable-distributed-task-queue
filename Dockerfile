FROM ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391 AS build
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    ca-certificates cmake ninja-build g++ pkg-config libssl-dev libpqxx-dev libgrpc++-dev \
    libprotobuf-dev protobuf-compiler protobuf-compiler-grpc libgtest-dev libcurl4-openssl-dev prometheus-cpp-dev && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY . .
RUN cmake --preset dev && cmake --build --preset dev -j2 && ctest --test-dir build/dev -R queue_unit --output-on-failure

FROM ubuntu:24.04@sha256:168a88cc61bdd95c8f871e3903d4e0a525e340c2b28a70dadd6d1503ecc7c391
RUN apt-get update && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
    ca-certificates libpqxx-7.8t64 libgrpc++1.51t64 libprotobuf32t64 libssl3t64 libcurl4t64 libprometheus-cpp-pull1.0 ffmpeg && rm -rf /var/lib/apt/lists/*
WORKDIR /app
COPY --from=build /app/build/dev/queue_server /app/build/dev/queue_worker /app/build/dev/queue_cli /app/build/dev/queue_migrate /app/bin/
COPY --from=build /app/build/dev/queue_artifacts /app/bin/
COPY migrations /app/migrations
USER 10001:10001
CMD ["/app/bin/queue_server"]
