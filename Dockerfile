# syntax=docker/dockerfile:1
FROM ubuntu:24.04 AS build

RUN apt-get update && apt-get install -y --no-install-recommends \
    g++ cmake make ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY CMakeLists.txt ./
COPY src ./src
COPY client ./client
COPY bench ./bench
COPY tests ./tests

RUN cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DKVSTORE_BUILD_TESTS=OFF \
    && cmake --build build -j"$(nproc)"

FROM ubuntu:24.04
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /app
COPY --from=build /src/build/kvnode /app/kvnode
COPY --from=build /src/build/kv_cli /app/kv_cli

EXPOSE 7001
ENTRYPOINT ["/app/kvnode"]
CMD ["--config", "/config/node_a.conf"]
