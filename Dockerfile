# syntax=docker/dockerfile:1

# ---- build stage: compile and run the test suite (Release, -O3)
FROM ubuntu:24.04 AS build
RUN apt-get update \
 && apt-get install -y --no-install-recommends g++ cmake ninja-build git ca-certificates \
 && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY . .
RUN cmake -S . -B build -G Ninja -DCMAKE_BUILD_TYPE=Release -DSENTINEL_BUILD_BENCH=OFF \
 && cmake --build build \
 && ctest --test-dir build --output-on-failure

# ---- runtime stage: just the binary
FROM ubuntu:24.04
RUN useradd --system --no-create-home --shell /usr/sbin/nologin sentinel
COPY --from=build /src/build/sentinel_proxy /usr/local/bin/sentinel_proxy
USER sentinel
EXPOSE 8080
# SIGTERM (docker stop) triggers a graceful drain of in-flight requests.
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/sentinel_proxy"]
CMD ["--help"]
