# Hugi dev/test image: Ubuntu 24.04 + Rust.
# Use this on macOS to build and test in a Linux environment (e.g. for io_uring).
# On real Linux hosts, the container uses the host kernel (recent Ubuntu = recent kernel).

FROM ubuntu:24.04

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    curl \
    pkg-config \
    libssl-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Install Rust (nightly) via rustup so monoio 0.2.x compiles. Avoid interactive prompts.
ENV RUSTUP_INIT_SKIP_PATH_CHECK=yes
RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain nightly
ENV PATH="/root/.cargo/bin:${PATH}"

WORKDIR /app

# Default: build and run tests so `docker compose run hugi` runs tests.
# Override with: docker compose run hugi cargo run
CMD ["cargo", "test"]
