FROM rust:1.98.1-slim
RUN apt-get update && apt-get install -y --no-install-recommends iproute2 iptables libssl3t64 \
    && rm -rf /var/lib/apt/lists/*
