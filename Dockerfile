FROM rust:1.99.1-slim-bookworm AS build
# the slim image has no C compiler, which bundled SQLite needs
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc libc6-dev \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked

FROM debian:bookworm-slim
# rustls verifies GitHub's certificate against the system root store
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --create-home --uid 1000 hookhub
COPY --from=build /src/target/release/hookhub /usr/local/bin/hookhub
USER hookhub
# default for plain `docker run` with an arbitrary uid (no passwd entry); compose overrides it with the host HOME
ENV HOME=/home/hookhub
ENTRYPOINT ["hookhub"]
CMD ["daemon"]
