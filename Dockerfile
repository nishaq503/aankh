FROM rust:1.100-slim AS build
WORKDIR /src
COPY . .
RUN cargo build --profile dist -p aankhd --bin aankhd --bin aankh-adapter

FROM debian:bookworm-slim
RUN apt-get update \
  && apt-get install -y --no-recommends ca-certificates \
  && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/dist/aankhd /usr/local/bin/aankhd
COPY --from=build /src/target/dist/aankh-adapter /usr/local/bin/aankh-adapter
ENTRYPOINT ["/usr/local/bin/aankhd"]