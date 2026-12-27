FROM rust:1.100-slim AS build
WORKDIR /src
COPY . .
RUN cargo build --profile dist -p aankhd --bin aankhd --bin aankh-adapter

FROM debian:bookworm-slim
RUN apt-get update \
  && apt-get install -y --no-recommends ca-certificates \
  && rm -rf /var/lib/apt/lists/* \
  && groupadd --system --gid 10001 aankh \
  && useradd --system --uid 10001 --gid aankh --home-dir /var/lib/aankh --shell /usr/sbin/nologin aankh \
  && install -d -o aankh -g aankh -m 0750 /var/lib/aankh
COPY --from=build /src/target/dist/aankhd /usr/local/bin/aankhd
COPY --from=build /src/target/dist/aankh-adapter /usr/local/bin/aankh-adapter
USER aankh
ENTRYPOINT ["/usr/local/bin/aankhd"]