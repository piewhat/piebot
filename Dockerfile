FROM rust:latest
WORKDIR /usr/src/piebot
COPY . .
RUN cargo install --path .
CMD ["piebot"]
