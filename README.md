<div align="center">

# ⚡ Lightstream

**A lightweight, Kafka-compatible event streaming broker written in Rust.**

[![Rust](https://img.shields.io/badge/Rust-Edition_2024-orange?logo=rust)](https://www.rust-lang.org/)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Docker](https://img.shields.io/badge/docker-ready-2496ED?logo=docker)](Dockerfile)

*Drop-in Kafka replacement · Single binary · No JVM · No Zookeeper · Sub-millisecond p50 latency*

</div>

---

## Why Lightstream?

Apache Kafka is powerful but heavy — it demands a JVM, gigabytes of heap, and historically required Zookeeper. Lightstream provides a **Kafka-compatible** TCP interface in a single native binary that starts in milliseconds and runs comfortably on machines with as little as **200 MB of RAM**.

| | Apache Kafka | Lightstream |
|--|-------------|-------------|
| Runtime | JVM (4–8 GB heap typical) | Native binary (~50 MB RSS) |
| Dependencies | Zookeeper / KRaft controller | None (embedded Raft) |
| Cold start | 10–30 s | < 1 s |
| Deployment | JARs + config + scripts | Single binary or Docker image |
| Client SDKs | Kafka-native | **Uses your existing Kafka clients** |

## Features

- 🔌 **Kafka Wire Protocol** — Speaks the native Kafka TCP protocol (v2.4+). Use `kafka-python`, `confluent-kafka`, `librdkafka`, `kcat`, or any Kafka client you already have.
- 📝 **Segmented Log Storage** — Append-only segment files with configurable rolling, retention, and sparse indexing.
- 👥 **Consumer Group Coordination** — Full `JoinGroup` / `SyncGroup` / `Heartbeat` / `LeaveGroup` lifecycle with `__consumer_offsets` stored internally.
- 🏗️ **High-Availability Clustering** *(Enterprise feature)* — Raft-based metadata quorum via [Openraft](https://github.com/datafuselabs/openraft) with configurable data replication factor.
- 📊 **Prometheus Metrics** — Built-in `/metrics` endpoint with counters, gauges, and histograms for every API call.
- 🌐 **Admin REST API** — JSON endpoints for topic introspection, consumer group monitoring, and message browsing.
- 🧹 **Background Housekeeping** — Automatic log compaction, segment GC, and session expiry.
- 🧊 **Dual Storage Modes** — In-memory (blazing fast, ephemeral) or disk-backed (persistent, production-ready).

## Editions

| Capability | Community | Enterprise |
|-----------|:---------:|:----------:|
| Kafka protocol (Produce, Fetch, Metadata, …) | ✅ | ✅ |
| Segmented log storage (memory + disk) | ✅ | ✅ |
| Consumer group coordination | ✅ | ✅ |
| Prometheus metrics + Admin REST API | ✅ | ✅ |
| Raft metadata quorum (multi-node HA) | — | ✅ |
| Data replication (configurable RF) | — | ✅ |
| Persistent Raft state (Sled) | — | ✅ |

The Enterprise edition is enabled via the `enterprise` Cargo feature flag.

---

## Quick Start

### From Source

```bash
# Prerequisites: Rust toolchain (https://rustup.rs/)
git clone https://github.com/vibe-foundry/lightstream.git
cd lightstream

# Community Edition (standalone, in-memory)
cargo run

# Enterprise Edition (with Raft clustering support)
cargo run --features enterprise
```

### With Docker

```bash
# Community Edition
make build-community
make start-community

# Enterprise Edition (3-node cluster + Prometheus + Grafana)
make build-enterprise
make start-enterprise
```

### Verify It Works

```bash
# Using kcat (formerly kafkacat)
kcat -L -b 127.0.0.1:9092

# Using kafka-python
python3 -c "
from kafka import KafkaProducer
p = KafkaProducer(bootstrap_servers='localhost:9092')
p.send('test-topic', b'Hello Lightstream!').get(timeout=5)
print('✅ Message sent!')
"
```

---

## Configuration

All configuration is driven through **environment variables**. No config files needed.

### Core Settings

| Variable | Default | Description |
|----------|---------|-------------|
| `LIGHTSTREAM_STORAGE_MODE` | `memory` | `memory` or `disk` |
| `LIGHTSTREAM_DATA_DIR` | `./data` | Data directory for disk mode |
| `LIGHTSTREAM_DISK_SYNC` | `async` | `async` (buffered) or `sync` (fsync on every write) |
| `LIGHTSTREAM_DEFAULT_PARTITIONS` | `1` | Default partition count for new topics |
| `LIGHTSTREAM_ADVERTISED_LISTENERS` | `127.0.0.1` | Hostname advertised to Kafka clients |
| `LIGHTSTREAM_ADVERTISED_PORT` | `9092` | Port advertised to Kafka clients |
| `RUST_LOG` | `info` | Log level (`debug`, `info`, `warn`, `error`) |

### Storage & Retention

| Variable | Default | Description |
|----------|---------|-------------|
| `LIGHTSTREAM_SEGMENT_MAX_BYTES` | `67108864` (64 MB) | Max segment file size before rolling |
| `LIGHTSTREAM_SEGMENT_MAX_MS` | `3600000` (1 hour) | Max segment age before rolling |
| `LIGHTSTREAM_RETENTION_MS` | `604800000` (7 days) | Log retention period (`-1` = infinite) |
| `LIGHTSTREAM_INDEX_INTERVAL_BYTES` | `4096` | Sparse index entry interval |
| `LIGHTSTREAM_LOG_CLEANUP_INTERVAL_MS` | `300000` (5 min) | Housekeeper GC interval |
| `LIGHTSTREAM_MEMORY_MAX_RECORDS` | `1000000` | Max records per partition in memory mode |

### Observability

| Variable | Default | Description |
|----------|---------|-------------|
| `LIGHTSTREAM_METRICS_ENABLED` | `false` | Enable Prometheus `/metrics` endpoint on port `9093` |

### Clustering (Enterprise Only)

| Variable | Default | Description |
|----------|---------|-------------|
| `LIGHTSTREAM_CLUSTER_SYNC` | `none` | `none` or `raft` |
| `LIGHTSTREAM_NODE_ID` | `1` | Unique Raft node ID |
| `LIGHTSTREAM_RPC_ADDR` | `127.0.0.1:50051` | Raft RPC bind address |
| `LIGHTSTREAM_CLUSTER_MEMBERS` | *(empty)* | Comma-separated `id:host:port` list (e.g. `1:node1:50051,2:node2:50051,3:node3:50051`) |
| `LIGHTSTREAM_DATA_REPLICATION_FACTOR` | `1` | Data replication factor across cluster nodes |

---

## Architecture

```
┌─────────────────────────────────────────────────────────┐
│                    Kafka Clients                        │
│         (kafka-python, librdkafka, kcat, ...)           │
└───────────────────┬─────────────────────────────────────┘
                    │ Kafka TCP Protocol (port 9092)
                    ▼
┌─────────────────────────────────────────────────────────┐
│                   Protocol Handler                      │
│    ApiVersions │ Metadata │ Produce │ Fetch │ ...       │
├─────────────────────────────────────────────────────────┤
│              Consumer Group Coordinator                 │
│      JoinGroup │ SyncGroup │ Heartbeat │ LeaveGroup     │
├─────────────────────────────────────────────────────────┤
│                   Storage Engine                        │
│     ┌──────────┐  ┌────────────┐  ┌──────────────┐     │
│     │  Memory   │  │   Segment  │  │    Sparse    │     │
│     │ Partitions│  │   Files    │  │    Index     │     │
│     └──────────┘  └────────────┘  └──────────────┘     │
├─────────────────────────────────────────────────────────┤
│              Replication Layer (Enterprise)              │
│         ┌──────────────────────────────┐                │
│         │  Openraft Consensus Engine   │                │
│         │   (Sled or Memory Store)     │                │
│         └──────────────────────────────┘                │
└─────────────────────────────────────────────────────────┘
         │                                    │
    Admin REST API                    Prometheus Metrics
    (port 9093)                       (/metrics on 9093)
```

For the full architecture specification, see [`docs/spec-architecture-lightstream.md`](docs/spec-architecture-lightstream.md).

---

## Kafka Protocol Compatibility

| ApiKey | API | Status |
|--------|-----|--------|
| `0` | Produce | ✅ Supported |
| `1` | Fetch | ✅ Supported |
| `2` | ListOffsets | ✅ Supported |
| `3` | Metadata | ✅ Supported |
| `8` | OffsetCommit | ✅ Supported |
| `9` | OffsetFetch | ✅ Supported |
| `10` | FindCoordinator | ✅ Supported |
| `11` | JoinGroup | ✅ Supported |
| `12` | Heartbeat | ✅ Supported |
| `13` | LeaveGroup | ✅ Supported |
| `14` | SyncGroup | ✅ Supported |
| `18` | ApiVersions | ✅ Supported |
| `19` | CreateTopics | ✅ Supported |
| `20` | DeleteTopics | ✅ Supported |
| `22, 32, 36, 37, 61` | Various | 🔇 Stubbed (graceful no-op) |

---

## Performance Benchmarks

Both editions were tested with **1,000,000 messages** via a native async Rust Kafka performance driver.

### Community Edition (Single Node)

```
✅ KAFKA BENCHMARK REPORT (NATIVE RUST):
------------------------------------------------
Total elapsed time : 97.35 secs
Actual Throughput  : 10,271 records/sec
Average Latency    : 0.10 ms
p50 Latency        : 0.09 ms
p90 Latency        : 0.11 ms
p95 Latency        : 0.14 ms
p99 Latency        : 0.34 ms
p99.9 Latency      : 1.07 ms
```

### Enterprise Edition (3-Node Raft Cluster, RF=1)

```
✅ KAFKA BENCHMARK REPORT (NATIVE RUST):
------------------------------------------------
Total elapsed time : 117.61 secs
Actual Throughput  : 8,502 records/sec
Average Latency    : 0.12 ms
p50 Latency        : 0.09 ms
p90 Latency        : 0.15 ms
p95 Latency        : 0.23 ms
p99 Latency        : 0.57 ms
p99.9 Latency      : 1.87 ms
```

> **Note:** The Enterprise cluster decouples the control plane (Raft) from the data plane. With `RF=1`, data-path throughput is natively comparable to standalone performance.

---

## Observability

When `LIGHTSTREAM_METRICS_ENABLED=true`, Lightstream exposes a Prometheus-compatible `/metrics` endpoint on port `9093`.

**Available metrics:**

| Metric | Type | Description |
|--------|------|-------------|
| `lightstream_requests_total` | Counter | Total requests by API type |
| `lightstream_errors_total` | Counter | Total errors by API type |
| `lightstream_messages_produced_total` | Counter | Messages appended |
| `lightstream_bytes_produced_total` | Counter | Bytes appended |
| `lightstream_messages_fetched_total` | Counter | Messages fetched |
| `lightstream_bytes_fetched_total` | Counter | Bytes fetched |
| `lightstream_active_connections` | Gauge | Open TCP connections |
| `lightstream_topics_count` | Gauge | Number of topics |
| `lightstream_partitions_count` | Gauge | Total partitions |
| `lightstream_consumer_groups_count` | Gauge | Active consumer groups |
| `lightstream_request_duration_seconds` | Histogram | Request latency by API type |

Use `make start-community` or `make start-enterprise` to spin up Lightstream with **Prometheus** (`:9090`) and **Grafana** (`:3000`) pre-configured.

---

## Admin REST API

The HTTP console runs on port `9093` alongside the metrics endpoint.

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/system` | GET | Broker status and version |
| `/api/topics` | GET | List all topics with partition sizes |
| `/api/groups` | GET | List consumer group offset state |
| `/api/topics/{topic}/partitions/{partition}/messages` | GET | Browse messages (last 100) |
| `/metrics` | GET | Prometheus metrics *(if enabled)* |

---

## Testing

```bash
# Run all E2E integration tests (uses Docker Compose + pytest)
make test-e2e

# Run individually
make test-e2e-community
make test-e2e-enterprise

# Load tests (1M messages)
make test-load-community
make test-load-enterprise
```

---

## Roadmap

- [x] **Phase 1:** Network Core & Protocol Decoder (TCP handshakes, ApiVersions)
- [x] **Phase 2:** Segmented Log Storage (Produce/Fetch, disk persistence)
- [x] **Phase 3:** Consumer Group Coordination (`__consumer_offsets`)
- [x] **Phase 4:** High-Availability Clustering (Raft consensus via Openraft)
- [ ] **Phase 5:** TLS/SASL authentication
- [ ] **Phase 6:** Log compaction (key-based deduplication)
- [ ] **Phase 7:** Transactions & exactly-once semantics
- [ ] **Phase 8:** Web-based admin console

---

## Contributing

Contributions are welcome! Please open an issue to discuss your idea before submitting a PR.

```bash
# Lint
make lint

# Format check
make fmt
```

---

## License

<!-- TODO: Add your license choice here before publishing -->
This project is licensed under the [Apache License 2.0](LICENSE).
