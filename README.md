# COCOK — Distributed Recommendation Engine v1.0

Implementasi lengkap sistem rekomendasi terdistribusi berbasis *Item-Based Collaborative Filtering* paralel sesuai spesifikasi pada [PRD.md](PRD.md) dan [PENJELASAN.md](PENJELASAN.md).

## Arsitektur & Paket

- `proto/cocok/v1/cocok.proto` & `gen/cocok/v1/` — Kontrak IDL Protocol Buffers & stub gRPC hasil generate (`buf lint` & `buf generate`).
- `internal/wire/` — Codec little-endian eksplisit (IEEE 754 float64, two's complement int32/int64) dan CRC32C (Castagnoli).
- `internal/sync/` — Jam logis (Lamport clock, Vector clock) dan estimator RTT/offset 4-timestamp (Cristian/NTP).
- `internal/naming/` — Penamaan terstruktur, flat ID Chord ($m$-bit konfigurabel, default 32-bit), dan pencocokan atribut worker (`Matcher`).
- `internal/rpc/` — Interceptor gRPC (*Chain of Responsibility*): semantik `at-most-once` (duplicate filtering + replay) & `at-least-once`, CRC32C end-to-end, deadline, retry backoff, token opsional, dan *fault injection*.
- `internal/mpi/` — Pustaka message passing bergaya MPI dalam Go murni (`Isend`, `Irecv`, `Wait`, `Bcast`, `Scatter`, `Alltoall`, `Gather`, `Reduce`, `Barrier`) dengan transport `InProcessBus` dan `GRPCTransport`.
- `internal/job/` — Kerangka MapReduce generik (`Alltoall` shuffle), generator data sintetis berkelompok, pemuat MovieLens/CSV, pembanding sekuensial, *Ring All-Pairs* CF paralel, dan publikasi *Two-Phase Commit* (2PC).
- `internal/chord/` & `internal/cache/` — Overlay Chord DHT ($O(\log N)$ finger table, stabilisasi, successor list), replikasi primary-backup ($R=2$), serta L2 Block Cache (LRU, read lease, callback invalidation, check-on-use).
- `internal/master/` & `internal/worker/` — Koordinator FIFO dengan *mutual exclusion* terpusat, deteksi kegagalan heartbeat (3 terlewat), pemulihan attempt (maks. 3), serta pemilihan pemimpin *Bully Election* (*Acting Master*).
- `internal/gateway/` & `internal/web/` — REST API `/api/v1` (RFC 9457 `application/problem+json`, `ETag`/`304`, L1 Edge Cache + singleflight) dan Web UI tunggal tersemat di biner (`GET /`).
- `cmd/cocok/` — Biner tunggal lintas platform (`master`, `worker`, `gateway`, `local`, `bench`).

## Perintah Utama

```bash
# Jalankan seluruh pengujian otomatis
go test -v ./...

# Jalankan benchmark latensi (NFR-01) & speedup (NFR-03)
go run ./cmd/cocok bench

# Jalankan seluruh sistem dalam 1 proses (mode demo cadangan)
go run ./cmd/cocok local --http :8080 --workers 4

# Build biner tunggal statis (tanpa CGO)
CGO_ENABLED=0 go build -o cocok ./cmd/cocok
```

## Dokumentasi Lanjutan

- [Architecture Decision Records (ADR)](docs/ADR.md)
- [Panduan Deployment LAN, Firewall, & 4 Laptop](docs/DEPLOYMENT.md)
- [Matriks Pembuktian Kebutuhan (FR & NFR)](docs/VERIFICATION.md)
