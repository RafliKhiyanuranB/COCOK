# COCOK — Distributed Recommendation Engine

**Mata Kuliah:** Sistem Terdistribusi 2026 · Program Studi Teknik Informatika (PSTIF) · Universitas Trunojoyo Madura

**COCOK** adalah platform mesin rekomendasi terdistribusi berbasis *Item-Based Collaborative Filtering* paralel yang dirancang berjalan di atas **4 laptop pada satu jaringan LAN** tanpa basis data terpusat dan tanpa koneksi internet luar.

---

## Tim Pengembang & Pembagian Pilar ([PRD §1.6](docs/PRD.md))

| No | Anggota | NIM | Pilar & Cakupan Tanggung Jawab | Peninjau PR |
| :---: | :--- | :---: | :--- | :--- |
| 1 | **Rafli Khiyanuran Bazhari** | `240411100001` | **RPC, Jaringan, & Sinkronisasi Jam** — IDL Protobuf, interceptor RPC (Lamport/Vector clock, seq, duplicate filtering, CRC32C), RTT & clock offset Heartbeat, CLI, CI, build lintas OS, benchmark | Zakaria |
| 2 | **Muhammad Fajar Nugroho** | `240411100103` | **MPI, MapReduce, & Job `train`** — Pustaka MPI Go (`Isend`/`Irecv`/`Wait`, `Bcast`, `Scatter`, `Alltoall`, `Gather`, `Reduce`), Tahap A MapReduce, Tahap B Ring All-Pairs, runtime worker | Rafli |
| 3 | **Zakaria Mujur Prasetyo** | `240411100144` | **Chord DHT, Replikasi, & Cache** — Overlay Chord 32-bit (`succ(k)`, Finger Table, stabilisasi), replikasi primary-backup (`R=2`), L2 Block Cache (LRU Stack Property, lease 10 dtk, callback invalidasi, check-on-use), klien DHT, penyimpanan 2PC | Irma |
| 4 | **Irma Annisatul Jannah** | `240411100014` | **Master, Gateway, & Web UI** — Antrean FIFO, mutual exclusion, seleksi atribut & retry, Bully election, REST `/api/v1` (`problem+json`, `304`), L1 Edge Cache, penyajian rekomendasi, antarmuka web statis | Fajar |

---

## Ringkasan Arsitektur Sistem

COCOK memisahkan dua beban kerja yang berlawanan sifat menggunakan arsitektur hibrida **Master-Slave** (kontrol job) dan **Peer-to-Peer Chord DHT** (penyimpanan data & komputasi MPI):

```mermaid
flowchart LR
    UI["Web UI Statis (internal/web & fe/)<br/>HTML · CSS · Vanilla JS"] -->|REST /api/v1| GW["Gateway HTTP + L1 Edge Cache<br/>(LRU TTL 5s/300s · ETag 304)"]
    GW -->|Submit/Status Job| M["Master Node<br/>(FIFO · Mutex · Heartbeat)"]
    M -->|gRPC StartTask| W["4 Worker Laptop (MPI)<br/>MapReduce + Ring All-Pairs"]
    W -->|Prepare & Commit 2PC| DHT["Chord DHT 32-bit (R=2)<br/>+ L2 Block Cache (Lease 10s)"]
    GW -->|Jalur Baca Online| DHT
```

- **Jalur Offline (*Training* — `POST /api/v1/jobs`)**: Menjalankan MapReduce (`Alltoall` shuffle) dan *Ring All-Pairs* non-blocking (`Isend`/`Irecv`) di banyak worker, lalu mempublikasikan model secara atomik lewat *Two-Phase Commit* (2PC) ke kunci `model:current` pada Chord DHT.
- **Jalur Online (*Serving* — `GET /api/v1/users/{id}/recommendations`)**: Melayani rekomendasi berlatensi rendah (`p95 < 100 ms`) melalui **L1 Edge Cache** (Gateway) → **L2 Block Cache** (Worker Lease) → **Chord DHT** (`R=2`), lengkap dengan *fallback* item populer untuk pengguna baru (*cold-start*). Jalur baca tetap hidup walaupun Master mati.

---

## Struktur Direktori & Indeks Dokumen

| Folder / Berkas | Fungsi Utama |
| :--- | :--- |
| [`proto/cocok/v1/`](proto/cocok/v1/cocok.proto) & [`gen/cocok/v1/`](gen/cocok/v1) | Kontrak IDL Protocol Buffers & stub gRPC hasil generate (`buf lint` & `buf generate`) |
| [`cmd/cocok/main.go`](cmd/cocok/main.go) | Biner tunggal lintas platform (`master`, `worker`, `gateway`, `local`, `bench`) |
| [`internal/wire/`](internal/wire/wire.go) & [`internal/sync/`](internal/sync/clocks.go) | Codec little-endian eksplisit, CRC32C, Lamport/Vector clock, estimator NTP/Cristian |
| [`internal/naming/`](internal/naming/naming.go) & [`internal/rpc/`](internal/rpc/interceptors.go) | Penamaan terstruktur/Chord/atribut, interceptor RPC `at-most-once` & `at-least-once` |
| [`internal/mpi/`](internal/mpi/mpi.go) & [`internal/job/`](internal/job/cf.go) | Pustaka MPI Go, MapReduce generik, Ring All-Pairs CF paralel, & publikasi 2PC |
| [`internal/chord/`](internal/chord/node.go) & [`internal/cache/`](internal/cache/cache.go) | Overlay Chord DHT ($R=2$) dan cache berlapis L1/L2 dengan lease & callback |
| [`internal/master/`](internal/master/master.go), [`internal/worker/`](internal/worker/worker.go), [`internal/gateway/`](internal/gateway/gateway.go) | Master FIFO/mutex, runtime Worker + Bully Election, REST API `/api/v1`, Web UI tersemat |
| [`docs/PRD.md`](docs/PRD.md) & [`docs/PENJELASAN.md`](docs/PENJELASAN.md) | *Product Requirements Document* v1.0 & penjelasan konsep proyek |
| [`docs/ADR.md`](docs/ADR.md), [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md), [`docs/VERIFICATION.md`](docs/VERIFICATION.md) | Catatan keputusan arsitektur (ADR), panduan 4 laptop LAN/firewall, matriks bukti FR/NFR |
| [`docs/WORKFLOW.md`](docs/WORKFLOW.md), [`docs/BACKEND-WORKFLOW.md`](docs/BACKEND-WORKFLOW.md), [`docs/FE-GUIDE.md`](docs/FE-GUIDE.md) | Alur kerja tim & panduan FE/BE |
| [`contracts/API-CONTRACT.md`](contracts/API-CONTRACT.md) & [`fe/`](fe) | Kontrak payload REST & antarmuka web simulator/live mandiri |

---

## Status Progres Repositori

| Komponen | Status | Keterangan |
| :--- | :---: | :--- |
| Dokumentasi PRD, ADR, Deployment, & Pembuktian (`docs/`) | Selesai | Lengkap beserta pemetaan FR-01–FR-14 dan NFR-01–NFR-04 |
| Kontrak REST & Frontend Statis (`contracts/`, `fe/`, `internal/web/`) | Selesai | HTML/CSS/JS murni tanpa framework/build/CDN + Simulator offline |
| Backend Go (`cmd/`, `proto/`, `gen/`, `internal/*`, CI) | Selesai | Seluruh layanan gRPC, MPI, MapReduce, Chord R=2, Cache Lease, Bully, REST, & test lulus |

---

## Menjalankan & Menguji

```powershell
# 1. Jalankan seluruh sistem dalam 1 proses (Mode Lokal)
go run ./cmd/cocok local --http :8080 --workers 4
# Lalu buka http://localhost:8080

# 2. Jalankan seluruh unit & integration test
go test -v ./...

# 3. Jalankan benchmark latensi (NFR-01) & speedup P=4 vs P=1 (NFR-03)
go run ./cmd/cocok bench --users 20000 --items 4000 --k 20 --requests 200

# 4. Build biner tunggal statis (tanpa CGO)
CGO_ENABLED=0 go build -o bin/cocok.exe ./cmd/cocok
```

Untuk menjalankan di **4 laptop pada satu LAN**, lihat panduan lengkap di [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md).
