# COCOK: Distributed Recommendation Engine

![COCOK: 4-Laptop Distributed Recommendation Engine (Similar Items, Instant Results)](docs/assets/cocok-overview.jpg)

**Mata Kuliah:** Sistem Terdistribusi 2026 · Program Studi Teknik Informatika (PSTIF) · Universitas Trunojoyo Madura

---

## Penjelasan Singkat & Alur Presentasi Sistem

Secara sederhana, **COCOK** merupakan sistem rekomendasi yang dapat memberikan rekomendasi barang kepada pengguna berdasarkan kemiripan barang yang pernah disukai atau dinilai oleh pengguna lain.

Sistem ini menggunakan metode **Item-Based Collaborative Filtering** dan dirancang untuk berjalan menggunakan **empat laptop yang saling terhubung dalam satu jaringan LAN**, tanpa membutuhkan database terpusat maupun koneksi internet luar.

### Tiga Permasalahan Utama & Solusi

1. **Komputasi yang berat:** Ketika jumlah barang dan data pengguna semakin banyak, proses menghitung kemiripan antarbarang membutuhkan sumber daya yang besar.
2. **Kebutuhan respons yang cepat:** Pengguna tidak ingin menunggu lama ketika meminta rekomendasi.
3. **Ketergantungan pada server pusat:** Jika seluruh data hanya disimpan di satu server, ketika server tersebut mengalami gangguan, layanan bisa ikut berhenti.

Karena itu, solusi yang kami gunakan adalah **membagi pekerjaan komputasi ke empat laptop** dan **mendistribusikan penyimpanan datanya** secara merata.

### Gambaran Besar Sistem (Dua Alur Kerja)

Sistem memiliki dua alur kerja utama:
- **Jalur Offline (*Training*):** Digunakan untuk melakukan proses perhitungan model rekomendasi yang membutuhkan komputasi cukup berat (`POST /api/v1/jobs`).
- **Jalur Online (*Serving*):** Digunakan untuk melayani pengguna yang meminta rekomendasi melalui web (`GET /api/v1/users/{id}/recommendations`).

Dengan memisahkan proses menghitung model dari proses menampilkan rekomendasi, pelayanan kepada pengguna tetap cepat (`< 100 ms`).

### Mengenal Komponen Sistem

- **Gateway:** Bertugas menjadi pintu masuk permintaan dari pengguna (REST `/api/v1` dan Web UI).
- **Master:** Bertugas mengatur antrean pekerjaan dan membagikan tugas kepada worker.
- **Worker:** Bagian yang menjalankan proses komputasi paralel (*MapReduce* & *Ring All-Pairs*).
- **Chord DHT:** Sistem penyimpanan terdistribusi berbentuk cincin (*ring*), sehingga data tidak bergantung pada satu tempat saja (dilengkapi replikasi cadangan `R = 2`).
- **Cache:** Penyimpanan sementara (L1 Edge Cache & L2 Block Lease Cache) untuk data yang sering diakses agar proses pengambilan data menjadi lebih cepat.

```mermaid
flowchart LR
    UI["Web UI Statis (fe/)<br/>HTML · CSS · Vanilla JS"] -->|REST /api/v1| GW["Gateway HTTP + L1 Edge Cache<br/>(Pintu Masuk · TTL 5s/300s)"]
    GW -->|1. Submit/Status Job| M["Master Node<br/>(Atur Antrean · Bagi Tugas · Heartbeat)"]
    M -->|2. Bagi Tugas gRPC| W["4 Worker Laptop (MPI)<br/>MapReduce + Ring All-Pairs"]
    W -->|3. Simpan & Sah-kan 2PC| DHT["Chord DHT 32-bit (Cadangan R=2)<br/>+ L2 Block Cache (Lease 10s)"]
    GW -->|Jalur Baca Cepat Online| DHT
```

### Masuk ke Alur Kerja & Praktik Langsung

Berikut urutan praktik langsung di Web UI (`http://localhost:8080` pada mode `local`, atau IP Gateway laptop Master saat demo 4 laptop):
1. **Jalankan Sistem:** Jalankan `go run ./cmd/cocok local --http :8080 --workers 4` (atau jalankan biner di 4 laptop sesuai [docs/DEPLOYMENT.md](docs/DEPLOYMENT.md)).
2. **Cek Panel Cluster:** Pastikan keempat worker berstatus `ALIVE` pada cincin Chord 32-bit beserta nilai RTT dan clock offset masing-masing.
3. **Jalankan Panel Train (Jalur Offline):** Klik **Jalankan Training Job** untuk menghitung kemiripan antarbarang secara paralel di 4 worker dan melakukan publikasi atomik (*Two-Phase Commit*) ke Chord DHT.
4. **Uji Panel Recommend (Jalur Online):**
   - Ambil rekomendasi `user-00001` pertama kali → data diambil dari **`CHORD`**.
   - Ambil rekomendasi `user-00001` kedua kali → data langsung diambil dari **`EDGE`** cache dengan latensi jauh lebih rendah.
   - Uji `user-baru` → sistem menampilkan item populer (*cold-start*).

---

## Pemetaan Konsep Kuliah Sistem Terdistribusi ke Kode

| Konsep Kuliah | Penjelasan Sederhana | Wujud Nyata di Kode |
| :--- | :--- | :--- |
| **Arsitektur Hibrida** | Master-Slave untuk koordinasi job, P2P (Chord & MPI) untuk simpan data dan hitung paralel | [`internal/master/`](internal/master/master.go), [`internal/worker/`](internal/worker/worker.go) |
| **RPC & At-Most-Once** | Panggil prosedur jarak jauh seperti fungsi lokal; retry akibat jaringan macet tetap hanya membuat 1 job | [`proto/cocok/v1/`](proto/cocok/v1/cocok.proto), [`internal/rpc/`](internal/rpc/interceptors.go) |
| **Integritas Data (`CRC32C`)** | Verifikasi checksum end-to-end; payload rusak otomatis memicu retry | [`internal/wire/`](internal/wire/wire.go) |
| **Sinkronisasi Jam** | Heartbeat tiap 2 detik ukur RTT & clock offset (Cristian/NTP), ditambah Lamport & Vector Clock di log | [`internal/sync/`](internal/sync/clocks.go) |
| **MPI & MapReduce** | Pustaka message passing Go murni (`Isend/Irecv`, `Bcast`, `Scatter`, `Alltoall`, `Gather`, `Reduce`) tanpa OpenMPI eksternal | [`internal/mpi/`](internal/mpi/mpi.go), [`internal/job/`](internal/job/cf.go) |
| **Chord DHT (Tanpa DB Pusat)** | Cincin kunci 32-bit $O(\log N)$ dengan finger table dan stabilisasi berkala | [`internal/chord/`](internal/chord/node.go), [`internal/naming/`](internal/naming/naming.go) |
| **Replikasi `R = 2`** | Primary (`succ(k)`) menulis sinkron ke Backup; jika Primary mati, pembacaan otomatis beralih ke Backup | [`internal/chord/node.go`](internal/chord/node.go) |
| **Cache Berlapis & Lease** | L1 Edge (Gateway) + L2 Block Cache (Worker, lease 10 dtk, callback invalidasi dari `model:current`) | [`internal/cache/`](internal/cache/cache.go) |
| **Toleransi Kegagalan & Bully** | Crash worker saat `train` di-retry ke worker hidup; Master mati memicu *Bully Election* sementara jalur baca tetap hidup | [`internal/worker/`](internal/worker/worker.go), [`internal/gateway/`](internal/gateway/gateway.go) |

---

## Tim Pengembang & Pembagian Pilar ([PRD §1.6](docs/PRD.md))

| No | Anggota | NIM | Pilar & Cakupan Tanggung Jawab | Peninjau PR |
| :---: | :--- | :---: | :--- | :--- |
| 1 | **Rafli Khiyanuran Bazhari** | `240411100001` | **RPC, Jaringan, & Sinkronisasi Jam:** IDL Protobuf, interceptor RPC (Lamport/Vector clock, seq, duplicate filtering, CRC32C), RTT & clock offset Heartbeat, CLI, CI, build lintas OS, benchmark | Zakaria |
| 2 | **Muhammad Fajar Nugroho** | `240411100103` | **MPI, MapReduce, & Job `train`:** Pustaka MPI Go (`Isend`/`Irecv`/`Wait`, `Bcast`, `Scatter`, `Alltoall`, `Gather`, `Reduce`), Tahap A MapReduce, Tahap B Ring All-Pairs, runtime worker | Rafli |
| 3 | **Zakaria Mujur Prasetyo** | `240411100144` | **Chord DHT, Replikasi, Cache, & Web UI (`fe/`):** Overlay Chord 32-bit (`succ(k)`, Finger Table, stabilisasi), replikasi primary-backup (`R=2`), L2 Block Cache (LRU Stack Property, lease 10 dtk, callback invalidasi, check-on-use), klien DHT, penyimpanan 2PC, integrasi Web UI | Irma |
| 4 | **Irma Annisatul Jannah** | `240411100014` | **Master, Gateway, & Koordinasi:** Antrean FIFO, mutual exclusion, seleksi atribut & retry, Bully election, REST `/api/v1` (`problem+json`, `304`), L1 Edge Cache, penyajian rekomendasi | Fajar |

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
| [`internal/master/`](internal/master/master.go), [`internal/worker/`](internal/worker/worker.go), [`internal/gateway/`](internal/gateway/gateway.go) | Master FIFO/mutex, runtime Worker + Bully Election, REST API `/api/v1`, penyaji Web UI |
| [`fe/`](fe) & [`contracts/API-CONTRACT.md`](contracts/API-CONTRACT.md) | Web UI statis (`HTML/CSS/JS` murni + `fe/embed.go` + mode Simulator/Live) & kontrak REST JSON |
| [`docs/PENJELASAN.md`](docs/PENJELASAN.md) & [`docs/PRD.md`](docs/PRD.md) | Penjelasan santai untuk presentasi & *Product Requirements Document* v1.0 |
| [`docs/ADR.md`](docs/ADR.md), [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md), [`docs/VERIFICATION.md`](docs/VERIFICATION.md) | Catatan keputusan arsitektur (ADR), panduan 4 laptop LAN/firewall, matriks bukti FR/NFR |
| [`docs/WORKFLOW.md`](docs/WORKFLOW.md), [`docs/BACKEND-WORKFLOW.md`](docs/BACKEND-WORKFLOW.md), [`docs/FE-GUIDE.md`](docs/FE-GUIDE.md) | Alur kerja tim & panduan teknis FE/BE |

---

## Menjalankan & Menguji

```powershell
# 1. Jalankan seluruh sistem dalam 1 proses (Mode Lokal)
go run ./cmd/cocok local --http :8080 --workers 4
# Lalu buka http://localhost:8080 (otomatis mendeteksi server Go Live API)

# 2. Jalankan seluruh unit & integration test
go test -v ./...

# 3. Jalankan benchmark latensi (NFR-01) & speedup P=4 vs P=1 (NFR-03)
go run ./cmd/cocok bench --users 20000 --items 4000 --k 20 --requests 200

# 4. Build biner tunggal statis Windows PowerShell (tanpa CGO)
$env:CGO_ENABLED = "0"
go build -o bin/cocok.exe ./cmd/cocok
```

Untuk menjalankan di **4 laptop pada satu LAN**, lihat panduan lengkap di [`docs/DEPLOYMENT.md`](docs/DEPLOYMENT.md). Untuk mencoba Web UI tanpa menjalankan Go, buka [`fe/index.html`](fe/index.html) langsung (otomatis masuk ke mode **Simulator**).
