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
    UI["Web UI Statis (fe/)<br/>HTML · CSS · Vanilla JS"] -->|REST /api/v1| GW["Gateway HTTP + L1 Edge Cache<br/>(LRU TTL 5s/300s · ETag 304)"]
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
| [`docs/PENJELASAN.md`](docs/PENJELASAN.md) | Penjelasan santai konsep, analogi komponen, dan alur kerja COCOK untuk presentasi |
| [`docs/PRD.md`](docs/PRD.md) | *Product Requirements Document* v1.0 (FR-01 s.d. FR-14, NFR-01 s.d. NFR-04, cakupan, matriks materi kuliah, skenario demo) |
| [`docs/WORKFLOW.md`](docs/WORKFLOW.md) | Alur kerja kolaborasi tim, diagram alur sistem end-to-end, workflow 3 panel UI, dan 8 skenario demo |
| [`docs/BACKEND-WORKFLOW.md`](docs/BACKEND-WORKFLOW.md) | Panduan arsitektur & implementasi paket Go backend (`cmd/`, `proto/`, `internal/*`), interceptor RPC, MPI, Chord, Master/Gateway, dan CI |
| [`docs/FE-GUIDE.md`](docs/FE-GUIDE.md) | Cara menjalankan preview frontend dan menyematkannya ke biner Go |
| [`contracts/API-CONTRACT.md`](contracts/API-CONTRACT.md) | Kontrak payload JSON REST `/api/v1/*` dan error RFC 9457 (`application/problem+json`) antara FE dan BE |
| [`fe/`](fe) | Kode frontend statis murni (`index.html`, `styles.css`, `app.js`, `api.js`, `mock.js`, `embed.go`) |

---

## Status Progres Repositori

| Komponen | Status | Keterangan |
| :--- | :---: | :--- |
| Dokumentasi PRD, Penjelasan, & Workflow (`docs/`) | Selesai | Acuan desain, arsitektur, alur FE, dan blueprint paket backend Go tersedia |
| Kontrak REST JSON (`contracts/API-CONTRACT.md`) | Selesai | Siap dipakai bersama sebagai kontrak antara Gateway Go dan Web UI |
| Antarmuka Web Statis (`fe/`) | Siap | HTML/CSS/JS murni tanpa framework/build/CDN + Simulator offline + stub `fe/embed.go` |
| Backend Go (`cmd/`, `proto/`, `internal/*`) | Belum dimulai | Siap diimplementasikan per fase mengacu pada [`docs/BACKEND-WORKFLOW.md`](docs/BACKEND-WORKFLOW.md) |

---

## Menjalankan Frontend (`fe/`)

Frontend dibangun menggunakan **HTML, CSS, dan JavaScript murni** (tanpa framework, tanpa langkah build, dan tanpa CDN) agar memenuhi [PRD §9 & §10](docs/PRD.md) serta dapat langsung di-embed ke dalam satu biner Go.

1. **Preview langsung tanpa server Go**:
   - Buka [`fe/index.html`](fe/index.html) langsung di browser, **atau** jalankan server statis lokal dari folder `fe/`:
     ```powershell
     cd fe
     python -m http.server 8080
     ```
   - Mode bawaan adalah **Simulator**, sehingga seluruh fitur **Recommend** (`chord` → `edge` → `lease`, cold-start `u-999`), **Train** (MapReduce, Ring All-Pairs, 2PC, `ETag`/`304`, log Lamport, injeksi crash), dan **Cluster** (cincin Chord `R=2`, kill worker, Bully election) dapat langsung diuji interaktif.
2. **Menghubungkan ke Gateway Go (`Live API`)**:
   - Klik tombol **Live API** pada topbar, lalu atur URL Gateway (mis. `http://192.168.1.10:8080`) lewat ikon pengaturan jika tidak disajikan dari origin yang sama.
3. **Menyematkan ke Biner Go**:
   - Import package `fe` dari [`fe/embed.go`](fe/embed.go) dan layani `fe.Assets` pada rute `GET /`.
