# Workflow Proyek & Alur Kerja Frontend — COCOK

Dokumen ini merangkum alur kerja pengembangan tim, alur eksekusi sistem terdistribusi, alur interaksi Antarmuka Web (Frontend) terhadap REST API `/api/v1`, serta alur demo berdasarkan [PRD.md](./PRD.md) dan [PENJELASAN.md](./PENJELASAN.md).

---

## 1. Workflow Pengembangan Tim & Repositori

Target repositori: `https://github.com/RafliKhiyanuranB/COCOK.git`

### 1.1 Prinsip Urutan Kerja (Contract-First)
Sesuai [PRD.md §1.6](./PRD.md#L67-L77), antarmuka antar-bidang disepakati terlebih dahulu sebelum implementasi paralel:

1. **Tahap 0 — Kontrak & Fondasi Repo**
   - Inisialisasi modul Go (`cocok`) dan struktur paket (`cmd/`, `proto/`, `gen/`, `internal/`, `fe/`).
   - Kunci kontrak **IDL Protobuf** (layanan RPC internal: Gateway ↔ Master ↔ Worker/Chord) dan **Kontrak REST JSON** (`/api/v1/*` + error `application/problem+json`).
   - Setup CI dasar (build lintas OS, `go test -race`, linter, generator protobuf tanpa diff).
2. **Tahap 1 — Implementasi Paralel per Code Owner (Fase 1: Fondasi)**
   - **Rafli**: Protobuf, interceptor RPC (Lamport/vector clock, nomor urut, checksum CRC32C), *at-most-once* / *at-least-once*, CLI, CI. *(Reviewer: Zakaria)*
   - **Fajar**: Pustaka MPI Go (`Isend`/`Irecv`/`Wait`, kolektif `Bcast`, `Scatter`, `Alltoall`, `Gather`, `Reduce`), job `train` ring all-pairs. *(Reviewer: Rafli)*
   - **Zakaria**: Chord DHT 32-bit (`succ(k)`, finger table, stabilisasi), klien DHT, penyimpanan model berversi. *(Reviewer: Irma)*
   - **Irma**: Master scheduler (FIFO, seleksi atribut, retry maks 3 attempt), Gateway REST `/api/v1`, penyajian rekomendasi, **Web UI statis** tersemat di biner. *(Reviewer: Fajar)*
3. **Tahap 2 — Pelengkap & Ketahanan (Fase 2)**
   - **Zakaria**: L2 Block Cache (LRU, lease 10 dtk, callback, check-on-use) + Replikasi primary-backup `R=2`.
   - **Irma**: L1 Edge Cache di Gateway (LRU, TTL 5 dtk rekomendasi / 300 dtk job terminal, `ETag`/`304`).
   - **Fajar**: Tahap A MapReduce (`Alltoall` shuffle) + benchmark speedup.
   - **Rafli**: Sinkronisasi jam fisik (offset & RTT dari 4 timestamp Heartbeat), jam Lamport/vector di log, mode injeksi kegagalan.
4. **Tahap 3 — Pendalaman & Garis Potong (Fase 3)**
   - **Publikasi Dua Fase (FR-14)**: Prepare (tulis kunci berversi + `Reduce(Min)` vote) → Commit (`model:current`) / Abort.
   - **Bully Election (FR-12)**: Deteksi 3 heartbeat master gagal → acting master ber-ID tertinggi.
   - **Pengayaan Web UI (Opsional)**: Panel Recommend bergaya beranda layanan streaming (*"Rekomendasi untuk kamu"*, *"Karena kamu menyukai X"*, *"Sedang populer"*).
   - **Urutan garis potong bila waktu mepet** ([PRD.md §11.1](./PRD.md#L290-L300)): lepas `FR-12` → `FR-14` → `FR-10` → `FR-11`.

### 1.2 Alur Pull Request (PR)
```
Contract disepakati → Branch fitur per anggota → Unit test + (-race) hijau → PR Review oleh Reviewer pasangan → Merge ke main → Uji E2E 4-node / local
```

---

## 2. Workflow Sistem End-to-End

### 2.1 Gambaran Alur Dua Jalur (Write Path & Read Path)

```mermaid
flowchart TB
    subgraph FE ["Web UI Statis (GET /) — Tanpa Build / Tanpa CDN"]
        UI_C[Panel Cluster]
        UI_T[Panel Train]
        UI_R[Panel Recommend]
    end

    subgraph GW ["Lapisan Akses: Gateway HTTP (:HTTP)"]
        REST[REST Router /api/v1 + problem+json]
        L1[(L1 Edge Cache: LRU + ETag/304)]
    end

    subgraph CTRL ["Lapisan Kontrol: Master"]
        Q[Antrean FIFO & Mutual Exclusion]
        SCHED[Attribute Scheduler & Heartbeat Monitor]
    end

    subgraph COMP ["Lapisan Komputasi & Data: Worker 1..N (P2P)"]
        MPI[MPI Runtime: MapReduce + Ring All-Pairs]
        L2[(L2 Block Cache: LRU + Lease 10s + Callback)]
        CHORD[(Chord DHT Ring 32-bit, Replikasi R=2)]
    end

    UI_C -->|GET /api/v1/cluster| REST
    UI_T -->|POST/GET/DELETE /api/v1/jobs| REST
    UI_R -->|GET /api/v1/users/id/recommendations| REST

    REST --> L1
    L1 -->|Hit| REST
    L1 -->|Miss: Submit/Cancel/Cluster| CTRL
    L1 -->|Miss: Recommend| L2

    SCHED -->|gRPC StartTask| MPI
    MPI -->|Prepare & Commit| CHORD
    CHORD -.->|Callback Invalidasi model:current| L2
    L2 -->|Miss| CHORD
```

### 2.2 Alur Job `train` (Offline Path + Fault Tolerance)

```mermaid
sequenceDiagram
    autonumber
    actor User as Web UI / Klien
    participant GW as Gateway (REST + L1)
    participant M as Master (FIFO + Mutex)
    participant W as Worker Rank 0..P-1 (MPI)
    participant DHT as Chord DHT (R=2)

    User->>GW: POST /api/v1/jobs (parameter train)
    GW->>M: RPC SubmitJob [at-most-once: client_id + seq + CRC32C]
    M-->>GW: job_id (PENDING)
    GW-->>User: 202 Accepted + Location: /api/v1/jobs/{job_id}

    M->>M: Kunci mutex train & pilih worker sesuai requirements
    M->>W: StartTask (communicator terisolasi per job+attempt)

    Note over W: Tahap A (MapReduce): Bcast, Scatter, Map, Alltoall, Reduce
    Note over W: Tahap B (Ring All-Pairs): P-1 putaran Isend/Irecv/Wait
    Note over W: Gather populer & Reduce(Sum) penghitung

    W->>DHT: Fase Prepare: tulis m:<versi>:u:*, m:<versi>:i:*, m:<versi>:popular
    W->>W: Rank 0 kumpulkan suara via Reduce(Min)
    alt Semua suara YA
        W->>DHT: Fase Commit: tulis model:current
        DHT-->>W: Callback invalidasi pemegang lease
        W-->>M: SUCCEEDED
    else Worker crash / suara TIDAK / timeout
        Note over W,DHT: Abort versi bertahap (model lama tetap utuh)
        M->>M: Jadwalkan ulang di worker hidup (maks 3 attempt)
    end

    loop Polling Status di Panel Train
        User->>GW: GET /api/v1/jobs/{job_id} (If-None-Match: ETag)
        GW-->>User: 304 Not Modified / 200 OK (status, attempt, rank, hasil)
    end
```

### 2.3 Alur Penyajian Rekomendasi (Online Path)

```mermaid
flowchart LR
    Req([GET /api/v1/users/id/recommendations?limit=10]) --> L1{L1 Edge Cache<br/>TTL 5s?}
    L1 -->|Hit| RespE["200 OK<br/>source: 'edge'"]
    L1 -->|Miss| L2{L2 Block Cache<br/>Lease 10s valid?}
    L2 -->|Hit| Agg[Agregasi Skor & Filter Item Ternilai]
    L2 -->|Miss| Chord[Lookup Chord O log N<br/>model:current + profil + top-K tetangga]
    Chord -->|User punya riwayat| Agg
    Chord -->|User baru / Cold-start| Pop[Ambil m:versi:popular]
    Agg --> SaveL1[Simpan ke L1 Edge Cache]
    Pop --> SaveL1
    SaveL1 --> RespLC["200 OK<br/>source: 'lease' atau 'chord' + latency_ms"]
```

---

## 3. Workflow Frontend (Web UI) & Integrasi REST

Mengacu pada [PRD.md §4 & §9](./PRD.md#L144-L155):
- **Arsitektur FE**: Single-page statis (HTML, CSS, JS murni tanpa framework, tanpa build step, tanpa CDN), disematkan ke dalam biner Go dan dilayani Gateway di `GET /`.
- **Satu pintu**: Seluruh aksi UI hanya memanggil REST `/api/v1/*` dan `/healthz`.
- **Penanganan Error**: Semua error API mengikuti RFC 9457 (`application/problem+json`) dan ditampilkan jelas di UI (status, judul, detail, tanpa crash silent).

### 3.1 Alur Panel 1 — **Cluster**
1. **Load & Auto-Refresh**:
   - UI memanggil `GET /api/v1/cluster` (opsional `GET /healthz` untuk indikator liveness Gateway).
   - Menampilkan status topologi: peran **Master / Acting Master** (terlihat saat Bully Election aktif), ukuran **Ring Chord**, ringkasan **Model Aktif** (`model:current`: versi, waktu commit, jumlah item/user, jumlah worker).
2. **Tabel / Kartu Worker**:
   - Menampilkan daftar worker: `id`, status (`alive` / `dead`), atribut (`cpu_cores`, `memory_gb`, `os`, `arch`, custom tag), **RTT (ms)**, dan **Clock Offset (ms)** hasil Heartbeat 4-timestamp.
   - Indikator visual jelas ketika ada worker mati (heartbeat terlewat) atau pergantian acting master.

### 3.2 Alur Panel 2 — **Train**
1. **Submit Job (`POST /api/v1/jobs`)**:
   - Pengguna mengisi parameter pelatihan: sumber data (generator sintetis + `seed`, jumlah user/item atau dataset lokal), nilai `K` tetangga, `max_workers`, `requirements` atribut (mis. `os=linux`, `memory_gb>=8`), dan opsi `throttle` (untuk perlambat demo agar progres terlihat).
   - Gateway mengembalikan `202 Accepted` + header `Location` dan `job_id`.
2. **Pemantauan Progres (`GET /api/v1/jobs/{job_id}`)**:
   - UI melakukan polling dengan header **`If-None-Match`** (ETag) / **`If-Modified-Since`**.
   - Jika server membalas `304 Not Modified`, UI mempertahankan state saat ini tanpa re-render berat.
   - Jika `200 OK`, tampilkan state machine:
     - `PENDING` (menunggu mutex/antrean FIFO)
     - `RUNNING` (tampilkan `attempt` ke-berapa dari maks 3, progres per `rank`)
     - `SUCCEEDED` (tampilkan durasi, metrik penghitung dari `Reduce`, ringkasan model baru)
     - `FAILED` / `CANCELLED` (tampilkan alasan error `problem+json`)
3. **Pembatalan / Hapus (`DELETE /api/v1/jobs/{job_id}`)**:
   - Saat `PENDING` atau `RUNNING`: tombol **Cancel Job** mengirim `DELETE` dan membatalkan eksekusi.
   - Saat terminal (`SUCCEEDED`/`FAILED`/`CANCELLED`): tombol **Delete Record** menghapus rekaman & mengevakuasi edge cache.

### 3.3 Alur Panel 3 — **Recommend**
1. **Permintaan Rekomendasi (`GET /api/v1/users/{user_id}/recommendations?limit=...`)**:
   - Pengguna memasukkan `user_id` (atau memilih preset user dari skenario demo / user baru untuk cold-start) dan `limit` (default `10`, maks `50`).
   - UI mengukur / menampilkan **latensi respons** serta badge **sumber cache** (`edge`, `lease`, atau `chord`) agar efek caching L1/L2 dan invalidasi callback setelah `train` langsung terlihat saat demo.
2. **Tampilan Hasil**:
   - **Wajib (Fase 1)**: Daftar item rekomendasi lengkap dengan `item_id`, judul/kategori, skor, alasan rekomendasi (mis. mirip item yang disukai atau fallback populer untuk cold-start).
   - **Pengayaan Opsional (Fase 3)**: Tampilan ala beranda layanan streaming dengan baris:
     - *"Rekomendasi untuk kamu"*
     - *"Karena kamu menyukai X"*
     - *"Sedang populer"*
     (kartu judul tanpa pemutaran video).

---

## 4. Workflow Skenario Demo & Verifikasi (4 Laptop / Mode `local`)

Selaras dengan [PRD.md §12](./PRD.md#L302-L313):
1. **Cluster Online**: Jalankan 1 Master+Gateway+Worker dan 3 Worker di LAN (atau `cocok local`). Verifikasi Panel Cluster menampilkan 4 worker, atribut, RTT, dan offset jam.
2. **Parallel Speedup & Lamport**: Jalankan `train` dengan `P=1` lalu `P=4` dari Panel Train; catat perbandingan waktu & cek log urutan Lamport.
3. **Cache Hit/Miss Journey**: Request `user_id` yang sama 2× di Panel Recommend → request #1 menampilkan sumber `chord`, request #2 menampilkan `edge` atau `lease` dengan latensi turun drastis (< 100 ms p95).
4. **Model Commit & Callback Invalidation**: Jalankan `train` ulang dengan `seed` berbeda → `model:current` berpindah → callback menginvalidasi cache → request user yang sama menampilkan hasil baru.
5. **Worker Crash Recovery**: Matikan 1 worker saat `train` berjalan → attempt gagal, dijadwalkan ulang otomatis, job tetap `SUCCEEDED`; baca rekomendasi tetap normal via replika `R=2`.
6. **2PC Abort (Fase 3)**: Injeksi kegagalan di antara *prepare* dan *commit* → publikasi dibatalkan, UI Recommend tetap konsisten melihat model lama.
7. **At-Most-Once RPC**: Aktifkan injeksi kegagalan balasan `SubmitJob` → di Panel Train hanya tercipta tepat 1 job.
8. **Master Crash & Bully Election**: Matikan Master → jalur Recommend di UI tetap melayani baca; jika FR-12 aktif, acting master terpilih dan submit job baru pulih.

---

## 5. Kontrak API yang Perlu Dikunci Sebelum Integrasi FE ↔ BE

Karena repositori `COCOK.git` saat ini masih kosong dan `PRD.md` baru mendefinisikan endpoint tanpa skema field JSON rinci, beberapa detail berikut perlu disepakati antara pemilik Gateway/Master (Irma), pemilik Chord/Cache (Zakaria), dan pemilik Job/MPI (Fajar):
- Bentuk payload JSON `POST /api/v1/jobs` (nama field dataset/seed, `k`, `max_workers`, `requirements`, `throttle_ms`).
- Bentuk payload JSON `GET /api/v1/jobs/{job_id}` (struktur `status`, `attempt`, `ranks[]`, `metrics`, `result`, `error`).
- Bentuk payload JSON `GET /api/v1/users/{user_id}/recommendations` (field `source` = `"edge" | "lease" | "chord"`, `latency_ms`, `model_version`, `cold_start`, daftar `items[]` / kelompok baris streaming).
- Bentuk payload JSON `GET /api/v1/cluster` (field `master`, `ring_size`, `workers[]`, `active_model`).
