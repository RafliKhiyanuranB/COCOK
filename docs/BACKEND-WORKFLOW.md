# Workflow Arsitektur & Implementasi Backend — COCOK

Dokumen ini menjadi panduan kerja teknis implementasi **Backend Go** untuk proyek **COCOK** (*Distributed Recommendation Engine*) berdasarkan [PRD.md](./PRD.md), [PENJELASAN.md](./PENJELASAN.md), [WORKFLOW.md](./WORKFLOW.md), [FE-GUIDE.md](./FE-GUIDE.md), dan [API-CONTRACT.md](../contracts/API-CONTRACT.md).

---

## 1. Prinsip Teknis & Struktur Paket Backend Go

Mengacu pada [PRD.md §1.6, §2.5, & §10](./PRD.md):
- **Single Binary tanpa CGO (`CGO_ENABLED=0`)**: satu biner `cocok` lintas OS (`linux/amd64`, `linux/arm64`, `darwin/amd64`, `darwin/arm64`, `windows/amd64`) dengan 5 subcommand: `master`, `worker`, `gateway`, `local`, dan `bench`.
- **Tanpa database pusat, tanpa message broker, tanpa Docker/K8s, tanpa OpenMPI eksternal**: seluruh state berada di memori & cincin Chord DHT.
- **UI tersemat (*embedded*)**: Gateway melayani [fe/embed.go](../fe/embed.go) (`fe.Assets`) langsung di `GET /`.

### Rancangan Struktur Direktori Target di Repositori `COCOK.git`

```text
COCOK/
├── cmd/
│   └── cocok/                  # Entrypoint CLI (subcommand: master, worker, gateway, local, bench)
├── proto/
│   └── cocok/v1/               # Kontrak IDL Protobuf (MasterService, WorkerService, ChordService)
├── gen/
│   └── cocok/v1/               # Kode stub gRPC hasil `buf generate` (di-commit, nol diff saat ulang)
├── internal/
│   ├── wire/                   # Encoding little-endian eksplisit & CRC32C end-to-end
│   ├── sync/                   # Jam Lamport, Vector Clock, & estimator Cristian/NTP
│   ├── naming/                 # Penamaan terstruktur, hash 32-bit Chord, & matcher atribut
│   ├── rpc/                    # Interceptor chain (Lamport/Vector clock, seq, dedup, CRC32C, retry)
│   ├── mpi/                    # Pustaka message passing Go (Isend/Irecv/Wait & 6 kolektif)
│   ├── job/                    # Dataset sintetis/MovieLens, Tahap A MapReduce, Tahap B Ring All-Pairs, & 2PC
│   ├── chord/                  # Chord DHT 32-bit, finger table, stabilisasi, replikasi R=2, L2 client
│   ├── cache/                  # L1 Edge Cache & L2 Block Cache (LRU Stack Property, lease, callback)
│   ├── master/                 # Scheduler FIFO, seleksi atribut, mutex, & pemantau heartbeat
│   ├── worker/                 # Runtime node worker, registrasi, task runner, & Bully election
│   ├── web/                    # Wrapper kompatibilitas penyaji fe.Handler()
│   └── gateway/                # HTTP REST /api/v1/*, problem+json, ETag/304, penyaji fe.Handler()
├── fe/                         # Frontend statis murni + embed.go (disajikan Gateway di GET /)
├── contracts/                  # Spesifikasi API REST (API-CONTRACT.md)
└── docs/                       # Dokumentasi desain, PRD, workflow, deployment, verifikasi, & ADR
```

### Pembagian Code Owner & Reviewer ([PRD.md §1.6](./PRD.md#L71-L76))

| Anggota | Paket / Domain Tanggung Jawab | Fokus Implementasi | Peninjau (PR) |
| :--- | :--- | :--- | :--- |
| **Rafli** | `proto/`, `internal/wire/`, `internal/sync/`, `internal/naming/`, `internal/rpc/`, `cmd/cocok/` | Protobuf, interceptor RPC, clock offset & RTT, wire encoding, CLI, CI, `bench` | Zakaria |
| **Fajar** | `internal/mpi/`, `internal/job/`, `internal/worker/` | Transport `Isend/Irecv`, kolektif, MapReduce + `Alltoall`, Ring All-Pairs CF, runtime worker | Rafli |
| **Zakaria** | `internal/chord/`, `internal/cache/`, `fe/` | Chord DHT 32-bit, replikasi `R=2`, L2 Block Cache (lease/callback), sisi store 2PC, Web UI terintegrasi | Irma |
| **Irma** | `internal/master/`, `internal/gateway/`, `internal/web/` | Scheduler, mutex, Bully election, REST `/api/v1`, L1 Edge Cache, penyajian rekomendasi | Fajar |

---

## 2. Alur Kerja Antar-Lapisan (Layering & Dependency Rules)

```mermaid
flowchart TD
    G["Lapisan Akses: internal/gateway<br/>(REST /api/v1, L1 Edge Cache, fe.Handler, problem+json)"] -->|gRPC / Unary RPC| M["Lapisan Kontrol: internal/master<br/>(FIFO Queue, Mutex, Attribute Scheduler, Heartbeat)"]
    M -->|gRPC StartTask| W["Lapisan Komputasi: internal/worker + job + mpi<br/>(Communicator terisolasi, MapReduce, Ring All-Pairs)"]
    W -->|ChordClient + L2 Lease| C["Lapisan Data P2P: internal/chord + cache<br/>(Overlay 32-bit, Primary-Backup R=2, 2PC Store)"]
    G -->|Jalur Baca Online: GetRecommendations| C

    style G fill:#12161c,stroke:#10b981,color:#f4f4f5
    style M fill:#12161c,stroke:#0ea5e9,color:#f4f4f5
    style W fill:#12161c,stroke:#f59e0b,color:#f4f4f5
    style C fill:#12161c,stroke:#a1a1aa,color:#f4f4f5
```

Aturan batas lapisan:
1. Handler REST (`internal/gateway`) tidak boleh berisi logika bisnis training atau manipulasi pointer DHT; ia hanya memvalidasi input, memeriksa L1 Edge Cache, menerjemahkan error menjadi `application/problem+json` (RFC 9457), dan memanggil stub RPC atau klien DHT.
2. Komputasi (`internal/train` & `internal/mpi`) bergantung pada interface transport MPI (`InProcessTransport` untuk unit test & `cocok local`; `GRPCTransport` untuk 4 laptop di LAN) sesuai prinsip *Dependency Inversion*.
3. Master **tidak berada di jalur baca rekomendasi**: jika Master mati, `gateway` tetap dapat membaca `model:current`, profil user, dan tetangga item langsung dari L2 Block Cache / cincin Chord DHT.

---

## 3. Workflow Lapisan RPC, Sinkronisasi & Wire Format (Rafli)

### 3.1 Rantai Interceptor (*Chain of Responsibility*)
Setiap panggilan RPC unary antar node melewati urutan interceptor berikut:
1. **Sisi Klien**:
   - Terapkan `context.WithTimeout` (deadline per RPC).
   - Naikkan **Lamport clock** lokal dan gabungkan entri **Vector Clock**, sisipkan ke metadata gRPC bersama `client_id`, `seq_num`, dan opsional shared token.
   - Hitung checksum **CRC32C** atas payload biner/protobuf (termasuk array numerik little-endian IEEE 754 / two's complement).
   - Jalankan kebijakan retry (backoff eksponensial) jika terjadi timeout/omission atau checksum mismatch.
2. **Sisi Server**:
   - Verifikasi **CRC32C** dan token opsional; tolak bila rusak/tidak sah.
   - Perbarui **Lamport clock** (`max(local, incoming) + 1`) dan gabungkan **Vector Clock**, catat ke log terstruktur (`log/slog`) dengan `job_id`.
   - Untuk metode **at-most-once**, cek tabel deduplikasi `(client_id, seq_num)` yang dibatasi TTL & kapasitas maksimum; bila sudah ada, putar ulang balasan tersimpan tanpa mengeksekusi handler ulang.

### 3.2 Tabel Klasifikasi Semantik RPC ([PRD.md §5.4](./PRD.md#L179-L185))

| Kategori | Semantik | Retransmisi | Duplicate Filtering | Metode Target |
| :--- | :--- | :---: | :---: | :--- |
| Mengubah State | **At-Most-Once** | Ya | Ya | `SubmitJob`, `DeleteJob`, `StartTask` |
| Idempoten | **At-Least-Once** | Ya | Tidak | `GetJob`, `GetBlocks`, `FindSuccessor`, `Heartbeat`, replikasi Chord |

### 3.3 Workflow Heartbeat, Sinkronisasi Jam Fisik & Injeksi Kegagalan
- Setiap **2 detik**, Worker mengirim `Heartbeat` membawa `t1` (kirim worker). Master mencatat `t2` (terima), membalas dengan daftar peer terbaru (*Copy/Restore*) serta `t3` (kirim master), dan Worker mencatat `t4` (terima).
- Master/Worker menghitung **RTT** = `(t4 - t1) - (t3 - t2)` dan **Clock Offset** (Cristian/NTP) untuk ditampilkan di `/api/v1/cluster`.
- Jika **3 heartbeat terlewat**, Master menandai Worker sebagai `dead` dan memicu rescheduling attempt job aktif.
- Mode **injeksi kegagalan** (`drop-reply`, `delay-ms`, `corrupt-crc`) disediakan di interceptor untuk menguji Demo #6 dan #7.

---

## 4. Workflow Pustaka MPI, MapReduce & Job `train` (Fajar)

### 4.1 Siklus Eksekusi Communicator & Rank
1. Setiap `(job_id, attempt)` mendapat `Communicator` terisolasi dengan rank `0 .. P-1` agar pesan attempt yang gagal tidak bocor ke attempt ulang.
2. Seluruh kolektif (`Bcast`, `Scatter`, `Alltoall`, `Gather`, `Reduce`, `Barrier`) wajib dibangun di atas primitif non-blocking `Isend`, `Irecv`, dan `Wait` (PRD §6).

### 4.2 Alur Tahap A, Tahap B, & Verifikasi Deterministik

```mermaid
sequenceDiagram
    autonumber
    participant R0 as Rank 0 (Koordinator MPI)
    participant RP as Rank 1..P-1
    participant DHT as Chord DHT Client

    Note over R0,RP: Tahap A — MapReduce
    R0->>RP: Bcast(hiperparameter K, seed, model_version)
    R0->>RP: Scatter(potongan data rating)
    Note over R0,RP: Map -> (key=item|user, val)
    R0<-->RP: Alltoall(shuffle partisi hash key % P via Isend/Irecv)
    Note over R0,RP: Reduce -> susun vektor item, profil user, popularitas

    Note over R0,RP: Tahap B — Ring All-Pairs (P-1 putaran)
    loop putaran = 1 .. P-1
        R0->>RP: Isend blok lokal ke (rank+1)%P & Irecv dari (rank-1+P)%P
        Note over R0,RP: Hitung cosine similarity blok lokal vs blok singgah, lalu Wait
    end

    Note over R0,RP: Agregasi & Publikasi Dua Fase (2PC)
    RP->>R0: Gather(kandidat populer) & Reduce(Sum: pairs, co-rater, ratings)
    R0->>DHT: Prepare: tulis m:<versi>:u:*, m:<versi>:i:*, m:<versi>:popular
    RP->>R0: Reduce(Min: suara commit YA=1 / TIDAK=0)
    alt Semua suara == 1
        R0->>DHT: Commit: tulis model:current (picu callback invalidasi)
    else Ada suara 0 atau crash/timeout
        Note over R0,DHT: Abort versi bertahap; model lama tetap utuh
    end
```

Syarat verifikasi wajib:
- Daftar top-K tetangga hasil paralel (`P = 1..4`) **harus identik** dengan fungsi sekuensial pembanding (urutan seri deterministik, toleransi skor `1e-9`).
- Uji kualitas data sintetis berkelompok: minimal **70% item top-10** berasal dari kelompok selera target.
- Uji **word-count** berjalan di atas kerangka MapReduce yang sama (FR-10).

---

## 5. Workflow Chord DHT, Replikasi & Cache L2 (Zakaria)

### 5.1 Overlay Chord & Penamaan Datar
- Kunci dan node di-hash dengan **SHA-1 dipotong 4 byte pertama** (`uint32` 32-bit), dengan jumlah bit `m` dapat dikonfigurasi agar contoh buku teks `m = 4` dapat diuji otomatis (FR-05).
- Pemetaan kunci `k` ke `succ(k)` menggunakan Finger Table `FT_p[i] = succ(p + 2^(i-1))` dengan kompleksitas $O(\log N)$.
- Goroutine periodik menjalankan `stabilize`, `fix_fingers`, dan `check_predecessor`, serta memelihara **successor list** untuk menangani node join, leave, dan crash.

### 5.2 Replikasi Primary-Backup (`R = 2`) & Kunci Data
- **Penempatan**: Primary kunci `k` adalah `succ(k)`; backup adalah successor hidup pertamanya.
- **Alur Tulis (Sinkron)**: Klien menulis ke Primary → Primary meneruskan ke Backup → Primary membalas ACK hanya setelah Backup mengonfirmasi.
- **Alur Baca & Pemulihan**: Pembacaan dilayani Primary; jika Primary tidak terjangkau, klien langsung beralih membaca ke Backup. Saat node bergabung/keluar/crash, proses stabilisasi menyalin ulang kunci sehingga jumlah replika kembali `R = 2`.
- **Kunci Data**:
  - `model:current` (catatan commit aktif — satu-satunya kunci yang ditimpa)
  - `m:<versi>:u:<user_id>` (daftar rating user pada versi tsb, *immutable*)
  - `m:<versi>:i:<item_id>` (judul, kategori, top-K tetangga & skor, *immutable*)
  - `m:<versi>:popular` (daftar item populer untuk cold-start, *immutable*)
  - `job:<job_id>:result` (ringkasan hasil job)

### 5.3 L2 Block Cache (Lease, Callback, Check-on-Use) & 2PC
- **L2 Block Cache**: Kebijakan penggantian **LRU** (harus lulus uji *Stack Property*), dengan **read lease 10 detik** memakai jam monotonik lokal yang dikurangi margin offset jam terbesar yang teramati.
- **Invalidasi**: Ketika `model:current` diperbarui pada fase Commit 2PC, node pemilik `model:current` mengirim **callback invalidasi** ke seluruh pemegang lease aktif; jika lease habis, klien melakukan **check-on-use** berbasis nomor versi (menjamin *monotonic reads*).
- **Pemulihan 2PC**: Keputusan commit disimpan di kunci yang direplikasi, sehingga jika koordinator (`rank 0`) atau partisipan pulih setelah crash di antara *prepare* dan *commit*, status akhir dapat ditanyakan tanpa terblokir selamanya.

---

## 6. Workflow Master, Gateway REST, Cache L1 & Election (Irma)

### 6.1 Master Scheduler, Mutual Exclusion & Bully Election
- **Mutual Exclusion**: Hanya **1 job `train`** berstatus `RUNNING` pada satu waktu; job tambahan menunggu di antrean FIFO. Kunci dilepas saat job terminal atau saat timeout habis.
- **Seleksi Worker**: Mencocokkan predikat `requirements` (`memory_gb>=8`, `os=linux`, dll.) terhadap registry atribut worker.
- **Retry**: Jika salah satu rank crash, seluruh attempt dibatalkan dan job dijadwalkan ulang di worker hidup hingga **maksimum 3 attempt**.
- **Bully Election (Fase 3 / FR-12)**: Bila Worker gagal menerima/mengirim 3 heartbeat ke Master, Worker dengan ID lebih tinggi memulai pemilihan hingga worker hidup ber-ID tertinggi mengumumkan diri sebagai **Acting Master**. Worker & Gateway beralih ke alamat baru (antrean pending yang hilang dikirim ulang oleh klien).

### 6.2 Gateway REST & L1 Edge Cache
Mengikuti [API-CONTRACT.md](../contracts/API-CONTRACT.md) dan integrasi [FE-GUIDE.md](./FE-GUIDE.md):
1. **`GET /`**: menyajikan aset statis dari `fe.Assets` (`index.html`, `styles.css`, `mock.js`, `api.js`, `app.js`).
2. **L1 Edge Cache**: LRU dengan TTL **5 detik** untuk rekomendasi dan **300 detik** untuk job terminal; dibersihkan ketika `DELETE /api/v1/jobs/{id}` dipanggil atau callback invalidasi datang.
3. **Conditional GET (`304 Not Modified`)**: `GET /api/v1/jobs/{job_id}` mengembalikan header `ETag` dan `Last-Modified`, serta memeriksa `If-None-Match` dan `If-Modified-Since`.
4. **Penyajian Rekomendasi (`GET /api/v1/users/{id}/recommendations`)**:
   - Cek L1 Edge Cache (`source: "edge"`).
   - Jika miss: baca `model:current`, profil `m:<versi>:u:<id>`, dan rekaman item `m:<versi>:i:<id>` melalui L2 Block Cache (`source: "lease"`) atau Chord DHT (`source: "chord"`).
   - Agregasi skor tertimbang (similaritas × rating), **keluarkan item yang sudah dinilai**, ambil top-N (maks 50). Bila user tidak punya riwayat, kembalikan `m:<versi>:popular` (`cold_start: true`).
5. **Error Handling**: Seluruh error HTTP 4xx/5xx wajib dikembalikan dengan `Content-Type: application/problem+json` (RFC 9457).

---

## 7. Urutan Eksekusi Fase, Garis Potong & Quality Gates

### 7.1 Urutan Pengerjaan per Fase ([PRD.md §11.1](./PRD.md#L290-L300))

| Fase | Target Deliverable Backend | Syarat Selesai (*Definition of Done*) |
| :--- | :--- | :--- |
| **Fase 1 · Fondasi (Wajib)** | `proto` + RPC `at-most-once` (`FR-02`), MPI `Isend/Irecv` & kolektif (`FR-03`), `train` ring all-pairs (`FR-04`), Chord 32-bit (`FR-05`), Recommend online + cold-start (`FR-06`), Scheduler FIFO + retry 3x (`FR-07`), REST + problem+json + `304` (`FR-01`), embed `fe` (`FR-09`) | Uji E2E 4-laptop / `cocok local` hijau, `go test -race ./...` lulus, build lintas OS sukses |
| **Fase 2 · Pelengkap** | L1 Edge + L2 Block Cache dengan lease & callback (`FR-08`), Replikasi `R=2` + pemulihan crash (`FR-13`), MapReduce `Alltoall` + word-count (`FR-10`), Clock Offset + Lamport/Vector clock (`FR-11`), Benchmark `p95 < 100 ms` (`NFR-01`) & speedup $\ge 1.5\times$ (`NFR-03`) | Stack Property LRU lulus, uji crash primary lulus, `make bench` tercatat |
| **Fase 3 · Pendalaman** | Two-Phase Commit dengan abort & recovery (`FR-14`), Bully Election (`FR-12`) | Demo abort antara prepare & commit lulus; demo master mati pulih < 15 dtk |

**Garis Potong bila waktu mepet**: lepas berurutan mulai dari `FR-12` → `FR-14` → `FR-10` → `FR-11` (jika `FR-14` dilepas, `train` menulis kunci versi baru secara langsung).

### 7.2 Quality Gates CI (`NFR-04`)
Setiap PR ke branch utama wajib lolos seluruh pemeriksaan otomatis berikut:
1. `buf generate` / regenerasi protobuf tidak menghasilkan diff.
2. `go vet ./...` dan linter (`golangci-lint`) bebas warning kritikal.
3. `go test -race ./...` lulus seluruh unit test & integration test in-process.
4. Build lintas platform `CGO_ENABLED=0` untuk `linux/amd64`, `linux/arm64`, `darwin/amd64`, `darwin/arm64`, dan `windows/amd64`.
5. Pemindaian kerentanan (`govulncheck`) bersih dan keputusan arsitektur penting tercatat sebagai dokumen **ADR** di `docs/adr/`.
