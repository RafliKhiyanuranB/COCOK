# Architecture Decision Records (ADR) — COCOK

## ADR-001: Pustaka Message Passing bergaya MPI dalam Go Murni (vs OpenMPI)
- **Status:** Accepted
- **Konteks:** Proyek dijalankan oleh 4 mahasiswa di 4 laptop dengan OS campuran (Windows, macOS, Linux) pada LAN tanpa akses internet saat demo. OpenMPI memerlukan instalasi runtime C/C++, konfigurasi SSH passwordless, dan binding CGO yang rapuh lintas OS.
- **Keputusan:** Mengimplementasikan pustaka MPI bergaya standar (`internal/mpi`) dalam Go murni dengan `Communicator` terisolasi per `(job_id, attempt)`, operasi non-blocking (`Isend`, `Irecv`, `Wait`), kolektif (`Bcast`, `Scatter`, `Alltoall`, `Gather`, `Reduce`, `Barrier`), dan antarmuka `Transport` (`InProcessBus` & `GRPCTransport`).
- **Konsekuensi:** Menghasilkan satu biner statis (`CGO_ENABLED=0`) tanpa dependensi OS eksternal sekaligus mempertahankan semantik MPI dan mencegah deadlock pada pola Ring All-Pairs.

## ADR-002: Replikasi Primary-Backup ($R=2$) Sinkron (vs Replicated-Write / Quorum / Paxos)
- **Status:** Accepted
- **Konteks:** Chord DHT membutuhkan ketahanan data saat 1 node crash tanpa menambah kompleksitas konsensus kuorum penuh pada jalur tulis offline.
- **Keputusan:** Memakai protokol *primary-based remote-write* (*primary-backup*) dengan faktor replikasi $R=2$. Penulisan masuk ke primary (`succ(k)`), diteruskan sinkron ke backup (successor pertama), dan baru diakui setelah backup mengonfirmasi. Pembacaan dilayani primary dan beralih otomatis ke backup jika primary tak terjangkau.
- **Pembanding (Trade-off):**
  - *Active Replication / Quorum / Paxos:* Memberikan toleransi partisi/multi-leader tanpa failover sinkron, namun membutuhkan $2f+1$ replika (minimal 3 node per kunci) dan koordinasi putaran konsensus di setiap `PutKey`.
  - Karena hanya job `train` (dengan *mutual exclusion* terpusat = penulis tunggal) yang menulis model, primary-backup menjamin konsistensi sekuensial per kunci dan *monotonic reads* dengan biaya komunikasi jauh lebih rendah.

## ADR-003: Transport RPC gRPC/HTTP2 di atas TCP + CRC32C End-to-End (vs UDP)
- **Status:** Accepted
- **Konteks:** PRD mewajibkan komunikasi antar-node handal untuk muatan blok matriks MPI dan nilai DHT berukuran besar, dengan port minimal per laptop.
- **Keputusan:** Seluruh komunikasi internal memakai gRPC unary di atas HTTP/2/TCP dengan rantai interceptor (deadline, retry + backoff, nomor urut, *duplicate filtering* `at-most-once`, jam Lamport & vector clock, serta CRC32C end-to-end).
- **Konsekuensi:** Menghindari implementasi ulang segmentasi/retransmisi paket besar di atas UDP, sementara CRC32C aplikasi memenuhi *End-to-End Arguments* (Saltzer et al.) di atas TCP.

## ADR-004: Pencocokan Atribut Linear di Balik Antarmuka `Matcher` (vs Indeks AVTree)
- **Status:** Accepted
- **Konteks:** Jumlah worker pada skenario proyek adalah $N \le 8$ (4 laptop).
- **Keputusan:** Memakai pemindaian linear (`naming.LinearMatcher`) di balik antarmuka `naming.Matcher`.
- **Konsekuensi:** Implementasi minimal dan mudah diverifikasi, namun tetap memungkinkan penggantian ke indeks AVTree di masa depan tanpa mengubah kode scheduler Master.

## ADR-005: Publikasi Model Two-Phase Commit (2PC)
- **Status:** Accepted
- **Konteks:** Selama pelatihan paralel di banyak worker, pembaca online tidak boleh melihat campuran data model lama dan model baru jika salah satu worker gagal saat menyimpan partisi.
- **Keputusan:** Rank menulis partisi ke kunci berversi (`m:<v>:...`, immutable) pada fase *prepare*, mengumpulkan suara via `MPI Reduce(Min)`, menyimpan keputusan di `tx:<v>:decision` yang direplikasi, dan rank 0 menimpa `model:current` hanya pada fase *commit*.
- **Konsekuensi:** Kegagalan atau suara NO sebelum *commit* memicu *abort* yang aman dan pembaca tetap melihat model versi sebelumnya.
