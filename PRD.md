# PRD — COCOK: Distributed Recommendation Engine v1.0

*Mesin Rekomendasi Terdistribusi berbasis Item-Based Collaborative Filtering Paralel*

|  |  |
| --- | --- |
| Nama Produk | COCOK (bahasa Indonesia: “sesuai / serasi”) |
| Versi Dokumen | 1.0, draf untuk persetujuan dosen |
| Tanggal | 2 November 2026 |
| Mata Kuliah | Sistem Terdistribusi 2026, PSTIF UTM |
| Anggota 1 | Rafli Khiyanuran Bazhari, NIM 240411100001 |
| Anggota 2 | Muhammad Fajar Nugroho, NIM 240411100103 |
| Anggota 3 | Zakaria Mujur Prasetyo, NIM 240411100144 |
| Anggota 4 | Irma Annisatul Jannah, NIM 240411100014 |
| Skala Proyek | 4 anggota, 4 laptop pada satu LAN |
| Pendekatan Teknis | Hibrida Master-Slave & Peer-to-Peer (Chord DHT), REST, RPC, MPI, Client/Edge Caching |
| Pengguna Sasaran | Operator platform konten atau e-commerce, Data/ML engineer, pengguna akhir lewat web |
| Acuan | PRD DistriSearch & Analytics Engine v2.0 (dosen). Pilar teknis sama, produk berbeda (lihat 1.3) |

## 1. Ringkasan Produk dan Sasaran

### 1.1 Ringkasan

COCOK adalah platform rekomendasi terdistribusi yang memisahkan dua beban kerja berlawanan sifat. **Jalur offline** melatih model *item-based collaborative filtering* yang berat secara komputasi, dijalankan paralel di banyak worker dengan message passing bergaya MPI. **Jalur online** menyajikan rekomendasi berlatensi rendah lewat REST API, dengan model dan profil pengguna tersimpan di overlay Chord DHT dan dilayani melalui cache berlapis. COCOK memadukan enam pilar sistem terdistribusi: arsitektur hibrida Master-Slave & Peer-to-Peer, penamaan (structured, flat Chord, attribute-based), RESTful API, Remote Procedure Call, MPI, dan caching dengan konsistensi lease/callback. Empat topik pendukung melengkapinya: sinkronisasi, MapReduce, replikasi, dan toleransi kegagalan.

### 1.2 Masalah yang diselesaikan

- Item-based CF membandingkan semua pasangan item (*all-pairs*, O(I²)). Pada katalog besar, waktu hitung di satu mesin tidak lagi praktis dan memori satu mesin terbatas. Solusinya skalabilitas horizontal, bukan mesin yang lebih besar.
- Rekomendasi harus muncul cepat (di bawah 100 ms) untuk banyak pengguna, sementara model dan profil terus diperbarui.
- Satu basis data terpusat menjadi bottleneck dan titik kegagalan tunggal bagi jalur baca.

### 1.3 Hubungan dengan PRD acuan

Dokumen ini mempertahankan keenam pilar teknis dan kedalaman implementasi PRD acuan, tetapi mendefinisikan produk yang berbeda.

| Aspek | PRD acuan (DistriSearch) | COCOK |
| --- | --- | --- |
| Domain | Pencarian kata kunci dan analitik graf | Rekomendasi item untuk pengguna |
| Jenis job | PageRank, pengindeksan dokumen | `train`: model item-based CF |
| Studi kasus MPI | PageRank (Scatter + Reduce) | Similaritas all-pairs dengan ring Isend/Irecv, ditambah Bcast, Scatter, Gather, Reduce |
| Isi Chord DHT | Posting list per kata | Profil pengguna, rekaman item (tetangga), daftar item populer |
| Jalur baca | `/search` (lookup lalu irisan posting) | `/users/{id}/recommendations` (profil + tetangga, agregasi skor) |
| Sumber perubahan data | Pengindeksan ulang | Pelatihan ulang (`train`) |
| Antarmuka | Hanya REST | REST dan web minimal |
| Ukuran kualitas | Tidak ada | Uji kualitas pada data sintetis berkelompok |

### 1.4 Tujuan dan non-tujuan

**Tujuan**

- G1: Mempercepat pelatihan lewat paralelisasi horizontal, dengan hasil paralel identik dengan hasil sekuensial.
- G2: Menyajikan rekomendasi dengan p95 di bawah 100 ms tanpa basis data terpusat.
- G3: Tetap melayani saat satu worker atau master mati (jalur baca).
- G4: Membuat setiap konsep kuliah terlihat nyata di tiga tempat: kode, uji otomatis, dan demo.
- G5: Mencakup seluruh materi kuliah beserta implementasi pada PRD acuan; pemetaannya ada di bagian 14.

**Non-tujuan:** deep learning atau GPU, data streaming real-time, personalisasi berbasis konteks, A/B testing, persistensi disk, TLS dan autentikasi pengguna akhir (lihat bagian 10).

### 1.5 Pengguna dan skenario

| Persona | Kebutuhan | Interaksi dengan COCOK |
| --- | --- | --- |
| Data/ML Engineer | Melatih ulang model pada data baru dan memantau hasilnya | `POST /jobs`, `GET /jobs/{id}`, halaman Train |
| Operator Platform | Menambah atau mengurangi worker, memastikan layanan tetap hidup | Menjalankan `cocok worker`, `GET /cluster`, halaman Cluster |
| Pengguna Akhir | Melihat rekomendasi yang cepat dan relevan | `GET /users/{id}/recommendations`, halaman Recommend |

### 1.6 Skala proyek dan prinsip rekayasa

Prinsipnya: implementasi sekecil mungkin yang terbukti memenuhi setiap kalimat PRD ini, memakai perangkat standar industri (gRPC, protobuf, CI, linter) hanya di tempat ia menggantikan kode buatan sendiri. Setiap konsep harus terlihat di tiga tempat: kode, uji otomatis, dan demo. Target operasional adalah 4 node pada 4 laptop (satu laptop menjalankan master, gateway, dan worker; tiga lainnya worker) dengan data sintetis sampai sekitar 5.000 item dan 20.000 pengguna. Ini kapasitas demonstrasi, bukan skala internet. Setiap anggota memegang satu bidang (code owner), dan setiap perubahan ditinjau lewat pull request oleh anggota lain yang memakai antarmukanya. Antarmuka antar bidang (IDL protobuf dan antarmuka Go) disepakati lebih dulu sebelum implementasi.

| Anggota | Pilar yang dipegang | Cakupan | Peninjau kode |
| --- | --- | --- | --- |
| Rafli Khiyanuran Bazhari | RPC, jaringan, sinkronisasi jam (bagian 2.5, 2.6, 5), integrasi | Protobuf, interceptor RPC (jam Lamport, nomor urut, checksum), offset jam dan RTT, wire, naming, CLI, CI, build lintas OS, benchmark | Zakaria |
| Muhammad Fajar Nugroho | MPI, MapReduce, job (bagian 6 dan 7) | Pustaka MPI termasuk Alltoall, tahap MapReduce dan ring all-pairs, runtime worker | Rafli |
| Zakaria Mujur Prasetyo | Chord, replikasi, cache (bagian 3.2 dan 8) | Chord DHT, replikasi primary-backup, lease dan callback, klien DHT, sisi penyimpanan dari publikasi dua fase | Irma |
| Irma Annisatul Jannah | Master, gateway, koordinasi (bagian 2.6, 2.7, 3.3, 4, 9) | Scheduler dan mutual exclusion, election Bully, REST, edge cache, penyajian rekomendasi, web UI | Fajar |

## 2. Rancangan Sistem dan Koordinasi Cluster

Sistem memakai arsitektur bertingkat (*multitiered*) dengan pengorganisasian hibrida Master-Slave dan Peer-to-Peer (superpeer).

### 2.1 Lapisan Sistem

- **Lapisan akses:** gateway HTTP yang menyajikan REST `/api/v1` dan web UI, memegang edge cache, memvalidasi input, dan membalas galat dalam format problem+json. Satu-satunya pintu masuk klien dan tidak menyimpan state bisnis.
- **Lapisan komunikasi:** seluruh panggilan antar-node memakai RPC (gRPC/protobuf) dengan rantai interceptor untuk deadline, retry, nomor urut, duplicate filtering, checksum, dan token opsional.
- **Lapisan komputasi:** master memegang antrean FIFO, scheduler, registry worker, dan pemantau heartbeat; worker menjalankan rank MPI untuk job `train`.
- **Lapisan data:** cincin Chord antar worker menyimpan profil pengguna, rekaman item (tetangga dan katalog), daftar item populer, dan ringkasan model, dengan replikasi faktor 2 dan tanpa basis data terpusat.

### 2.2 Hibrida Master-Slave dan Peer-to-Peer

Master-Slave dipakai untuk **kontrol** (penjadwalan dan status job). P2P dipakai untuk **data** (lookup Chord) dan **komputasi** (MPI langsung antar-worker). Master hanya berperan sebagai titik temu (bootstrap/superpeer) dan tidak berada di jalur lookup, sehingga jalur baca tetap hidup saat master mati. Sampai election (bagian 2.6) memilih acting master, master menjadi titik kegagalan untuk submit job baru; jalur baca tidak terpengaruh.

### 2.3 Dua jalur data

- **Jalur tulis (offline):** klien → Gateway → Master (antrean) → Worker (rank MPI menghitung) → tiap rank menulis bagiannya ke Chord dan rank 0 melakukan commit.
- **Jalur baca (online):** klien → Gateway (edge cache) → Worker (block cache dengan lease) → Chord lookup bila perlu.

### 2.4 Pola desain

API Gateway; rantai interceptor (*Chain of Responsibility*) pada RPC; Registry/Strategy untuk jenis job (antarmuka `Job`); *Cache-aside* dengan singleflight; *Dependency Inversion* pada transport MPI (in-process dan gRPC).

### 2.5 Deployment dan jaringan

Satu biner `cocok` dengan subcommand `master`, `worker`, `gateway`, `local`, `bench`. Target demo 4 laptop pada satu LAN (OS campuran). Mode `local` menjalankan semua peran dalam satu proses sebagai cadangan bila jaringan bermasalah. Seluruh komunikasi berjalan di atas TCP/IP: klien memakai HTTP/1.1 dengan JSON (REST), antar-node memakai gRPC di atas HTTP/2. Setiap node membuka satu port gRPC dan gateway membuka satu port HTTP; daftar port dicatat di panduan firewall. Distribusi cukup menyalin satu file biner (per sistem operasi) ke tiap laptop: satu laptop menjalankan “cocok master”, tiga lainnya “cocok worker --join \<alamat master>”, lalu web dibuka di port HTTP gateway. UDP tidak dipakai (alasan di bagian 5.5). Latensi jaringan antar node (RTT) diukur terus-menerus lewat Heartbeat dan ditampilkan di status cluster.

### 2.6 Sinkronisasi dan Koordinasi

- **Jam fisik:** Heartbeat membawa empat timestamp (kirim oleh worker, terima oleh master, balas oleh master, terima oleh worker), sehingga master menghitung offset jam dan RTT tiap worker (prinsip Cristian dan NTP). Offset ditampilkan di status cluster. Lease memakai durasi pada jam monotonik lokal dengan margin pengaman sebesar offset terbesar yang teramati, sehingga tetap aman walau jam laptop tidak sinkron.
- **Jam logis:** setiap pesan RPC membawa timestamp Lamport dan vector clock (interceptor menaikkan dan menggabungkannya; vector clock melengkapi Lamport karena dapat membedakan peristiwa yang konkuren). Nilainya dicatat di log terstruktur agar urutan sebab-akibat lintas node dapat direkonstruksi.
- **Mutual exclusion:** master bertindak sebagai koordinator terpusat atas sumber daya eksklusif: pada satu waktu hanya satu job `train` aktif di seluruh cluster, dan job lain antre FIFO. Kunci dilepas saat job selesai atau saat batas waktu habis, sehingga crash tidak mengunci selamanya.
- **Election (FR-12, Could):** bila 3 heartbeat ke master gagal, worker menjalankan algoritma Bully. Worker hidup ber-ID tertinggi menjadi acting master, menjalankan peran master di prosesnya, dan mengumumkan diri. Worker dan gateway beralih ke alamat baru. Antrean job yang belum berjalan tidak dipulihkan (klien mengirim ulang), sedangkan hasil job yang sudah selesai tetap terbaca dari DHT.

### 2.7 Toleransi Kegagalan

- **Deteksi:** heartbeat tiap 2 detik; worker dianggap mati setelah 3 heartbeat terlewat (model kegagalan crash atau fail-stop).
- **Redundansi:** data direplikasi dengan faktor 2 (bagian 8.2); RPC memakai retransmisi dan duplicate filtering (bagian 5.4).
- **Ketahanan proses:** job yang kehilangan satu rank dibatalkan seluruhnya dan dijadwalkan ulang di worker hidup (maksimum 3 attempt). Job bersifat deterministik dan tiap attempt memiliki communicator terisolasi, sehingga eksekusi ulang aman (pemulihan mundur tanpa checkpoint).
- **Komunikasi grup andal:** anggota grup MPI tetap selama satu attempt, dan kegagalan satu anggota membatalkan seluruh grup (semua atau tidak sama sekali).
- **Commit terdistribusi (FR-14):** publikasi model memakai dua fase. Pada fase prepare, tiap rank menulis bagiannya ke kunci berversi di Chord dan memberi suara ya atau tidak; rank 0 mengumpulkan suara dengan `Reduce`. Pada fase commit, bila semua suara ya, rank 0 menulis `model:current` sebagai catatan commit. Bila ada suara tidak, kegagalan, atau batas waktu sebelum commit, versi bertahap dibuang (abort) dan pembaca tetap melihat model lama. Ini adalah protokol two-phase commit dengan rank 0 sebagai koordinator dan semua rank sebagai partisipan (fase voting lalu fase keputusan). Keputusan commit tersimpan di kunci yang direplikasi, sehingga koordinator atau partisipan yang pulih dapat menanyakannya dan tidak terblokir selamanya.
- **Pemulihan:** versi model lama dibersihkan setelah masa lease berakhir.

## 3. Penamaan dan Pengalamatan Data

### 3.1 Nama pada REST dan RPC (structured)

Dipakai pada REST dan namespace RPC. Resolusi nama hierarkis, misalnya `/api/v1/users/{user_id}/recommendations` dan `cocok.v1.MasterService/SubmitJob`.

### 3.2 Kunci data pada cincin Chord (flat)

Setiap kunci dan node memiliki identifier 32-bit (SHA-1 dipotong 4 byte pertama). Kunci k dipetakan ke succ(k), node pertama dengan id ≥ k. Lookup memakai finger table FT\_p\[i\] = succ(p + 2^(i-1)) dengan kompleksitas O(log N). Parameter jumlah bit dapat diubah agar contoh buku teks (m = 4) bisa diuji. Stabilisasi berkala (stabilize, fix\_fingers, check\_predecessor) dan successor list menangani join, leave, dan crash. Setiap kunci direplikasi ke successor pertamanya (faktor 2).

| Kunci | Isi |
| --- | --- |
| `model:current` | Catatan commit: versi aktif, waktu, ukuran data, parameter, jumlah worker |
| `m:<versi>:u:<user_id>` | Profil pengguna pada versi itu: daftar (item, rating) |
| `m:<versi>:i:<item_id>` | Rekaman item: judul, kategori, dan top-K tetangga beserta skor similaritas |
| `m:<versi>:popular` | Daftar item populer (fallback cold-start) |
| `job:<job_id>:result` | Ringkasan hasil job |

### 3.3 Pemilihan worker berdasarkan atribut

Worker mendaftarkan pasangan (atribut, nilai) ke master: `cpu_cores`, `memory_gb`, `os`, `arch`, ditambah atribut bebas lewat flag (misalnya `zone=lab-a`). Job dapat menyertakan `requirements` seperti `memory_gb>=8` atau `os=linux`. Scheduler memilih worker yang memenuhi semua predikat. Pencocokan memakai pemindaian linear karena N kecil, di balik antarmuka sehingga indeks AVTree dapat menggantikannya kelak.

## 4. Antarmuka Publik (REST)

| Method | Endpoint | Fungsi dan perilaku |
| --- | --- | --- |
| POST | `/api/v1/jobs` | Menerima job `train` (sumber data, K, jumlah worker maksimum, requirements). Memvalidasi, menghasilkan `job_id`, mengantre ke master, membalas `202 Accepted` dengan `Location`. |
| GET | `/api/v1/jobs/{job_id}` | Status (PENDING, RUNNING, SUCCEEDED, FAILED, CANCELLED), attempt, rank, dan hasil. Mendukung `ETag`/`If-None-Match` dan `Last-Modified`/`If-Modified-Since` (304). |
| DELETE | `/api/v1/jobs/{job_id}` | Membatalkan job PENDING atau RUNNING, atau menghapus rekaman job terminal, dan mengeluarkannya dari edge cache. |
| GET | `/api/v1/users/{user_id}/recommendations?limit=10` | Rekomendasi top-N (maksimum 50). Respons memuat skor, alasan, dan sumber data (`edge`, `lease`, atau `chord`). Pengguna tanpa riwayat menerima item populer. |
| GET | `/api/v1/cluster` | Snapshot worker (id, hidup/mati, atribut, status), ukuran ring, dan ringkasan model terakhir. |
| GET | `/healthz`, `/` | Liveness, dan web UI statis. |

Konvensi: JSON, versi di path, galat memakai `application/problem+json` (RFC 9457), validasi ketat dengan batas ukuran payload.

## 5. Komunikasi Internal: Remote Procedure Call

Komunikasi internal (Gateway ke Master, Master ke Worker, Worker ke Worker) memakai RPC sehingga prosedur jarak jauh dipanggil seperti fungsi lokal (*access transparency*) tanpa kode soket manual.

### 5.1 Jalur sebuah panggilan

Kontrak antar-layanan ditulis sekali dalam IDL (Protocol Buffers); client stub dan server stub dibangkitkan otomatis darinya, dan kode hasil generate disimpan di repositori. Satu panggilan melewati jalur berikut: aplikasi memanggil metode pada client stub seperti fungsi lokal; stub men-marshal parameter ke protobuf; interceptor menambahkan nomor urut, deadline, jam Lamport, dan CRC32C; gRPC mengirimnya lewat HTTP/2 di atas TCP; sisi server meng-unmarshal pesan, memeriksa tabel duplikat, lalu memanggil fungsi sebenarnya; hasilnya di-marshal, disimpan di tabel balasan untuk metode at-most-once, dan dikirim kembali; client stub memverifikasi checksum lalu mengembalikan hasil ke pemanggil. Hanya RPC unary yang dipakai.

### 5.2 Pengiriman parameter

- **Call-by-Value:** skalar (integer, float, boolean) dikodekan langsung ke pesan.
- **Pass-by-Copying:** struktur data dikirim sebagai salinan; pointer memori tidak pernah dikirim karena address space klien dan server terpisah.
- **Copy/Restore:** disimulasikan lewat pasangan permintaan dan balasan. Pada `Heartbeat`, worker mengirim salinan statusnya dan menerima salinan daftar peer terbaru dari master, yang menggantikan salinan lokal.

### 5.3 Representasi data

- Skalar memakai format kawat protobuf (varint; fixed32/64 little-endian), independen dari arsitektur host. Tipe ditetapkan eksplisit di IDL (int32, int64, double).
- Array numerik bulk (vektor, payload MPI) dikodekan eksplisit sebagai little-endian dengan two's complement untuk integer dan IEEE 754 untuk float, sehingga tidak bergantung pada endianness mesin; host big-endian tetap membaca dengan benar karena encoder dan decoder mengubah urutan byte secara eksplisit.
- String memakai UTF-8.

### 5.4 Semantik pemanggilan dan penanganan kegagalan

| Semantik | Retransmisi | Duplicate filtering | Dipakai untuk |
| --- | --- | --- | --- |
| At-least-once | Ya | Tidak | Operasi idempoten: GetJob, GetBlocks, FindSuccessor, Heartbeat, replikasi data Chord |
| At-most-once | Ya | Ya (client\_id + nomor urut; balasan tersimpan diputar ulang) | Operasi mengubah state: SubmitJob, DeleteJob, StartTask |
| Exactly-once | n/a | n/a | Tidak diimplementasikan; kebutuhan dicukupkan oleh at-most-once dan operasi idempoten |

Tabel klasifikasi per metode ada di satu tempat dan diuji kelengkapannya. Tabel duplikat dibatasi oleh TTL dan ukuran.

| Kegagalan | Contoh | Mekanisme |
| --- | --- | --- |
| Crash | Worker mati saat job | Heartbeat tiap 2 detik, dianggap mati setelah 3 terlewat. Attempt dibatalkan dan job dijadwalkan ulang di worker hidup (maksimum 3 attempt). Data DHT dipulihkan dari replika. |
| Omission | Pesan atau balasan hilang | Deadline, retransmisi dengan backoff, duplicate filtering |
| Timing | Server lambat | Deadline per RPC dan timeout per tugas |
| Response | Payload rusak | CRC32C end-to-end, retry bila tidak cocok |

Untuk demonstrasi dan pengujian tersedia mode injeksi kegagalan (balasan dibuang atau ditunda).

### 5.5 Transport dan keandalan ujung ke ujung

RPC berjalan di atas TCP. Sesuai End-to-End Arguments (Saltzer et al.), keandalan TCP tidak cukup: payload besar (pesan MPI, nilai DHT) tetap diverifikasi dengan CRC32C di lapisan aplikasi, sedangkan kegagalan proses ditangani oleh deadline, retry, dan duplicate filtering di lapisan RPC.

## 6. Pustaka Message Passing bergaya MPI

Worker menjalankan komputasi paralel dengan pustaka message passing bergaya MPI yang ditulis dalam Go (tanpa binding OpenMPI), agar tetap satu biner lintas OS tanpa instalasi MPI di tiap laptop. Semantik MPI dipertahankan.

- **Communicator:** setiap proses punya rank unik 0 sampai N-1. Rank 0 menjadi koordinator komputasi. Setiap (job, attempt) memiliki communicator terisolasi, sehingga pesan attempt gagal tidak bocor ke percobaan ulang.
- **Point-to-point non-blocking:** `Isend`, `Irecv`, dan `Wait`. Transport dapat diganti: in-process (uji dan mode `local`) atau gRPC (antar laptop).
- **Kolektif:** `Bcast` (parameter), `Scatter` (potongan masukan), `Alltoall` (shuffle MapReduce), `Gather` (kandidat populer), `Reduce` (penghitung dan suara commit), serta `Barrier`. Semua kolektif dibangun di atas `Isend/Irecv`. Implementasi linear sudah memadai untuk sampai 8 rank.

## 7. Studi Kasus: Item-Based Collaborative Filtering Paralel

### 7.1 Job `train` (offline)

Masukan: data rating (pengguna, item, rating 1 sampai 5) dari generator deterministik (seed, jumlah pengguna dan item, dengan kelompok selera tersembunyi sehingga kualitas dapat diukur) atau JSON inline. Parameter: K tetangga, jumlah worker maksimum, requirements, dan throttle untuk demo.

1. **Tahap A, MapReduce:** rank 0 melakukan `Bcast` hiperparameter lalu `Scatter` potongan data rating (input split) ke P rank. *Map:* tiap rank memancarkan pasangan kunci-nilai dengan kunci item dan kunci pengguna. *Shuffle:* pasangan dikirim ke rank pemilik kunci (hash kunci modulo P) dengan `Alltoall` di atas `Isend/Irecv`. *Reduce:* tiap rank menyusun vektor item, profil pengguna, dan hitungan popularitas untuk kunci miliknya.
2. **Tahap B, ring all-pairs:** dalam P-1 putaran, tiap rank melakukan `Isend` blok yang dipegang ke tetangga kanan dan `Irecv` blok dari tetangga kiri, sambil menghitung cosine similarity antara blok lokal dan blok yang sedang singgah, lalu `Wait`. Pola ring dengan `Send/Recv` blocking berpotensi deadlock; non-blocking di sini adalah kebutuhan fungsional, bukan hiasan.
3. Tiap rank menyimpan top-K tetangga untuk item miliknya. `Gather` mengumpulkan kandidat item populer ke rank 0 untuk digabung. `Reduce(Sum)` menghimpun penghitung (pasangan dibandingkan, pasangan dengan co-rater, total rating) yang juga dipakai untuk memeriksa bahwa hasil paralel sama dengan sekuensial.
4. **Publikasi dua fase:** pada fase prepare tiap rank menulis bagiannya (profil, rekaman item, item populer) ke kunci berversi `m:<versi>:...` di Chord dan memberi suara; `Reduce(Min)` mengumpulkan suara di rank 0. Pada fase commit rank 0 menulis `model:current`. Hanya kunci ini yang memicu callback ke pemegang lease.

**Kebenaran dan kualitas:** daftar tetangga hasil paralel identik dengan implementasi sekuensial pembanding (urutan seri deterministik, toleransi skor 1e-9) untuk P = 1 sampai 4. Pada data sintetis yang punya kelompok selera tersembunyi, minimal 70% item top-10 harus berasal dari kelompok selera pengguna (target), jauh di atas peluang acak.

### 7.2 Penyajian rekomendasi (online)

1. Gateway memeriksa edge cache (kunci pengguna + limit).
2. Bila miss: baca `model:current` (lewat block cache dengan lease), lalu profil pengguna dan rekaman tiap item yang dinilainya pada versi itu (dikelompokkan per node pemilik).
3. Skor kandidat diagregasi tertimbang dari similaritas dan rating; item yang sudah dinilai dikeluarkan; ambil top-N. Pengguna tanpa riwayat memperoleh item populer.
4. Respons mencantumkan lapisan sumber data agar efek cache terlihat saat demo.

### 7.3 Kaitan dengan MapReduce, Ray, dan Transformer

- **MapReduce:** Tahap A adalah MapReduce utuh (map, shuffle berpartisi hash, reduce) di atas pustaka MPI. Tahap B melengkapinya dengan pola ring yang tidak dapat dinyatakan sebagai MapReduce murni. Tahap B juga berbentuk superstep ala model BSP (hitung lokal, tukar blok, sinkronisasi) seperti pada Pregel, dan peralihan dari Tahap A ke Tahap B adalah dependensi antar-task seperti pada Ray.
- **Ray:** job adalah *task* jarak jauh yang mengembalikan *future* (`job_id`, dibaca lewat `GET`); worker adalah *actor* yang menyimpan state (blok DHT dan cache); `requirements` atribut setara sumber daya kustom Ray; DHT berperan sebagai object store terdistribusi.
- **Transformer:** pola ring pada Tahap B sama dengan pola blockwise pada Ring Attention dan ring all-reduce pada pelatihan Transformer terdistribusi, dan perbandingan semua-pasangan item analog dengan matriks perhatian (perkalian Q dan K transpos). Ini pemetaan konsep, bukan implementasi model Transformer.

## 8. Cache, Replikasi, dan Konsistensi

### 8.1 Cache berlapis

| Lapisan | Lokasi | Isi | Kebijakan |
| --- | --- | --- | --- |
| L1 Edge cache | Gateway | Rekomendasi dan job terminal | LRU, TTL 5 detik (rekomendasi) dan 300 detik (job terminal); dikeluarkan saat DELETE; mendukung `ETag` dan 304 ke klien |
| L2 Block cache | Klien DHT di worker | Blok kunci Chord | LRU, read lease 10 detik, callback invalidasi, check-on-use |

- **Penggantian (LRU):** memenuhi Stack Property (menambah kapasitas tidak pernah menaikkan jumlah miss pada jejak akses yang sama), dibuktikan dengan uji.
- **Konsistensi lease dan callback:** data berversi tidak pernah diubah (immutable); yang berubah hanya `model:current`. Saat kunci itu ditimpa, pemilik mengirim callback invalidasi ke pemegang lease. Setelah lease habis, klien melakukan check-on-use berbasis versi.
- **Batas ketidakbasian:** bila semua callback hilang, data basi paling lama satu masa lease; respons gateway menambah paling lama TTL edge 5 detik.
- **Penulisan:** setiap kunci memiliki satu penulis, yaitu primary-nya. Hanya job `train` yang menulis, dan hanya satu job `train` aktif pada satu waktu (mutual exclusion, bagian 2.6), sehingga `model:current` tidak pernah ditulis secara konkuren.

### 8.2 Replikasi dan model konsistensi

- **Penempatan replika:** primary kunci k adalah succ(k); backup adalah successor berikutnya pada successor list. Faktor replikasi R = 2 dan dapat diatur.
- **Protokol:** primary-based (primary-backup). Penulisan masuk ke primary, diteruskan ke backup, dan baru diakui setelah backup mengonfirmasi (sinkron). Pembacaan dilayani primary; bila primary tidak terjangkau, pembacaan beralih ke backup. Replicated-write (active replication, quorum, Paxos) dibahas sebagai pembanding di ADR dan tidak diimplementasikan.
- **Model konsistensi:** per kunci bersifat sequential karena penulisan diurutkan oleh primary. Data berversi immutable sehingga pembaca selalu melihat salinan utuh. Dari sisi klien, monotonic reads dijamin lewat nomor versi pada check-on-use dan karena `model:current` tidak pernah mundur ke versi lebih lama.
- **Pemulihan replika:** saat node bergabung, keluar, atau crash, stabilisasi memindahkan atau menyalin ulang kunci sehingga jumlah replika kembali R.

## 9. Antarmuka Web Minimal

Satu halaman statis (HTML, CSS, JavaScript murni) yang disematkan ke dalam biner dan disajikan Gateway di `/`. Tanpa framework, tanpa langkah build, tanpa CDN (berjalan di LAN tanpa internet). Tiga panel: **Cluster** (worker, atribut, RTT, offset jam, peran master atau acting master, ringkasan model), **Train** (form parameter, progres, hasil), dan **Recommend** (masukkan ID pengguna, lihat hasil beserta lapisan cache dan latensi). UI hanya memakai REST publik, tanpa jalur khusus. Sebagai pengayaan Opsional (Could, fase 3), panel Recommend tampil seperti beranda layanan streaming, dengan baris “Rekomendasi untuk kamu”, “Karena kamu menyukai X”, dan “Sedang populer” berupa kartu judul tanpa video. Sumber data dapat berupa MovieLens 1M (diunduh sendiri oleh tiap anggota, tidak disertakan di repositori atau biner karena syarat lisensinya melarang distribusi ulang dan penggunaan komersial), dengan generator sintetis sebagai cadangan.

## 10. Cakupan dan Batasan

**Dalam cakupan:** gateway REST dan web minimal, RPC dengan at-most-once dan token bersama opsional, pustaka MPI, tahap MapReduce, Chord DHT dengan replikasi primary-backup, cache LRU dengan lease/callback, scheduler dengan penamaan atribut, sinkronisasi (offset jam, jam Lamport, mutual exclusion terpusat, election Bully), publikasi model dua fase, job `train`, penyajian rekomendasi, penanganan kegagalan, CLI, pengujian, CI, build lintas OS.

**Di luar cakupan:** Docker/Kubernetes, basis data atau message broker, persistensi disk (data hidup di memori dan dapat dibangun ulang dengan menjalankan `train`), TLS/mTLS dan autentikasi pengguna akhir, HA master penuh (quorum atau Raft dan persistensi antrean), exactly-once RPC, streaming RPC, OpenMPI asli, framework Ray dan model Transformer asli, indeks AVTree, framework front-end, pembaruan rating online, pemutaran video, serta header `Idempotency-Key`. Perubahan data terjadi lewat `train` ulang.

**Teknologi:** Go (satu biner, tanpa CGO), gRPC dan Protocol Buffers dengan `buf`, `net/http` standar, `log/slog`. Dependensi pihak ketiga dibatasi seminimal mungkin.

## 11. Daftar Kebutuhan dan Kriteria Penerimaan

| ID | Bidang | Prioritas | Fase | Kebutuhan | Kriteria penerimaan |
| --- | --- | --- | --- | --- | --- |
| FR-01 | Antarmuka REST | Wajib (Must) | 1 | Endpoint submit, status, batal job; rekomendasi; status cluster; versi `/api/v1`; galat problem+json; validasi; Conditional GET | Uji E2E tiap endpoint; uji 304 untuk `If-None-Match` dan `If-Modified-Since` |
| FR-02 | Komunikasi RPC | Wajib (Must) | 1 | IDL protobuf dengan stub hasil generate; at-most-once untuk metode mengubah state; at-least-once untuk idempoten; pass-by-copying; CRC32C | Generate ulang tanpa diff; balasan hilang tetap menghasilkan satu job; tabel semantik lengkap |
| FR-03 | Pustaka MPI | Wajib (Must) | 1 | Rank dan communicator, `Isend/Irecv/Wait`, `Bcast/Scatter/Alltoall/Gather/Reduce` | Ring ukuran 1 sampai 8 tanpa deadlock; satu uji per kolektif |
| FR-04 | Job `train` | Wajib (Must) | 1 | Item-based CF paralel dengan ring all-pairs; penghitung lewat Reduce | Paralel = sekuensial untuk P = 1 sampai 4; minimal 70% item top-10 sesuai kelompok selera pada data sintetis (target) |
| FR-05 | Overlay Chord | Wajib (Must) | 1 | Id 32-bit, finger table, lookup O(log N), stabilisasi, join/leave/crash | Contoh buku teks m = 4 lulus; jumlah hop tumbuh logaritmik untuk N = 4, 8, 16, 32 |
| FR-06 | Penyajian | Wajib (Must) | 1 | Rekomendasi online dari DHT lewat cache; fallback populer untuk cold-start; item ternilai dikeluarkan | Uji E2E setelah `train`; uji pengguna baru |
| FR-07 | Penjadwalan | Wajib (Must) | 1 | Antrean FIFO, seleksi worker berbasis atribut, retry maksimum 3 attempt, pembatalan | Uji requirements; worker dimatikan saat job berjalan, job tetap selesai |
| FR-08 | Cache | Wajib (Must) | 2 | Edge cache LRU; block cache dengan lease, callback, check-on-use | Uji Stack Property; callback menginvalidasi; lease habis memicu check-on-use |
| FR-09 | Web UI | Wajib (Must) | 1 | Halaman tunggal: Cluster, Train, Recommend dengan sumber cache dan latensi | `GET /` melayani UI yang tersemat di dalam biner, tanpa file atau dependensi eksternal (biner dijalankan dari direktori kosong); demo manual |
| FR-10 | MapReduce | Sebaiknya (Should) | 2 | Tahap A job `train`: map, shuffle berpartisi hash (`Alltoall` di atas `Isend/Irecv`), reduce | Hasil sama dengan group-by sekuensial untuk P = 1 sampai 4; uji hitung-kata pada kerangka yang sama |
| FR-11 | Sinkronisasi | Sebaiknya (Should) | 2 | Offset jam dan RTT dari empat timestamp pada Heartbeat; jam Lamport dan vector clock di metadata RPC dan log; mutual exclusion terpusat atas job `train` | Offset terukur benar pada jam yang digeser buatan; urutan Lamport konsisten pada log lintas node; dua job `train` tidak pernah aktif bersamaan |
| FR-12 | Election | Opsional (Could) | 3 | Bully election antar worker saat master tak terdeteksi; acting master mengambil alih; worker dan gateway beralih | Uji algoritma: tepat satu pemenang ber-ID tertinggi; demo master dimatikan, submit job pulih dalam 15 detik (target) |
| FR-13 | Replikasi | Wajib (Must) | 2 | Primary-backup R = 2 dengan penulisan sinkron ke backup, baca beralih ke backup, replika dipulihkan saat join/leave/crash | Crash primary: kunci tetap terbaca; jumlah replika kembali 2 setelah pemulihan; versi tidak pernah mundur |
| FR-14 | Publikasi dua fase | Sebaiknya (Should) | 3 | Prepare (tulis kunci berversi, kumpulkan suara) lalu commit (`model:current`); abort saat suara tidak, kegagalan, atau batas waktu | Crash di antara prepare dan commit: pembaca tetap melihat model lama; tidak pernah terlihat campuran dua versi |
| NFR-01 | Latensi Penyajian | Wajib (Must) | 2 | Rekomendasi p95 di bawah 100 ms, cache dingin maupun hangat, 4 worker di LAN | Benchmark `make bench` tercatat |
| NFR-02 | Ketahanan | Wajib (Must) | 2 | Duplicate filtering; crash worker tidak menggagalkan job; master mati tidak menghentikan jalur baca | Uji at-most-once; uji crash worker; uji baca saat master mati |
| NFR-03 | Skalabilitas | Wajib (Must) | 2 | Speedup pelatihan terukur terhadap jumlah worker | Speedup minimal 1,5 kali (P = 4 dibanding P = 1) pada data acuan sekitar 4.000 item dan 20.000 pengguna (target); angka aktual dilaporkan jujur dengan analisis berdasarkan Hukum Amdahl dan biaya komunikasi |
| NFR-04 | Portabilitas & Kualitas Rekayasa | Wajib (Must) | 1 | Satu biner tanpa CGO, dengan UI web tersemat di dalamnya, untuk linux (amd64, arm64), macOS (amd64, arm64), windows amd64; konfigurasi lewat flag; uji `-race`, linter, pemindaian kerentanan, seed deterministik, log terstruktur dengan `job_id`, ADR untuk keputusan penting | Build lintas platform dan semua uji hijau di CI pada klon bersih; biner host lulus uji E2E |

### 11.1 Fase pengerjaan dan garis potong

Pengerjaan dibagi tiga fase. Setiap fase berakhir dengan versi yang berjalan di 4 laptop dan dapat didemokan, sehingga selalu ada hasil yang layak dinilai. Prioritas Wajib mencakup seluruh implementasi yang diminta PRD acuan; item Sebaiknya dan Opsional memenuhi materi kuliah tambahan.

| Fase | Isi | Hasil yang dapat didemokan | Bila waktu habis |
| --- | --- | --- | --- |
| 1 Fondasi | FR-01 sampai FR-07, FR-09, NFR-04 | Submit job `train` lewat REST dan web, rekomendasi dilayani dari Chord di 4 laptop, RPC at-most-once dan MPI berjalan | Wajib selesai |
| 2 Pelengkap | FR-08, FR-13, NFR-01 sampai NFR-03, FR-10, FR-11 | Cache berlapis dengan lease dan callback, replika bertahan saat crash, benchmark latensi dan speedup, tahap MapReduce, offset jam dan jam Lamport di log | FR-08, FR-13, dan seluruh NFR wajib selesai; FR-10 lalu FR-11 dapat dilepas |
| 3 Pendalaman | FR-14, FR-12 | Publikasi dua fase dengan abort, election Bully | Dilepas lebih dulu: FR-12, lalu FR-14 |

Urutan pelepasan bila jadwal mepet: FR-12, FR-14, FR-10, FR-11. Bila FR-14 dilepas, `train` menimpa kunci data secara langsung tanpa fase prepare dan commit. Sebuah fitur dianggap selesai bila kodenya lolos CI, memiliki uji otomatis, keputusan pentingnya tercatat sebagai ADR, dan dapat didemokan.

## 12. Skenario Demo dan Verifikasi

1. Jalankan cluster di 4 laptop; panel Cluster menampilkan 4 worker beserta atribut, RTT, dan offset jam.
2. Jalankan `train` dengan 1 worker lalu 4 worker; bandingkan waktunya dan tunjukkan urutan peristiwa lintas node lewat cap Lamport di log.
3. Minta rekomendasi pengguna yang sama dua kali: pertama dari `chord`, berikutnya dari `edge` atau `lease`, dengan latensi tampil di UI.
4. Jalankan `train` ulang dengan seed lain: commit memindahkan `model:current`, callback menginvalidasi cache, dan rekomendasi berubah.
5. Matikan satu worker saat `train` berjalan: job dijadwalkan ulang dan selesai; data tetap terbaca dari replika.
6. Bila FR-14 selesai, matikan satu worker di antara fase prepare dan commit (atau lewat injeksi kegagalan): publikasi di-abort dan pembaca tetap melihat model lama.
7. Aktifkan injeksi kegagalan (balasan SubmitJob dibuang): tetap tercipta tepat satu job.
8. Matikan master: rekomendasi tetap terlayani, dan bila FR-12 selesai, acting master terpilih lewat Bully sehingga submit job pulih.

Setiap ID pada bagian 11 dipetakan ke uji otomatis atau hasil benchmark yang tercatat di dokumen pembuktian.

## 13. Risiko dan Mitigasi

| Risiko | Dampak | Mitigasi |
| --- | --- | --- |
| Pustaka MPI sendiri, bukan OpenMPI asli | Dosen mengharapkan MPI standar | Semantik MPI dipertahankan dan diuji, alasan keputusan dicatat di ADR, dan keputusan ini dimintakan persetujuan lewat PRD ini |
| Jaringan atau firewall bermasalah saat demo | Demo multi-laptop gagal | Mode `local`, panduan port dan firewall, rekaman benchmark |
| Speedup rendah karena biaya komunikasi | NFR-03 tidak tercapai | Ukuran data dan blok disetel; hasil dilaporkan jujur dengan analisis |
| Cakupan konsep banyak untuk 4 orang | Jadwal terlampaui | Semua konsep memakai komponen yang sama (heartbeat, Chord, pustaka MPI); tiap konsep punya uji dan demo kecil; FR-12 dan FR-14 dilepas lebih dulu sesuai garis potong (bagian 11.1), tanpa merusak inti |
| Lingkup melebar | Jadwal terlampaui | Prinsip implementasi terkecil; fitur di luar PRD ditolak sesuai bagian 10 |
| OS laptop campuran | Perilaku berbeda antar mesin | Build dan uji lintas platform di CI, tanpa syscall khusus unix |

### 13.1 Asumsi dan dependensi

- Keempat laptop berada pada satu subnet LAN yang mengizinkan koneksi TCP antar-node pada port yang disepakati.
- Setiap laptop menjalankan biner hasil build tanpa instalasi runtime lain, dan tidak ada akses internet saat demo (UI tidak memakai CDN).
- Dosen menyetujui pustaka MPI buatan sendiri (bagian 6) dan konsep dalam PRD ini.
- Jadwal demo proyek berada pada November 2026; tanggal dan format presentasi akan dikonfirmasi ke dosen.

## 14. Matriks Cakupan Materi Kuliah

Setiap materi kuliah dipetakan ke bagian PRD dan kebutuhan yang membuktikannya.

| Materi | Konsep inti | Wujud di COCOK | Bukti |
| --- | --- | --- | --- |
| 01 Pengantar | Transparansi (akses, lokasi, replikasi, kegagalan, konkurensi), keterbukaan, skalabilitas | RPC (akses), penamaan Chord dan REST (lokasi), replika R = 2 (replikasi), retry dan heartbeat (kegagalan), mutual exclusion dan penulis tunggal (konkurensi), speedup (skalabilitas) | Bagian 2.6, 2.7, 8.2; NFR-03 |
| 02 Networking | Distribution gain dan Hukum Amdahl, model OSI dan TCP/UDP, latensi | REST di HTTP/1.1, gRPC di HTTP/2 di atas TCP, rencana port, RTT per node | Bagian 2.5, 5.5; panel Cluster |
| 03 RPC | Stub, marshalling, parameter, semantik, kegagalan | Bagian 5 | FR-02 |
| 04 Arsitektur | Berlapis, hibrida master-slave dan P2P, pola desain | Bagian 2 | FR-05, FR-07 |
| 05 Penamaan | Structured, flat (Chord), atribut | Bagian 3 | FR-05, FR-07 |
| 06 RESTful API | Resource, metode HTTP, Conditional GET | Bagian 4 | FR-01 |
| 07 Sinkronisasi | Jam fisik (Cristian, NTP), jam logis (Lamport, vector clock), mutual exclusion terpusat, election Bully | Bagian 2.6 | FR-11, FR-12 |
| 08 UTS | Evaluasi materi 01 sampai 07 | Tidak ada implementasi tersendiri; tercakup oleh baris 01 sampai 07 | Baris 01 sampai 07 |
| 09 MPI | Communicator, point-to-point non-blocking, kolektif | Bagian 6 dan 7.1 (Tahap B) | FR-03, FR-04 |
| 10 MapReduce, Transformer, Ray | Map-shuffle-reduce, model BSP dan Pregel, atensi pada Transformer, task, actor, dan dependensi pada Ray | Bagian 7.1 (Tahap A) dan 7.3 | FR-10 |
| 11 Caching | Lokasi cache, LRU, lease, callback | Bagian 8.1 | FR-08 |
| 12 Replikasi | Ordering (total, sequential, causal), protokol primary-based remote-write, pembanding replicated-write dan Paxos | Bagian 8.2 | FR-13 |
| 13 Toleransi Kegagalan | Deteksi dan penyembunyian kegagalan lewat redundansi, atomic multicast (grup MPI), two-phase commit beserta pemulihan koordinator dan partisipan | Bagian 2.7 dan 5.4 | NFR-02, FR-14 |
| 14 sampai 16 Demo Proyek UAS | Demonstrasi proyek | Bagian 12 | Seluruh skenario demo |
