b# Panduan Santai & Alur Kerja Proyek: COCOK
_Distributed Recommendation Engine — Sistem Terdistribusi 2026_

---

## 1. Apa Itu Proyek COCOK?

Pernahkah kamu belanja di toko online atau nonton film di platform streaming, lalu muncul tulisan:

> _"Pengguna yang menyukai barang ini juga membeli barang itu"_ atau _"Rekomendasi untuk kamu"_?

Fitur pintar tersebut dinamakan **Sistem Rekomendasi (_Recommendation Engine_)**.

Proyek **COCOK** adalah sistem rekomendasi yang dibuat agar bisa berjalan di **banyak komputer (laptop) sekaligus secara bersamaan** (Sistem Terdistribusi). Proyek ini dijalankan oleh tim beranggotakan 4 mahasiswa menggunakan 4 laptop yang terhubung ke satu jaringan Wi-Fi/LAN yang sama tanpa memerlukan koneksi internet luar.

---

## 2. Masalah yang Diselesaikan: Kenapa Harus Terdistribusi?

Bayangkan jika sebuah toko memiliki puluhan ribu barang dan ratusan ribu pembeli:

```
[1 Laptop Sendirian]
  "Hitung kecocokan 5.000 barang x 5.000 barang..."
  ❌ Laptop panas, memori penuh, proses berjam-jam, web jadi lemot!
```

1. **Komputasi Berat (_Overload_):** Menghitung kemiripan antar ribuan barang membutuhkan perbandingan silang yang sangat besar. Jika dikerjakan satu laptop saja, laptop tersebut akan kehabisan memori atau berjalan sangat lambat.
2. **Kebutuhan Respon Cepat:** Pengguna web tidak mau menunggu lama. Begitu halaman web dibuka, rekomendasi harus muncul dalam hitungan milidetik ($< 100\text{ ms}$).
3. **Titik Lemah Database Tunggal:** Jika semua data hanya disimpan di satu server/database pusat, begitu server tersebut mati atau kabelnya putus, seluruh layanan akan lumpuh.

**Solusi COCOK:** Membagi tugas berat ke 4 laptop (gotong royong) dan menyimpan data secara merata tanpa database pusat.

---

## 3. Gambaran Besar: Dua Jalur Kerja Sistem

Sistem COCOK membagi tugasnya menjadi dua jalur yang berbeda sifat:

- **Jalur Pabrik / Dapur (Offline - Kerja Berat):** Bertugas mengolah data riwayat belanja, menghitung rumus kemiripan barang secara paralel.
- **Jalur Pelayan / Kasir (Online - Kerja Cepat):** Bertugas melayani pengguna yang membuka web secara instan menggunakan memori cepat (_cache_).

```mermaid
flowchart TD
    subgraph JALUR_OFFLINE [" 🏭 Jalur Pabrik (Kerja Berat / Offline) "]
        D[Data Rating Pengguna] --> M[Master / Mandor]
        M -->|Bagi Tugas| W1[Laptop Worker 1]
        M -->|Bagi Tugas| W2[Laptop Worker 2]
        M -->|Bagi Tugas| W3[Laptop Worker 3]
        M -->|Bagi Tugas| W4[Laptop Worker 4]
        W1 <-->|Oper-operan Data Cincin| W2
        W2 <-->|Oper-operan Data Cincin| W3
        W3 <-->|Oper-operan Data Cincin| W4
        W4 <-->|Oper-operan Data Cincin| W1
        W1 & W2 & W3 & W4 -->|Simpan Model Jadi| DHT[(Lemari Data Tersebar / Chord DHT)]
    end

    subgraph JALUR_ONLINE [" ⚡ Jalur Kasir (Cepat / Online) "]
        User([Pengguna Buka Web]) --> Gateway[Pintu Gerbang / Gateway]
        Gateway -->|1. Cek Meja Cepat| Cache[Edge Cache]
        Cache -->|"Ada (Hit) - Balas Cepat (< 10 ms)"| User
        Cache -->|"Belum Ada (Miss) - Ambil ke Chord"| DHT
        DHT -->|Kirim Hasil| Gateway
        Gateway -->|Simpan ke Meja Cepat & Tampilkan| User
    end

    style JALUR_OFFLINE fill:#f0f4ff,stroke:#4a6fa5,stroke-width:2px
    style JALUR_ONLINE fill:#f0fff4,stroke:#38a169,stroke-width:2px
```

---

## 4. Mengenal Peran Komponen dalam Sistem

Agar 4 laptop bisa bekerja kompak tanpa saling bentrok, dibuat pembagian peran sederhana:

| Komponen              | Analogi Sehari-hari                | Tugas Utamanya                                                                                                                |
| :-------------------- | :--------------------------------- | :---------------------------------------------------------------------------------------------------------------------------- |
| **Gateway**           | **Resepsionis / Kasir**            | Pintu gerbang utama. Menerima permintaan dari browser pengguna, memeriksa catatan cepat (_cache_), dan memberikan respon.     |
| **Master**            | **Mandor / Koordinator Proyek**    | Mengatur antrean tugas hitung (_training_), memantau apakah semua laptop masih hidup, dan membagi tugas.                      |
| **Worker (1 s.d. 4)** | **Tukang / Tim Pekerja Keras**     | Laptop-laptop yang menghitung rumus matematika secara keroyokan dan menyimpan potongan data.                                  |
| **Chord DHT**         | **Lemari Arsip Melingkar Bersama** | Sistem penyimpanan data terdistribusi berbentuk cincin. Setiap laptop memegang beberapa laci arsip. Tidak ada database pusat. |
| **Cache (L1 & L2)**   | **Meja Catatan Kilat**             | Tempat menaruh data yang sering dicari agar tidak perlu bolak-balik membongkar lemari arsip.                                  |

---

## 5. Alur Kerja Detil

### Alur 1: Proses Menghitung Rekomendasi (_Training Data_)

Bagaimana 4 laptop menghitung kemiripan ribuan barang tanpa saling tunggu hingga macet?

```mermaid
sequenceDiagram
    autonumber
    actor Admin as Data Engineer / Web
    participant Master as Master (Mandor)
    participant Workers as 4 Laptop Worker
    participant Chord as Penyimpanan Chord

    Admin->>Master: POST /jobs (Mulai hitung model rekomendasi baru)
    Master->>Master: Kunci antrean (Hanya 1 tugas hitung dalam satu waktu)
    Master->>Workers: Bcast & Scatter (Bagi-bagi potongan data ke 4 laptop)

    rect rgb(240, 248, 255)
        Note over Workers: Tahap A (MapReduce): Kelompokkan data per barang
        Workers->>Workers: Alltoall (Tukar-menukar hasil kelompok antar laptop)
    end

    rect rgb(255, 245, 238)
        Note over Workers: Tahap B (Bisik Berantai / Ring All-Pairs):
        Note over Workers: Tiap laptop hitung kemiripan barang lokal,
        Note over Workers: lalu mengoper blok data ke tetangga kanannya (berputar)
    end

    Workers->>Chord: Tahap Siap (Prepare): Simpan draf model & beri suara setuju
    Workers->>Master: Lapor: "Semua laptop selesai dan sukses!"
    Master->>Chord: Tahap Sah (Commit): Resmikan model baru (model:current)
    Master->>Admin: 200 OK (Perhitungan Selesai!)
```

> **Keunikan Teknik Ini:**  
> Pola oper-operan cincin (_Ring pattern_) menggunakan teknik non-blocking (`Isend`/`Irecv`). Laptop bisa menghitung sambil mengirim data di saat bersamaan tanpa risiko macet total (_deadlock_).

---

### Alur 2: Proses Menyajikan Rekomendasi ke Pengguna

Saat seorang pengguna membuka halaman profilnya:

```mermaid
flowchart LR
    A([User Minta Rekomendasi]) --> B{Ada di Edge Cache Gateway?}
    B -->|"YA (Hit)"| Z["Tampilkan di Web (< 5 ms)"]
    B -->|"TIDAK (Miss)"| C{Ada di Block Cache Worker?}
    C -->|YA| E[Kompilasi Daftar Barang Sesuai Selera]
    C -->|TIDAK| D[Ambil Profil & Data Tetangga dari Ring Chord]
    D --> E
    E --> F[Simpan ke Meja Cache]
    F --> Z

    style B fill:#fff3cd,stroke:#d39e00
    style C fill:#fff3cd,stroke:#d39e00
    style Z fill:#d4edda,stroke:#28a745
```

1. **Langkah 1 (Cek Meja Depan):** Gateway memeriksa memori kilatnya. Jika pengguna baru saja membuka halaman itu 2 detik lalu, data langsung diberikan seketika.
2. **Langkah 2 (Cari Arsip):** Jika belum ada, sistem membaca profil pengguna (barang apa saja yang pernah ia sukai) dari lemari penyimpanan Chord.
3. **Langkah 3 (Rekomendasi Cerdas):** Sistem mencari barang lain yang paling mirip dengan barang-barang yang disukai pengguna, lalu mengurutkan skor tertingginya.
4. **Langkah 4 (Pengguna Baru / Cold Start):** Jika pengguna belum pernah menilai barang sama sekali, sistem secara otomatis merekomendasikan **daftar barang yang sedang populer**.

---

## 6. Apa yang Membuat Sistem Ini Keren & Tangguh?

```
             [Laptop A (Master + Worker 1)]
                   /        |        \
            Wi-Fi / LAN  Wi-Fi / LAN  Wi-Fi / LAN
                 /          |          \
      [Laptop B]       [Laptop C]       [Laptop D]
      (Worker 2)       (Worker 3)       (Worker 4)
```

1. **Tahan Banting (_Fault Tolerant_):**
   - **Data Dicadangkan Ganda ($R=2$):** Setiap data disimpan di 2 laptop berbeda. Jika 1 laptop tiba-tiba mati atau kabel LAN tersenggol, data tersebut tetap bisa dibaca dari laptop cadangan.
   - **Pencegah Pesan Ganda (_At-Most-Once_):** Jika jaringan tersendat dan tombol "Mulai Hitung" tertekan dua kali, sistem tahu dan tidak akan menjalankan tugas dua kali.

2. **Detak Jantung & Jam Selaras (_Heartbeat & Sync_):**
   - Setiap 2 detik, laptop worker mengirim sinyal "detak jantung" ke Master untuk memastikan laptop tersebut masih menyala.
   - Sinyal ini sekaligus mengukur perbedaan jam antar laptop, memastikan urutan kejadian tercatat runtut.

3. **Bisa Memilih Pemimpin Baru (_Bully Election_):**
   - Jika laptop Master tiba-tiba mati, sisa worker akan bermusyawarah secara otomatis memilih salah satu worker dengan ID tertinggi untuk menjadi "Plt. Master" baru.

4. **Serba Praktis (_Single Binary_):**
   - Seluruh program dibuat dengan bahasa Go. Menjalankannya sangat mudah: cukup satu file program yang bisa dijalankan di Windows, Mac, maupun Linux tanpa perlu instalasi aplikasi pihak ketiga yang rumit.

---

## 7. Pembagian Tugas Tim

Proyek ini dibangun secara modular oleh 4 anggota, di mana masing-masing memegang fondasi penting:

```mermaid
mindmap
  root((Tim Proyek COCOK))
    Rafli
      Jalur Panggilan RPC
      Sinkronisasi Waktu & Jaringan
      Alat Baris Perintah & Pengujian Otomatis
    Fajar
      Mesin Hitung Cepat MPI
      Tahap MapReduce
      Algoritma Oper Cincin
    Zakaria
      Lemari Arsip Cincin Chord DHT
      Sistem Cadangan Data Replikasi
      Memori Cepat Cache & Lease
    Irma
      Pintu Gerbang REST Gateway
      Pemilihan Pemimpin Bully Election
      Tampilan Antarmuka Web Interaktif
```

---

## 8. Kesimpulan

Proyek **COCOK** membuktikan bahwa sebuah sistem rekomendasi modern yang berat dapat dibuat mandiri, cepat, dan tangguh di atas perangkat sederhana (4 laptop mahasiswa) dengan menerapkan konsep inti **Sistem Terdistribusi**:

- **Beban komputasi berat** dipecahkan dengan gotong-royong paralel (MPI & MapReduce).
- **Ketergantungan server pusat** dihilangkan dengan cincin data terdistribusi (Chord DHT & Replikasi).
- **Kecepatan akses tinggi** dijamin dengan penyajian bertingkat lewat memori kilat (_Cache_).
