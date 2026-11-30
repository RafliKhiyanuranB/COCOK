# Panduan Frontend (fe)

Folder [fe](../fe) dipisahkan khusus untuk antarmuka web COCOK agar sesuai dengan [PRD.md §9](../docs/PRD.md#L255-L258) dan tetap bersih untuk `go:embed`.

## Karakteristik Teknis
- **Tanpa framework, tanpa build step, tanpa CDN** (HTML5, CSS3, Vanilla JS) — berjalan offline di jaringan LAN dan dapat disematkan ke satu biner Go.
- **Berjalan di `file://` maupun `http://`** — skrip dimuat berurutan tanpa bundler ES module agar dapat dibuka langsung di browser maupun dilayani oleh `cocok gateway`.
- **Dua Mode Operasi**:
  - **Simulator (Mock)**: Memodelkan 4 node worker, cincin Chord 32-bit, replikasi `R=2`, L1 Edge Cache (TTL 5 dtk), L2 Block Cache (Lease 10 dtk + callback invalidasi saat `train` commit), polling job dengan `ETag` & `Last-Modified` (`304`), log kejadian Lamport & Vector Clock, serta injeksi kegagalan (worker crash retry, 2PC abort, at-most-once duplicate submit, Bully election).
  - **Live API**: Mengarah ke Gateway Go (`/healthz`, `/api/v1/cluster`, `/api/v1/jobs`, `/api/v1/users/{id}/recommendations`) sesuai [API-CONTRACT.md](../contracts/API-CONTRACT.md).

## Cara Menjalankan Preview Lokal
1. Buka langsung [index.html](../fe/index.html) di browser, **atau**
2. Jalankan static HTTP server lokal dari folder `fe`:
   ```powershell
   python -m http.server 8080
   ```
   lalu buka `http://localhost:8080`.

## Integrasi ke Backend Go Nantinya
Cukup import package `fe` dari [embed.go](../fe/embed.go) (atau salin folder `fe` ke repo utama) dan sajikan `fe.Assets` pada rute `GET /` di Gateway HTTP.
