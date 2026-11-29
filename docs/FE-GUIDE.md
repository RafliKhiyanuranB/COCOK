# Panduan Frontend (fe)

Folder [fe](../fe) dipisahkan khusus untuk antarmuka web COCOK agar sesuai dengan [PRD.md §9](../docs/PRD.md#L255-L258) dan disematkan langsung ke biner Go Gateway melalui [`internal/gateway/gateway.go`](../internal/gateway/gateway.go) (`fe.Handler()`).

## Karakteristik Teknis
- **Tanpa framework, tanpa build step, tanpa CDN** (HTML5, CSS3, Vanilla JS) — berjalan offline di jaringan LAN dan tersemat di satu biner Go.
- **Deteksi Mode Otomatis**:
  - Ketika disajikan oleh `cocok local` atau `cocok gateway` (`http://...`), UI otomatis memanggil `GET /healthz` dan langsung masuk ke mode **Live API**.
  - Ketika dibuka langsung lewat `file://` atau static server tanpa backend Go, UI otomatis masuk ke mode **Simulator**.
- **Selaras 1:1 dengan Backend Go**:
  - `POST /api/v1/jobs` mengirim JSON flat (`job_type`, `source`, `seed`, `num_users`, `num_items`, `num_clusters`, `top_k`, `max_workers`, `requirements`, `throttle_ms`, `dataset_path`, `inline_ratings`).
  - `GET /api/v1/jobs/{job_id}` membaca `JobJSON` (`state`, `world_size`, `attempt`, `result`, `error`) dengan dukungan `ETag` (`If-None-Match`) dan `Last-Modified` (`If-Modified-Since`) → `304 Not Modified`.
  - `GET /api/v1/users/{id}/recommendations` menampilkan `edge` / `lease` / `chord`, rak *Karena kamu menyukai* (`because_you_liked.items`), item populer, serta cold-start fallback.
  - `GET /api/v1/cluster` memvisualisasikan cincin Chord 32-bit terurut `chord_id` beserta inspektor Primary → Backup (`R=2`), RTT, dan Clock Offset.

## Cara Menjalankan
1. **Terintegrasi dengan Go Gateway (Utama)**:
   ```powershell
   go run ./cmd/cocok local --http :8080 --workers 4
   ```
   lalu buka `http://localhost:8080`.
2. **Preview Simulator Offline (Tanpa Backend Go)**:
   Buka [index.html](../fe/index.html) langsung di browser atau jalankan `python -m http.server 8080` dari folder `fe/`.
