# Kontrak REST API v1 — COCOK

Dokumen ini mendefinisikan skema JSON sementara untuk menjembatani integrasi antara Frontend (`fe/`) dan Backend Gateway Go (`internal/gateway/`), berdasarkan [PRD.md §4](../docs/PRD.md#L144-L155).

> **Catatan:** Repositori `https://github.com/RafliKhiyanuranB/COCOK.git` saat ini belum memiliki kode Go. Silakan tim backend (Irma, Rafli, Zakaria, Fajar) meninjau atau menyesuaikan nama field di bawah ini jika ada penyesuaian saat implementasi `proto` dan `gateway`.

## Konvensi Umum
- Base path: `/api/v1`
- Format payload: `application/json; charset=utf-8`
- Format error: `application/problem+json` (RFC 9457):
  ```json
  {
    "type": "https://cocok.local/problems/invalid-parameter",
    "title": "Parameter Tidak Valid",
    "status": 400,
    "detail": "Nilai limit harus antara 1 dan 50.",
    "instance": "/api/v1/users/u-101/recommendations"
  }
  ```

---

## 1. `GET /healthz`
**200 OK**
```json
{
  "status": "ok",
  "role": "gateway",
  "master_addr": "192.168.1.10:9000",
  "uptime_seconds": 142
}
```

---

## 2. `GET /api/v1/cluster`
Snapshot worker, ukuran ring Chord, status master/acting master, dan ringkasan model aktif (`model:current`).

**200 OK**
```json
{
  "master": {
    "node_id": "node-1",
    "address": "192.168.1.10:9000",
    "role": "master",
    "term_epoch": 1,
    "active_job_id": "job-20261130-001",
    "election_in_progress": false
  },
  "chord_ring": {
    "bits": 32,
    "ring_size": 4,
    "replication_factor": 2
  },
  "active_model": {
    "version": "v3",
    "committed_at": "2026-11-30T04:15:10Z",
    "seed": 42,
    "k_neighbors": 20,
    "num_users": 20000,
    "num_items": 4000,
    "num_workers": 4,
    "chord_key": "model:current"
  },
  "workers": [
    {
      "id": "node-1",
      "chord_id": "0x1a4f90c2",
      "address": "192.168.1.10:9001",
      "status": "alive",
      "is_master": true,
      "is_acting_master": false,
      "rtt_ms": 0.4,
      "clock_offset_ms": 0.0,
      "last_heartbeat_at": "2026-11-30T04:30:00Z",
      "attributes": {
        "cpu_cores": 8,
        "memory_gb": 16,
        "os": "windows",
        "arch": "amd64",
        "zone": "lab-a"
      }
    }
  ]
}
```

---

## 3. `POST /api/v1/jobs`
Mengantrekan job `train` baru ke Master (semantik RPC internal *at-most-once*).

**Request Body**
```json
{
  "type": "train",
  "dataset": {
    "source": "synthetic",
    "seed": 42,
    "num_users": 2000,
    "num_items": 500,
    "ratings_json": null
  },
  "k": 20,
  "max_workers": 4,
  "requirements": ["memory_gb>=8"],
  "throttle_ms": 150
}
```

**202 Accepted**
- Header: `Location: /api/v1/jobs/job-20261130-001`
```json
{
  "job_id": "job-20261130-001",
  "status": "PENDING",
  "created_at": "2026-11-30T04:31:00Z",
  "location": "/api/v1/jobs/job-20261130-001"
}
```

---

## 4. `GET /api/v1/jobs/{job_id}`
Mendukung `If-None-Match` (`ETag`) dan `If-Modified-Since` (`Last-Modified`) → membalas `304 Not Modified` bila belum berubah.

**200 OK**
```json
{
  "job_id": "job-20261130-001",
  "type": "train",
  "status": "RUNNING",
  "attempt": 1,
  "max_attempts": 3,
  "phase": "RING_ALL_PAIRS",
  "progress_pct": 68,
  "created_at": "2026-11-30T04:31:00Z",
  "updated_at": "2026-11-30T04:31:05Z",
  "params": {
    "source": "synthetic",
    "seed": 42,
    "k": 20,
    "max_workers": 4,
    "requirements": ["memory_gb>=8"],
    "throttle_ms": 150
  },
  "ranks": [
    {
      "rank": 0,
      "worker_id": "node-1",
      "stage": "RING_ALL_PAIRS",
      "round": 2,
      "total_rounds": 3,
      "progress_pct": 70,
      "lamport_ts": 412,
      "status": "RUNNING"
    }
  ],
  "events": [
    {
      "lamport_ts": 412,
      "vector_clock": { "node-1": 12, "node-2": 9 },
      "node_id": "node-1",
      "message": "Tahap B (Ring All-Pairs) putaran 2: Isend/Irecv selesai",
      "at": "2026-11-30T04:31:05Z"
    }
  ],
  "result": null,
  "error": null
}
```

Saat `status == "SUCCEEDED"`, `result` berisi ringkasan hasil & penghitung `Reduce(Sum)`:
```json
{
  "model_version": "v4",
  "duration_ms": 4820,
  "pairs_compared": 124750,
  "pairs_with_corater": 38910,
  "total_ratings": 95400,
  "taste_group_hit_rate": 0.84,
  "two_phase_commit": "COMMITTED"
}
```

---

## 5. `DELETE /api/v1/jobs/{job_id}`
- Jika job `PENDING` atau `RUNNING`: membatalkan eksekusi → status menjadi `CANCELLED`.
- Jika job terminal (`SUCCEEDED`, `FAILED`, `CANCELLED`): menghapus rekaman job dan mengevakuasi dari L1 edge cache Gateway.

**200 OK**
```json
{
  "job_id": "job-20261130-001",
  "action": "cancelled",
  "status": "CANCELLED"
}
```

---

## 6. `GET /api/v1/users/{user_id}/recommendations?limit=10`
Query `limit`: `1..50` (default `10`).

**200 OK**
```json
{
  "user_id": "u-101",
  "limit": 10,
  "model_version": "v3",
  "source": "edge",
  "latency_ms": 2.4,
  "cold_start": false,
  "anchor_item": {
    "item_id": "i-014",
    "title": "Orbital Horizon",
    "rating": 5
  },
  "rated_items": [
    { "item_id": "i-014", "title": "Orbital Horizon", "category": "Sci-Fi" }
  ],
  "recommendations": [
    {
      "rank": 1,
      "item_id": "i-088",
      "title": "Solaris Protocol",
      "category": "Sci-Fi",
      "year": 2024,
      "score": 0.9421,
      "reason": "Mirip dengan Orbital Horizon (sim 0.94)",
      "chord_key": "m:v3:i:i-088"
    }
  ],
  "because_you_liked": [
    {
      "item_id": "i-088",
      "title": "Solaris Protocol",
      "category": "Sci-Fi",
      "year": 2024,
      "score": 0.9421,
      "reason": "Tetangga teratas dari Orbital Horizon"
    }
  ],
  "popular": [
    {
      "item_id": "i-001",
      "title": "The Meridian Signal",
      "category": "Thriller",
      "year": 2025,
      "score": 0.8800,
      "reason": "Item paling populer di katalog"
    }
  ]
}
```
> Nilai `source` harus salah satu dari `"edge"` (L1 Gateway), `"lease"` (L2 Block Cache), atau `"chord"` (Chord DHT Lookup).
