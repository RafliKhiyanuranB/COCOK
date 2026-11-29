# Kontrak REST API v1 — COCOK

Dokumen ini mendefinisikan kontrak payload JSON aktual antara Frontend (`fe/`) dan Backend Gateway Go ([`internal/gateway/gateway.go`](../internal/gateway/gateway.go)), berdasarkan [PRD.md §4](../docs/PRD.md#L144-L155).

## Konvensi Umum
- Base path: `/api/v1`
- Format payload: `application/json`
- Format error: `application/problem+json` (RFC 9457):
  ```json
  {
    "type": "https://cocok.local/problems/invalid-limit",
    "title": "Invalid Limit",
    "status": 400,
    "detail": "limit must be an integer between 1 and 50",
    "instance": "/api/v1/users/user-00001/recommendations"
  }
  ```

---

## 1. `GET /healthz`
**200 OK**
```json
{
  "status": "ok"
}
```

---

## 2. `GET /api/v1/cluster`
Snapshot worker, ukuran ring Chord, status master/acting master, max clock offset, dan ringkasan model aktif (`model:current`).

**200 OK**
```json
{
  "master_id": "master-local",
  "master_addr": "127.0.0.1:50000",
  "master_role": "NODE_ROLE_MASTER",
  "ring_size": 4,
  "max_clock_offset_ms": 0.45,
  "current_model": {
    "version": "v1",
    "num_items": 150,
    "num_users": 300,
    "total_ratings": 3600,
    "top_k": 15,
    "num_workers": 4,
    "pairs_compared": 11175
  },
  "workers": [
    {
      "worker_id": "worker-1",
      "chord_id": 472555280,
      "grpc_addr": "127.0.0.1:50001",
      "status": "WORKER_STATUS_ALIVE",
      "role": "NODE_ROLE_WORKER",
      "attributes": {
        "zone": "local-1"
      },
      "rtt_ms": 0.4,
      "clock_offset_ms": 0.1,
      "active_tasks": 0
    }
  ]
}
```

---

## 3. `POST /api/v1/jobs`
Mengantrekan job `train` baru ke Master (semantik RPC internal *at-most-once*).
> **Penting:** Decoder JSON server memakai `DisallowUnknownFields()`, sehingga hanya field di bawah ini yang diperbolehkan.

**Request Body**
```json
{
  "job_type": "train",
  "source": "synthetic",
  "seed": 42,
  "num_users": 300,
  "num_items": 150,
  "num_clusters": 5,
  "top_k": 15,
  "max_workers": 0,
  "requirements": ["memory_gb>=8"],
  "throttle_ms": 0,
  "dataset_path": "",
  "inline_ratings": []
}
```

**202 Accepted** (`Location: /api/v1/jobs/{job_id}`)
```json
{
  "job_id": "job-0001",
  "job_type": "train",
  "state": "PENDING",
  "attempt": 1,
  "world_size": 4,
  "created_at": "2026-11-30T05:10:00Z",
  "updated_at": "2026-11-30T05:10:00Z"
}
```

---

## 4. `GET /api/v1/jobs/{job_id}`
Mendukung `If-None-Match` (`ETag`) dan `If-Modified-Since` (`Last-Modified`) → membalas `304 Not Modified` bila belum berubah.

**200 OK**
```json
{
  "job_id": "job-0001",
  "job_type": "train",
  "state": "SUCCEEDED",
  "attempt": 1,
  "world_size": 4,
  "result": {
    "model_version": "v1",
    "pairs_compared": 11175,
    "co_rated_pairs": 4200,
    "total_ratings": 3600,
    "num_workers": 4,
    "duration_ms": 140,
    "committed": true,
    "phase_a_ms": 35,
    "phase_b_ms": 95
  },
  "error": "",
  "created_at": "2026-11-30T05:10:00Z",
  "updated_at": "2026-11-30T05:10:01Z",
  "completed_at": "2026-11-30T05:10:01Z"
}
```

---

## 5. `DELETE /api/v1/jobs/{job_id}`
- Jika job `PENDING` atau `RUNNING`: membatalkan eksekusi (`cancelled: true`, `final_state: "CANCELLED"`).
- Jika job terminal (`SUCCEEDED`, `FAILED`, `CANCELLED`): menghapus rekaman job (`deleted: true`, `cancelled: false`) dan mengevakuasi dari L1 edge cache Gateway.

**200 OK**
```json
{
  "deleted": true,
  "cancelled": true,
  "final_state": "CANCELLED"
}
```

---

## 6. `GET /api/v1/users/{user_id}/recommendations?limit=10`
Query `limit`: `1..50` (default `10`).

**200 OK**
```json
{
  "user_id": "user-00001",
  "model_version": "v1",
  "source": "edge",
  "latency_ms": 1.25,
  "cold_start": false,
  "recommendations": [
    {
      "item_id": "item-00006",
      "title": "Rahasia Harmoni #6",
      "category": "Sci-Fi",
      "score": 4.721,
      "reason": "Mirip dengan Cahaya Nusantara #1"
    }
  ],
  "because_you_liked": {
    "anchor_item_id": "item-00001",
    "anchor_title": "Cahaya Nusantara #1",
    "items": [
      {
        "item_id": "item-00006",
        "title": "Rahasia Harmoni #6",
        "category": "Sci-Fi",
        "score": 0.912,
        "reason": "Kemiripan 0.91 dengan Cahaya Nusantara #1"
      }
    ]
  },
  "popular": [
    {
      "item_id": "item-00010",
      "title": "Bintang Waktu #10",
      "category": "Aksi",
      "score": 4.85,
      "reason": "Sedang populer (24 rating)"
    }
  ]
}
```
> Nilai `source` adalah `"edge"` (L1 Gateway), `"lease"` (L2 Block Cache), atau `"chord"` (Chord DHT Lookup).
