# Panduan Deployment, Port Firewall, & Demo 4 Laptop

## 1. Daftar Port & Aturan Firewall
Setiap node cukup membuka **1 port TCP** (gRPC), dan Gateway membuka **1 port TCP** (HTTP) + 1 port callback gRPC opsional:

| Peran | Flag Default | Port Default | Keterangan |
| :--- | :--- | :--- | :--- |
| **Master** | `--listen :9000` | `TCP 9000` | Menerima pendaftaran worker, heartbeat, dan job RPC |
| **Worker 1..4** | `--listen :9001` | `TCP 9001` (dst.) | Melayani `WorkerService`, `ChordService`, dan standby `MasterService` |
| **Gateway** | `--http :8080` | `TCP 8080` | Melayani REST `/api/v1/*` dan Web UI statis `/` |
| **Gateway Callback** | `--callback-listen :0` | Ephemeral TCP | Menerima callback invalidasi lease dari primary Chord |

**Firewall (Windows / macOS / Linux):**
Izinkan trafik masuk TCP pada port `8080` dan `9000–9010` di profil jaringan **Private/LAN** (tanpa koneksi internet).

## 2. Build Biner Lintas OS
```bash
make build-all
# Menghasilkan biner statis di dist/:
# - cocok-linux-amd64
# - cocok-linux-arm64
# - cocok-darwin-amd64
# - cocok-darwin-arm64
# - cocok-windows-amd64.exe
```

## 3. Menjalankan Cluster di 4 Laptop (LAN)
Misalkan IP LAN Laptop A adalah `192.168.1.10`:

1. **Laptop A (Master + Worker 1 + Gateway):**
   ```bash
   ./cocok master --listen :9000 --advertise 192.168.1.10:9000
   ./cocok worker --id worker-1 --listen :9001 --advertise 192.168.1.10:9001 --join 192.168.1.10:9000 --attr zone=lab-a --attr memory_gb=16
   ./cocok gateway --http :8080 --master 192.168.1.10:9000 --peers 192.168.1.10:9001
   ```
2. **Laptop B (Worker 2):**
   ```bash
   ./cocok worker --id worker-2 --listen :9001 --join 192.168.1.10:9000 --attr zone=lab-a --attr memory_gb=8
   ```
3. **Laptop C (Worker 3):**
   ```bash
   ./cocok worker --id worker-3 --listen :9001 --join 192.168.1.10:9000 --attr zone=lab-b --attr memory_gb=8
   ```
4. **Laptop D (Worker 4):**
   ```bash
   ./cocok worker --id worker-4 --listen :9001 --join 192.168.1.10:9000 --attr zone=lab-b --attr memory_gb=16
   ```

Buka browser di `http://192.168.1.10:8080`.

## 4. Mode Cadangan (`local`) & Benchmark
- **Mode 1 Proses (`local`):**
  ```bash
  ./cocok local --http :8080 --workers 4
  ```
- **Benchmark Latensi & Speedup (`bench`):**
  ```bash
  ./cocok bench --users 20000 --items 4000 --k 20
  ```

## 5. Dataset Opsional MovieLens 1M
Jika ingin menggunakan data MovieLens 1M (diunduh mandiri karena lisensi GroupLens), jalankan job `train` dengan `source="movielens"` dan `dataset_path="/path/ke/ratings.dat"`.
