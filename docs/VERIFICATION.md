# Matriks Pembuktian Kebutuhan (FR-01 – FR-14 & NFR-01 – NFR-04)

| ID | Kebutuhan | Implementasi Kode | Uji Otomatis / Bukti |
| :--- | :--- | :--- | :--- |
| **FR-01** | REST API `/api/v1`, `problem+json`, `ETag`/`304`, validasi | `internal/gateway/gateway.go` | `TestFullE2ERESTTrainingCacheFaultsAndBullyElection` |
| **FR-02** | Protobuf IDL (`buf`), `at-most-once` & `at-least-once`, CRC32C, pass-by-copying | `proto/cocok/v1/cocok.proto`, `internal/rpc/*`, `internal/wire/*` | `TestMethodSemanticsCompleteness`, `TestAtMostOnceLostReplyCreatesSingleJob`, `TestCRC32CCorruptionTriggersRetry` |
| **FR-03** | Pustaka MPI Go (`Isend/Irecv/Wait`, `Bcast/Scatter/Alltoall/Gather/Reduce/Barrier`) | `internal/mpi/mpi.go`, `internal/mpi/transport_grpc.go` | `TestRingNonBlockingSizes1To8`, `TestCollectives` |
| **FR-04** | Job `train` paralel (Ring All-Pairs) = sekuensial, akurasi klaster $\ge 70\%$ | `internal/job/cf.go`, `internal/job/dataset.go` | `TestParallelCFMatchesSequentialForP1To4`, `TestSyntheticClusterRecommendationQuality` |
| **FR-05** | Chord DHT 32-bit (konfigurabel $m$), finger table $O(\log N)$, stabilisasi | `internal/chord/node.go`, `internal/naming/naming.go` | `TestTextbookChordM4`, `TestLogarithmicHopGrowthForN4To32` |
| **FR-06** | Penyajian rekomendasi online dari DHT + fallback item populer | `internal/gateway/gateway.go` | `TestFullE2ERESTTrainingCacheFaultsAndBullyElection` |
| **FR-07** | Antrean FIFO, seleksi worker atribut, retry 3 attempt, pembatalan | `internal/master/master.go`, `internal/naming/naming.go` | `TestLinearMatcherAttributes`, `TestCentralizedMutualExclusionAndFIFOQueue`, `TestFullE2ERESTTrainingCacheFaultsAndBullyElection` |
| **FR-08** | L1 Edge cache & L2 Block cache (LRU Stack Property, lease, callback, check-on-use) | `internal/cache/cache.go`, `internal/chord/client.go` | `TestLRUStackProperty`, `TestBlockCacheLeaseCallbackAndCheckOnUse`, `TestReplicationFailoverRecoveryAndLeaseInvalidation` |
| **FR-09** | Web UI statis tersemat di biner (`GET /`) | `fe/embed.go`, `fe/index.html`, `internal/gateway/gateway.go`, `internal/web/embed.go` | `TestFullE2ERESTTrainingCacheFaultsAndBullyElection` + uji biner dari direktori kosong |
| **FR-10** | Tahap A MapReduce (`Alltoall` shuffle) + uji hitung-kata | `internal/job/mapreduce.go`, `internal/job/cf.go` | `TestMapReduceWordCount`, `TestParallelCFMatchesSequentialForP1To4` |
| **FR-11** | Cristian/NTP 4-timestamp offset & RTT, Lamport & Vector clock, mutual exclusion terpusat | `internal/sync/clocks.go`, `internal/rpc/interceptors.go`, `internal/master/master.go` | `TestEstimateRTTAndOffsetWithArtificiallySkewedClock`, `TestLamportClockOrdering`, `TestVectorClockCausalityAndConcurrency`, `TestCentralizedMutualExclusionAndFIFOQueue` |
| **FR-12** | Bully election saat master mati, acting master & failover gateway | `internal/worker/worker.go`, `internal/master/master.go`, `internal/gateway/gateway.go` | `TestFullE2ERESTTrainingCacheFaultsAndBullyElection` |
| **FR-13** | Replikasi Primary-Backup $R=2$ sinkron, baca fallback ke backup, pemulihan replika | `internal/chord/node.go`, `internal/chord/client.go` | `TestReplicationFailoverRecoveryAndLeaseInvalidation` |
| **FR-14** | Publikasi 2PC (`Prepare` -> `Reduce(Min)` -> `Commit`/`Abort`) | `internal/job/cf.go` | `TestTwoPhaseCommitAbortPreservesOldModel` |
| **NFR-01** | Latensi penyajian p95 $< 100\text{ ms}$ | `internal/gateway/gateway.go`, `cmd/cocok/main.go` | `cocok bench` |
| **NFR-02** | Ketahanan duplicate filtering, crash worker, master mati tetap layani baca | `internal/rpc/*`, `internal/master/*`, `internal/gateway/*` | `TestAtMostOnceLostReplyCreatesSingleJob`, `TestFullE2ERESTTrainingCacheFaultsAndBullyElection` |
| **NFR-03** | Speedup pelatihan $P=4$ vs $P=1$ | `internal/job/cf.go`, `cmd/cocok/main.go` | `cocok bench` (4.000 item, 20.000 pengguna) |
| **NFR-04** | Satu biner statis (`CGO_ENABLED=0`) lintas OS, CI `-race`, linter, ADR | `Makefile`, `.github/workflows/ci.yml`, `docs/ADR.md` | CI workflow + `go vet` + cross-compile 5 target |
