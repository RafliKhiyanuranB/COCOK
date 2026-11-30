/**
 * Modul Simulator Backend COCOK (Mode Offline / Demo Browser).
 * Memodelkan perilaku 4 laptop (Master + 3 Worker), Chord DHT 32-bit (R=2),
 * cache berlapis (L1 Edge TTL 5s & L2 Lease 10s), job training MPI + 2PC,
 * serta log peristiwa dengan timestamp Lamport dan Vector Clock.
 */
(function (global) {
  'use strict';

  /** Katalog item sintetis bergaya MovieLens dengan kelompok selera (kategori). */
  var CATALOG = [
    { id: 'i-014', title: 'Orbital Horizon', category: 'Sci-Fi', year: 2025, basePop: 0.91 },
    { id: 'i-088', title: 'Solaris Protocol', category: 'Sci-Fi', year: 2024, basePop: 0.89 },
    { id: 'i-005', title: 'Quantum Drift', category: 'Sci-Fi', year: 2025, basePop: 0.86 },
    { id: 'i-019', title: 'Kepler Relay', category: 'Sci-Fi', year: 2023, basePop: 0.82 },
    { id: 'i-042', title: 'Echoes of Titan', category: 'Sci-Fi', year: 2024, basePop: 0.79 },
    { id: 'i-021', title: 'Paper Lanterns', category: 'Drama', year: 2024, basePop: 0.88 },
    { id: 'i-027', title: 'Autumn Harbor', category: 'Drama', year: 2023, basePop: 0.84 },
    { id: 'i-053', title: 'Glass Courtyard', category: 'Drama', year: 2025, basePop: 0.81 },
    { id: 'i-064', title: 'Letters from Solo', category: 'Drama', year: 2024, basePop: 0.78 },
    { id: 'i-072', title: 'Winter Meridian', category: 'Drama', year: 2022, basePop: 0.75 },
    { id: 'i-031', title: 'Night Ledger', category: 'Thriller', year: 2025, basePop: 0.93 },
    { id: 'i-035', title: 'Silent Relay', category: 'Thriller', year: 2024, basePop: 0.87 },
    { id: 'i-001', title: 'The Meridian Signal', category: 'Thriller', year: 2025, basePop: 0.95 },
    { id: 'i-091', title: 'Zero Quorum', category: 'Thriller', year: 2024, basePop: 0.83 },
    { id: 'i-048', title: 'Cold Checksum', category: 'Thriller', year: 2023, basePop: 0.77 },
    { id: 'i-060', title: 'Ring Topology', category: 'Documentary', year: 2025, basePop: 0.85 },
    { id: 'i-067', title: 'The Lamport Papers', category: 'Documentary', year: 2024, basePop: 0.80 },
    { id: 'i-079', title: 'Packet Across LAN', category: 'Documentary', year: 2023, basePop: 0.74 }
  ];

  /** Profil pengguna preset; user di luar daftar ini akan masuk ke jalur cold-start. */
  var USER_PROFILES = {
    'u-101': {
      anchor: { item_id: 'i-014', title: 'Orbital Horizon', rating: 5 },
      rated: ['i-014', 'i-005'],
      preferredCategories: ['Sci-Fi', 'Documentary']
    },
    'u-204': {
      anchor: { item_id: 'i-021', title: 'Paper Lanterns', rating: 5 },
      rated: ['i-021', 'i-027'],
      preferredCategories: ['Drama', 'Documentary']
    },
    'u-318': {
      anchor: { item_id: 'i-031', title: 'Night Ledger', rating: 5 },
      rated: ['i-031', 'i-035'],
      preferredCategories: ['Thriller', 'Sci-Fi']
    }
  };

  /**
   * Membuat daftar awal 4 node worker pada satu subnet LAN beserta atribut perangkatnya.
   * @returns {Array<Object>} Daftar objek worker awal.
   */
  function createInitialWorkers() {
    return [
      {
        id: 'node-1',
        chord_id: '0x1c2a9f10',
        address: '192.168.1.10:9001',
        status: 'alive',
        is_master: true,
        is_acting_master: false,
        rtt_ms: 0.4,
        clock_offset_ms: 0.0,
        last_heartbeat_at: new Date().toISOString(),
        attributes: { cpu_cores: 8, memory_gb: 16, os: 'windows', arch: 'amd64', zone: 'lab-a' }
      },
      {
        id: 'node-2',
        chord_id: '0x5a8e1104',
        address: '192.168.1.11:9001',
        status: 'alive',
        is_master: false,
        is_acting_master: false,
        rtt_ms: 1.8,
        clock_offset_ms: 2.1,
        last_heartbeat_at: new Date().toISOString(),
        attributes: { cpu_cores: 8, memory_gb: 16, os: 'linux', arch: 'amd64', zone: 'lab-a' }
      },
      {
        id: 'node-3',
        chord_id: '0x9f33d4b8',
        address: '192.168.1.12:9001',
        status: 'alive',
        is_master: false,
        is_acting_master: false,
        rtt_ms: 2.4,
        clock_offset_ms: -1.4,
        last_heartbeat_at: new Date().toISOString(),
        attributes: { cpu_cores: 6, memory_gb: 8, os: 'darwin', arch: 'arm64', zone: 'lab-a' }
      },
      {
        id: 'node-4',
        chord_id: '0xdc7702e1',
        address: '192.168.1.13:9001',
        status: 'alive',
        is_master: false,
        is_acting_master: false,
        rtt_ms: 3.1,
        clock_offset_ms: 4.5,
        last_heartbeat_at: new Date().toISOString(),
        attributes: { cpu_cores: 4, memory_gb: 8, os: 'linux', arch: 'amd64', zone: 'lab-b' }
      }
    ];
  }

  /** State internal simulator in-memory (pengganti state Gateway, Master, dan Chord DHT). */
  var state = {
    startedAt: Date.now(),
    modelVersionNum: 3,
    activeModel: {
      version: 'v3',
      committed_at: new Date(Date.now() - 180000).toISOString(),
      seed: 42,
      k_neighbors: 20,
      num_users: 2000,
      num_items: 500,
      num_workers: 4,
      chord_key: 'model:current'
    },
    master: {
      node_id: 'node-1',
      address: '192.168.1.10:9000',
      role: 'master',
      term_epoch: 1,
      active_job_id: null,
      alive: true,
      election_in_progress: false
    },
    workers: createInitialWorkers(),
    jobs: [],
    jobSeq: 0,
    lamport: 100,
    vectorClock: { 'node-1': 10, 'node-2': 8, 'node-3': 8, 'node-4': 7 },
    edgeCache: {},       // L1 Edge Cache di Gateway (TTL 5 detik)
    blockLeaseCache: {}, // L2 Block Cache di Worker (Lease 10 detik)
    dedupTable: {},      // Tabel deduplikasi RPC at-most-once
    electionTimer: null
  };

  /**
   * Membentuk objek error standar RFC 9457 (application/problem+json).
   * @param {number} status - Kode status HTTP.
   * @param {string} title - Ringkasan singkat error.
   * @param {string} detail - Penjelasan detail penyebab error.
   * @param {string} instance - Path endpoint yang bermasalah.
   * @param {string} typeSlug - Akhiran URI tipe masalah.
   * @returns {Object} Objek error problem+json.
   */
  function makeProblem(status, title, detail, instance, typeSlug) {
    return {
      isProblem: true,
      type: 'https://cocok.local/problems/' + (typeSlug || 'request-error'),
      title: title,
      status: status,
      detail: detail,
      instance: instance
    };
  }

  /**
   * Membuat salinan dalam (deep clone) agar pemanggil UI tidak mengubah state simulator secara langsung.
   * @param {*} obj - Nilai atau objek yang akan disalin.
   * @returns {*} Salinan baru.
   */
  function clone(obj) {
    return JSON.parse(JSON.stringify(obj));
  }

  /**
   * Mencatat satu event log terstruktur dengan cap waktu Lamport dan Vector Clock pada job.
   * @param {Object} job - Objek job target.
   * @param {string} actor - Node pengirim/pencatat peristiwa.
   * @param {string} message - Deskripsi peristiwa RPC/MPI/2PC.
   */
  function appendJobEvent(job, actor, message) {
    state.lamport += 1;
    state.vectorClock[actor] = (state.vectorClock[actor] || 0) + 1;
    if (!job.events) job.events = [];
    job.events.push({
      lamport_ts: state.lamport,
      vector_clock: clone(state.vectorClock),
      node_id: actor,
      message: message,
      at: new Date().toISOString()
    });
    if (job.events.length > 24) {
      job.events = job.events.slice(-24);
    }
  }

  /**
   * Memecah string predikat requirements (dipisah koma) menjadi array bersih.
   * @param {string} raw - String input seperti "memory_gb>=8, os=linux".
   * @returns {Array<string>} Daftar predikat.
   */
  function parseRequirements(raw) {
    if (!raw || !raw.trim()) return [];
    return raw.split(',').map(function (s) { return s.trim(); }).filter(Boolean);
  }

  /**
   * Mengevaluasi apakah satu worker hidup memenuhi sebuah predikat atribut (>= atau =).
   * @param {Object} worker - Data worker.
   * @param {string} req - Satu predikat atribut.
   * @returns {boolean} True bila worker memenuhi syarat.
   */
  function workerMatchesReq(worker, req) {
    if (worker.status !== 'alive') return false;
    var geIdx = req.indexOf('>=');
    if (geIdx !== -1) {
      var k = req.slice(0, geIdx).trim();
      var v = Number(req.slice(geIdx + 2).trim());
      return Number(worker.attributes[k]) >= v;
    }
    var eqIdx = req.indexOf('=');
    if (eqIdx !== -1) {
      var ek = req.slice(0, eqIdx).trim();
      var ev = req.slice(eqIdx + 1).trim();
      return String(worker.attributes[ek]) === ev;
    }
    return true;
  }

  /**
   * Memilih worker hidup yang lolos semua predikat requirements hingga batas maxWorkers.
   * @param {Array<string>} reqs - Daftar predikat.
   * @param {number} maxWorkers - Batas maksimum worker (P).
   * @returns {Array<Object>} Daftar worker terpilih.
   */
  function selectWorkers(reqs, maxWorkers) {
    var matched = state.workers.filter(function (w) {
      return reqs.every(function (r) { return workerMatchesReq(w, r); });
    });
    return matched.slice(0, maxWorkers);
  }

  /**
   * Menghasilkan variasi skor deterministik berbasis seed model dan ID item.
   * Digunakan agar retraining dengan seed berbeda terlihat mengubah urutan/skor rekomendasi.
   * @param {number} seed - Seed pelatihan model aktif.
   * @param {string} itemId - ID item katalog.
   * @returns {number} Nilai variasi kecil (0.000 - 0.089).
   */
  function seededJitter(seed, itemId) {
    var h = seed * 31;
    for (var i = 0; i < itemId.length; i++) {
      h = (h * 33 + itemId.charCodeAt(i)) % 997;
    }
    return (h % 90) / 1000;
  }

  /**
   * Mencari judul item dari katalog berdasarkan item_id.
   * @param {string} itemId - ID item.
   * @returns {Object} Metadata item ringkas.
   */
  function lookupItemMeta(itemId) {
    var found = CATALOG.find(function (c) { return c.id === itemId; });
    return found ? { item_id: found.id, title: found.title, category: found.category } : { item_id: itemId, title: itemId, category: 'Item' };
  }

  /**
   * Menyusun payload respons GET /api/v1/users/{id}/recommendations.
   * Mengeluarkan item yang sudah pernah dinilai user dan memakai item populer jika cold-start.
   * @param {string} userId - ID pengguna target.
   * @param {number} limit - Batas item maksimum yang diminta.
   * @param {string} sourceLabel - Lapisan sumber data ('edge', 'lease', atau 'chord').
   * @param {number} latencyMs - Simulasi latensi dalam milidetik.
   * @returns {Object} Respons JSON rekomendasi lengkap.
   */
  function buildRecommendationPayload(userId, limit, sourceLabel, latencyMs) {
    var model = state.activeModel;
    var profile = USER_PROFILES[userId] || null;
    var coldStart = !profile;
    var seed = model.seed || 42;
    var ver = model.version;

    // Daftar item populer global dari kunci m:<versi>:popular
    var popularList = CATALOG.slice().sort(function (a, b) {
      return b.basePop - a.basePop;
    }).slice(0, Math.min(limit, 8)).map(function (item, idx) {
      return {
        rank: idx + 1,
        item_id: item.id,
        title: item.title,
        category: item.category,
        year: item.year,
        score: Number((item.basePop - idx * 0.008).toFixed(4)),
        reason: 'Populer global pada model ' + ver,
        chord_key: 'm:' + ver + ':popular'
      };
    });

    var recommendations = [];
    var becauseYouLiked = [];
    var ratedItems = [];

    if (coldStart) {
      // Pengguna baru tanpa riwayat rating langsung diberi daftar populer
      recommendations = popularList.slice(0, limit).map(function (item, idx) {
        return Object.assign({}, item, {
          rank: idx + 1,
          reason: 'Fallback item populer (pengguna baru / cold-start)'
        });
      });
    } else {
      ratedItems = profile.rated.map(lookupItemMeta);

      // Filter item yang sudah dinilai lalu hitung skor kemiripan item-based CF
      var candidates = CATALOG.filter(function (item) {
        return profile.rated.indexOf(item.id) === -1;
      }).map(function (item) {
        var catBoost = profile.preferredCategories.indexOf(item.category) !== -1 ? 0.14 : -0.12;
        var rawScore = Math.min(0.985, Math.max(0.42, item.basePop + catBoost + seededJitter(seed, item.id) - 0.04));
        var isAnchorMatch = item.category === (profile.preferredCategories[0] || '');
        return {
          item_id: item.id,
          title: item.title,
          category: item.category,
          year: item.year,
          score: Number(rawScore.toFixed(4)),
          reason: isAnchorMatch
            ? 'Mirip dengan ' + profile.anchor.title + ' (cosine ' + rawScore.toFixed(2) + ')'
            : 'Kolaboratif lintas pengguna pada versi ' + ver,
          chord_key: 'm:' + ver + ':i:' + item.id
        };
      });

      candidates.sort(function (a, b) { return b.score - a.score; });
      recommendations = candidates.slice(0, limit).map(function (c, idx) {
        return Object.assign({ rank: idx + 1 }, c);
      });

      becauseYouLiked = recommendations.filter(function (r) {
        return r.category === profile.preferredCategories[0];
      }).slice(0, 6);
    }

    return {
      user_id: userId,
      limit: limit,
      model_version: ver,
      source: sourceLabel,
      latency_ms: Number(latencyMs.toFixed(2)),
      cold_start: coldStart,
      anchor_item: profile ? profile.anchor : null,
      rated_items: ratedItems,
      recommendations: recommendations,
      because_you_liked: becauseYouLiked,
      popular: popularList
    };
  }

  /**
   * Memperbarui timestamp heartbeat dan fluktuasi kecil RTT pada worker yang masih hidup.
   */
  function tickClusterTelemetry() {
    var now = new Date().toISOString();
    state.workers.forEach(function (w) {
      if (w.status === 'alive') {
        w.last_heartbeat_at = now;
        var base = w.is_master || w.is_acting_master ? 0.4 : (w.id === 'node-2' ? 1.8 : w.id === 'node-3' ? 2.4 : 3.1);
        w.rtt_ms = Number((base + (Math.random() * 0.4 - 0.2)).toFixed(2));
      }
    });
  }

  /**
   * Memajukan eksekusi job training yang sedang RUNNING (MapReduce -> Ring All-Pairs -> 2PC)
   * serta menjalankan job PENDING berikutnya secara antrean FIFO (mutual exclusion).
   */
  function advanceRunningJobs() {
    var activeJob = state.jobs.find(function (j) { return j.status === 'RUNNING'; });
    if (!activeJob) {
      var pending = state.jobs.find(function (j) { return j.status === 'PENDING'; });
      if (pending && state.master.alive) {
        startJobExecution(pending);
      }
      return;
    }

    if (activeJob._simStep === undefined) activeJob._simStep = 0;
    var nowMs = Date.now();
    var stepInterval = Math.max(200, Number(activeJob.params.throttle_ms) || 400);
    if (nowMs - activeJob._lastTickMs < stepInterval) return;

    activeJob._lastTickMs = nowMs;
    activeJob._simStep += 1;

    var step = activeJob._simStep;
    var rank0Node = activeJob.ranks[0] ? activeJob.ranks[0].worker_id : state.master.node_id;

    // Simulasi worker crash di tengah attempt 1 untuk membuktikan retry & penjadwalan ulang
    if (activeJob._faults.workerCrash && activeJob.attempt === 1 && step === 4) {
      var victimId = activeJob.ranks.length > 1 ? activeJob.ranks[activeJob.ranks.length - 1].worker_id : null;
      if (victimId) {
        var victim = state.workers.find(function (w) { return w.id === victimId; });
        if (victim) victim.status = 'dead';
        appendJobEvent(activeJob, state.master.node_id, 'Deteksi crash: ' + victimId + ' gagal 3 heartbeat; attempt 1 dibatalkan');
      }
      var survivors = selectWorkers(parseRequirements(activeJob.params.requirements_raw), activeJob.params.max_workers);
      if (survivors.length === 0) {
        failJob(activeJob, 'Semua worker yang memenuhi requirements mati saat eksekusi.');
        return;
      }
      activeJob.attempt += 1;
      activeJob._simStep = 1;
      activeJob.phase = 'MAP_REDUCE';
      activeJob.progress_pct = 12;
      activeJob.ranks = survivors.map(function (w, idx) {
        return {
          rank: idx,
          worker_id: w.id,
          stage: 'MAP_REDUCE',
          round: 0,
          total_rounds: Math.max(1, survivors.length - 1),
          progress_pct: 12,
          lamport_ts: state.lamport + idx,
          status: 'RUNNING'
        };
      });
      appendJobEvent(activeJob, state.master.node_id, 'Reschedule attempt ' + activeJob.attempt + '/3 pada ' + survivors.length + ' worker hidup');
      bumpEtag(activeJob);
      return;
    }

    if (step <= 2) {
      // Tahap A: MapReduce (Bcast, Scatter, Alltoall, Reduce)
      activeJob.phase = 'MAP_REDUCE';
      var pctA = step === 1 ? 18 : 35;
      activeJob.progress_pct = pctA;
      appendJobEvent(
        activeJob,
        rank0Node,
        step === 1
          ? 'Tahap A (MapReduce): Bcast parameter & Scatter split ke ' + activeJob.ranks.length + ' rank'
          : 'Tahap A (MapReduce): Alltoall shuffle partisi hash & Reduce vektor item'
      );
      updateRanks(activeJob, 'MAP_REDUCE', 0, pctA);
    } else if (step <= 5) {
      // Tahap B: Ring All-Pairs non-blocking (P-1 putaran)
      activeJob.phase = 'RING_ALL_PAIRS';
      var roundNum = step - 2;
      var pctB = 35 + Math.round((roundNum / 3) * 45);
      activeJob.progress_pct = pctB;
      var senderNode = activeJob.ranks[roundNum % activeJob.ranks.length].worker_id;
      appendJobEvent(
        activeJob,
        senderNode,
        'Tahap B (Ring All-Pairs) putaran ' + roundNum + ': Isend/Irecv non-blocking & hitung cosine similarity'
      );
      updateRanks(activeJob, 'RING_ALL_PAIRS', roundNum, pctB);
    } else if (step === 6) {
      // Tahap Publikasi 2PC Fase Prepare & Voting Reduce(Min)
      activeJob.phase = 'TWO_PHASE_COMMIT';
      activeJob.progress_pct = 90;
      appendJobEvent(activeJob, rank0Node, '2PC Prepare: tulis kunci berversi m:<versi>:* ke Chord & kumpulkan suara Reduce(Min)');
      updateRanks(activeJob, 'TWO_PHASE_COMMIT', activeJob.ranks.length - 1, 90);
    } else {
      // Penyelesaian Fase Commit atau Abort
      if (activeJob._faults.abort2pc) {
        activeJob.status = 'FAILED';
        activeJob.phase = 'TWO_PHASE_COMMIT';
        activeJob.progress_pct = 92;
        appendJobEvent(activeJob, rank0Node, '2PC Abort: suara TIDAK diterima, versi bertahap dibuang & model lama dipertahankan');
        activeJob.result = {
          model_version: state.activeModel.version + ' (tidak berubah)',
          duration_ms: Date.now() - activeJob._startedAtMs,
          pairs_compared: 0,
          pairs_with_corater: 0,
          total_ratings: 0,
          taste_group_hit_rate: 0,
          two_phase_commit: 'ABORTED'
        };
        activeJob.error = makeProblem(
          500,
          '2PC Prepare Aborted',
          'Rank melaporkan suara TIDAK pada fase Prepare. Model lama (' + state.activeModel.version + ') tetap dipertahankan.',
          '/api/v1/jobs/' + activeJob.job_id,
          'two-phase-commit-aborted'
        );
        updateRanks(activeJob, 'ABORTED', activeJob.ranks.length - 1, 92, 'FAILED');
        state.master.active_job_id = null;
        bumpEtag(activeJob);
        return;
      }

      // Commit sukses: naikkan versi model:current & invalidasi cache via callback
      state.modelVersionNum += 1;
      var newVer = 'v' + state.modelVersionNum;
      var numUsers = activeJob.params.num_users || 2000;
      var numItems = activeJob.params.num_items || 500;
      var pairsTotal = Math.round((numItems * (numItems - 1)) / 2);
      var pCount = Math.max(1, activeJob.ranks.length);

      // Modelkan speedup realistis P=4 dibanding P=1 sesuai hukum Amdahl untuk demo
      var rawElapsed = Math.max(300, Date.now() - activeJob._startedAtMs);
      var simulatedSpeedupFactor = pCount === 1 ? 1.85 : (pCount === 2 ? 1.25 : 1.0);

      state.activeModel = {
        version: newVer,
        committed_at: new Date().toISOString(),
        seed: activeJob.params.seed,
        k_neighbors: activeJob.params.k,
        num_users: numUsers,
        num_items: numItems,
        num_workers: pCount,
        chord_key: 'model:current'
      };

      // Invalidasi callback saat kunci model:current ditimpa
      state.edgeCache = {};
      state.blockLeaseCache = {};

      appendJobEvent(activeJob, rank0Node, '2PC Commit: model:current -> ' + newVer + '; callback invalidasi L1/L2 dikirim');
      activeJob.status = 'SUCCEEDED';
      activeJob.phase = 'COMMITTED';
      activeJob.progress_pct = 100;
      updateRanks(activeJob, 'COMMITTED', Math.max(0, pCount - 1), 100, 'SUCCEEDED');
      activeJob.result = {
        model_version: newVer,
        duration_ms: Math.round(rawElapsed * simulatedSpeedupFactor),
        pairs_compared: pairsTotal,
        pairs_with_corater: Math.round(pairsTotal * 0.34),
        total_ratings: numUsers * 18,
        taste_group_hit_rate: 0.84,
        two_phase_commit: 'COMMITTED'
      };
      state.master.active_job_id = null;
      bumpEtag(activeJob);
    }
  }

  /**
   * Memperbarui tahap, putaran, persentase progres, dan jam Lamport pada setiap rank worker.
   * @param {Object} job - Objek job aktif.
   * @param {string} stage - Nama tahap saat ini.
   * @param {number} round - Nomor putaran saat ini.
   * @param {number} pct - Persentase progres global (0-100).
   * @param {string} [forceStatus] - Status paksa untuk setiap rank bila terminal.
   */
  function updateRanks(job, stage, round, pct, forceStatus) {
    var totalRounds = Math.max(1, job.ranks.length - 1);
    job.ranks.forEach(function (r, idx) {
      r.stage = stage;
      r.round = Math.min(round, totalRounds);
      r.total_rounds = totalRounds;
      r.progress_pct = Math.min(100, pct + (idx % 2 === 0 ? 0 : -2));
      if (forceStatus) r.status = forceStatus;
      r.lamport_ts = state.lamport + idx;
    });
    bumpEtag(job);
  }

  /**
   * Menandai job sebagai FAILED dan melepaskan kunci mutual exclusion pada Master.
   * @param {Object} job - Objek job yang gagal.
   * @param {string} message - Pesan penyebab kegagalan.
   */
  function failJob(job, message) {
    job.status = 'FAILED';
    job.error = makeProblem(500, 'Job Training Gagal', message, '/api/v1/jobs/' + job.job_id, 'job-failed');
    appendJobEvent(job, state.master.node_id, 'Job gagal: ' + message);
    state.master.active_job_id = null;
    bumpEtag(job);
  }

  /**
   * Menaikkan revisi ETag dan waktu modifikasi job untuk mendukung Conditional GET (304).
   * @param {Object} job - Objek job.
   */
  function bumpEtag(job) {
    job._rev = (job._rev || 0) + 1;
    job.updated_at = new Date().toISOString();
    job._lastModified = new Date().toUTCString();
    job._etag = '"job-' + job.job_id + '-r' + job._rev + '"';
  }

  /**
   * Memulai eksekusi job dengan membentuk communicator terisolasi dan memilih rank worker.
   * @param {Object} job - Job yang akan dijalankan.
   */
  function startJobExecution(job) {
    var workers = selectWorkers(parseRequirements(job.params.requirements_raw), job.params.max_workers);
    if (workers.length === 0) {
      failJob(job, 'Tidak ada worker hidup yang memenuhi requirements: ' + job.params.requirements_raw);
      return;
    }
    job.status = 'RUNNING';
    job.phase = 'MAP_REDUCE';
    job.progress_pct = 5;
    job._startedAtMs = Date.now();
    job._lastTickMs = Date.now();
    job._simStep = 0;
    state.master.active_job_id = job.job_id;
    job.ranks = workers.map(function (w, idx) {
      return {
        rank: idx,
        worker_id: w.id,
        stage: 'MAP_REDUCE',
        round: 0,
        total_rounds: Math.max(1, workers.length - 1),
        progress_pct: 5,
        lamport_ts: state.lamport + idx,
        status: 'RUNNING'
      };
    });
    appendJobEvent(job, state.master.node_id, 'Master mengunci mutex train & StartTask ke ' + workers.length + ' rank MPI');
    bumpEtag(job);
  }

  /**
   * Menjalankan algoritma Bully Election ketika Master tidak terjangkau:
   * worker hidup dengan ID tertinggi dipilih menjadi acting master.
   */
  function runBullyElection() {
    state.master.election_in_progress = false;
    var aliveCandidates = state.workers.filter(function (w) { return w.status === 'alive'; });
    if (aliveCandidates.length === 0) return;

    aliveCandidates.sort(function (a, b) {
      return a.id.localeCompare(b.id);
    });
    var winner = aliveCandidates[aliveCandidates.length - 1];
    state.workers.forEach(function (w) {
      w.is_master = false;
      w.is_acting_master = w.id === winner.id;
    });
    state.master.node_id = winner.id;
    state.master.address = winner.address.replace(':9001', ':9000');
    state.master.role = 'acting_master';
    state.master.term_epoch += 1;
    state.master.alive = true;
  }

  /** Antarmuka publik simulator yang diekspos ke window.COCOK_MOCK. */
  global.COCOK_MOCK = {
    /** Mengembalikan status liveness Gateway simulasi (GET /healthz). */
    getHealth: function () {
      return {
        status: 'ok',
        role: 'gateway (simulator)',
        master_addr: state.master.alive ? state.master.address : 'unreachable',
        uptime_seconds: Math.floor((Date.now() - state.startedAt) / 1000)
      };
    },

    /** Mengembalikan snapshot cluster, ring Chord, model aktif, dan daftar worker (GET /api/v1/cluster). */
    getCluster: function () {
      tickClusterTelemetry();
      advanceRunningJobs();
      var aliveCount = state.workers.filter(function (w) { return w.status === 'alive'; }).length;
      return {
        master: {
          node_id: state.master.node_id,
          address: state.master.address,
          role: state.master.alive ? state.master.role : (state.master.election_in_progress ? 'electing' : 'unreachable'),
          term_epoch: state.master.term_epoch,
          active_job_id: state.master.active_job_id,
          election_in_progress: state.master.election_in_progress
        },
        chord_ring: {
          bits: 32,
          ring_size: aliveCount,
          replication_factor: 2
        },
        active_model: clone(state.activeModel),
        workers: clone(state.workers)
      };
    },

    /**
     * Mengambil rekomendasi top-N dengan simulasi alur L1 Edge -> L2 Block Lease -> Chord DHT.
     * @param {string} userId - ID pengguna.
     * @param {number} limit - Batas item (1..50).
     * @returns {Object} Payload rekomendasi beserta sumber cache dan latensi.
     */
    getRecommendations: function (userId, limit) {
      if (!userId || !String(userId).trim()) {
        throw makeProblem(400, 'User ID Wajib Diisi', 'Parameter user_id tidak boleh kosong.', '/api/v1/users//recommendations', 'invalid-user');
      }
      if (isNaN(limit) || limit < 1 || limit > 50) {
        throw makeProblem(400, 'Limit Tidak Valid', 'Nilai limit harus berada di antara 1 sampai 50.', '/api/v1/users/' + userId + '/recommendations', 'invalid-limit');
      }
      var aliveCount = state.workers.filter(function (w) { return w.status === 'alive'; }).length;
      if (aliveCount === 0) {
        throw makeProblem(503, 'Cluster Chord Tidak Tersedia', 'Seluruh worker DHT dalam kondisi mati.', '/api/v1/users/' + userId + '/recommendations', 'cluster-unavailable');
      }

      var key = userId + '|' + limit + '|' + state.activeModel.version;
      var now = Date.now();

      // Cek L1 Edge Cache (TTL 5 detik)
      var l1 = state.edgeCache[key];
      if (l1 && now - l1.cachedAt < 5000) {
        return buildRecommendationPayload(userId, limit, 'edge', 1.4 + Math.random() * 1.6);
      }

      // Cek L2 Block Lease Cache (Lease 10 detik)
      var l2Key = userId + '|' + state.activeModel.version;
      var l2 = state.blockLeaseCache[l2Key];
      if (l2 && now - l2.cachedAt < 10000) {
        state.edgeCache[key] = { cachedAt: now };
        return buildRecommendationPayload(userId, limit, 'lease', 5.2 + Math.random() * 3.1);
      }

      // Cache miss: lakukan lookup ke cincin Chord DHT lalu hangatkan L2 & L1
      state.blockLeaseCache[l2Key] = { cachedAt: now };
      state.edgeCache[key] = { cachedAt: now };
      return buildRecommendationPayload(userId, limit, 'chord', 16.5 + Math.random() * 9.5);
    },

    /** Mengosongkan L1 Edge Cache saja agar demo transisi ke L2 Lease bisa diuji langsung. */
    evictEdgeCache: function () {
      state.edgeCache = {};
    },

    /** Mengosongkan L1 Edge dan L2 Block Lease sehingga permintaan berikutnya langsung menembus Chord DHT. */
    evictAllCaches: function () {
      state.edgeCache = {};
      state.blockLeaseCache = {};
    },

    /**
     * Mengantrekan job train baru dengan validasi payload & deduplikasi at-most-once.
     * @param {Object} payload - Parameter training job.
     * @param {Object} [opts] - Opsi injeksi kegagalan untuk demo.
     * @returns {Object} Respons 202 Accepted berisi job_id dan Location.
     */
    submitJob: function (payload, opts) {
      opts = opts || {};
      if (!state.master.alive) {
        throw makeProblem(503, 'Master Tidak Terjangkau', 'Master sedang mati dan Bully Election belum selesai.', '/api/v1/jobs', 'master-unreachable');
      }
      if (!payload || payload.k < 1 || payload.max_workers < 1) {
        throw makeProblem(400, 'Parameter Job Tidak Valid', 'Nilai K dan Max Worker minimal 1.', '/api/v1/jobs', 'invalid-job-params');
      }
      if (payload.dataset && payload.dataset.source === 'json') {
        if (!Array.isArray(payload.dataset.ratings_json) || payload.dataset.ratings_json.length === 0) {
          throw makeProblem(400, 'Ratings JSON Kosong', 'Masukkan array JSON ratings minimal 1 entri.', '/api/v1/jobs', 'invalid-ratings-json');
        }
      }

      var reqs = parseRequirements(payload.requirements_raw || '');
      var matching = selectWorkers(reqs, payload.max_workers);
      if (matching.length === 0) {
        throw makeProblem(422, 'Requirements Tidak Terpenuhi', 'Tidak ada worker hidup yang cocok dengan predikat: ' + payload.requirements_raw, '/api/v1/jobs', 'no-matching-workers');
      }

      // Simulasi duplicate filtering RPC at-most-once
      if (opts.idempotencyKey && state.dedupTable[opts.idempotencyKey]) {
        var existing = state.dedupTable[opts.idempotencyKey];
        appendJobEvent(existing, state.master.node_id, 'Duplicate filter RPC: retry SubmitJob ditahan (tetap 1 job)');
        bumpEtag(existing);
        return {
          job_id: existing.job_id,
          status: existing.status,
          created_at: existing.created_at,
          location: '/api/v1/jobs/' + existing.job_id,
          dedup_replayed: true
        };
      }

      state.jobSeq += 1;
      var jobId = 'job-' + String(state.jobSeq).padStart(4, '0');
      var job = {
        job_id: jobId,
        type: 'train',
        status: 'PENDING',
        attempt: 1,
        max_attempts: 3,
        phase: 'QUEUED',
        progress_pct: 0,
        created_at: new Date().toISOString(),
        updated_at: new Date().toISOString(),
        params: {
          source: payload.dataset.source,
          seed: payload.dataset.seed,
          num_users: payload.dataset.num_users,
          num_items: payload.dataset.num_items,
          k: payload.k,
          max_workers: payload.max_workers,
          requirements: reqs,
          requirements_raw: payload.requirements_raw || '',
          throttle_ms: payload.throttle_ms
        },
        ranks: [],
        events: [],
        result: null,
        error: null,
        _faults: {
          workerCrash: Boolean(opts.faultWorkerCrash),
          abort2pc: Boolean(opts.faultAbort2pc)
        },
        _rev: 1,
        _lastModified: new Date().toUTCString(),
        _etag: '"job-' + jobId + '-r1"'
      };

      appendJobEvent(job, state.master.node_id, 'Gateway RPC SubmitJob (at-most-once) masuk antrean FIFO');
      state.jobs.unshift(job);
      if (opts.idempotencyKey) {
        state.dedupTable[opts.idempotencyKey] = job;
      }

      // Mutual exclusion: hanya jalankan bila tidak ada job RUNNING lain
      var someoneRunning = state.jobs.some(function (j) { return j.status === 'RUNNING'; });
      if (!someoneRunning) {
        startJobExecution(job);
      }

      return {
        job_id: job.job_id,
        status: job.status,
        created_at: job.created_at,
        location: '/api/v1/jobs/' + job.job_id,
        dedup_replayed: false
      };
    },

    /**
     * Mengambil detail job beserta pengecekan Conditional GET (If-None-Match dan If-Modified-Since -> 304).
     * @param {string} jobId - ID job.
     * @param {string} [ifNoneMatch] - Header ETag dari pemanggil.
     * @param {string} [ifModifiedSince] - Header Last-Modified dari pemanggil.
     * @returns {Object} Respons 304 atau 200 beserta header cache.
     */
    getJob: function (jobId, ifNoneMatch, ifModifiedSince) {
      advanceRunningJobs();
      var job = state.jobs.find(function (j) { return j.job_id === jobId; });
      if (!job) {
        throw makeProblem(404, 'Job Tidak Ditemukan', 'Job ' + jobId + ' tidak ada atau sudah dihapus.', '/api/v1/jobs/' + jobId, 'job-not-found');
      }
      if ((ifNoneMatch && ifNoneMatch === job._etag) || (ifModifiedSince && ifModifiedSince === job._lastModified)) {
        return { notModified: true, status: 304, etag: job._etag, lastModified: job._lastModified };
      }
      var clean = clone(job);
      delete clean._faults;
      delete clean._rev;
      delete clean._etag;
      delete clean._lastModified;
      delete clean._simStep;
      delete clean._startedAtMs;
      delete clean._lastTickMs;
      return { notModified: false, status: 200, etag: job._etag, lastModified: job._lastModified, data: clean };
    },

    /**
     * Membatalkan job yang masih berjalan atau menghapus rekaman job terminal (DELETE /api/v1/jobs/{id}).
     * @param {string} jobId - ID job target.
     * @returns {Object} Ringkasan aksi pembatalan atau penghapusan.
     */
    deleteJob: function (jobId) {
      var idx = state.jobs.findIndex(function (j) { return j.job_id === jobId; });
      if (idx === -1) {
        throw makeProblem(404, 'Job Tidak Ditemukan', 'Job ' + jobId + ' tidak ditemukan.', '/api/v1/jobs/' + jobId, 'job-not-found');
      }
      var job = state.jobs[idx];
      if (job.status === 'PENDING' || job.status === 'RUNNING') {
        job.status = 'CANCELLED';
        job.phase = 'CANCELLED';
        appendJobEvent(job, state.master.node_id, 'Job dibatalkan oleh pengguna melalui DELETE /api/v1/jobs/' + jobId);
        updateRanks(job, 'CANCELLED', 0, job.progress_pct, 'CANCELLED');
        if (state.master.active_job_id === job.job_id) {
          state.master.active_job_id = null;
        }
        return { job_id: jobId, action: 'cancelled', status: 'CANCELLED' };
      }
      state.jobs.splice(idx, 1);
      return { job_id: jobId, action: 'deleted', status: 'DELETED' };
    },

    /** Mengembalikan daftar ringkas riwayat job pada simulator. */
    listJobs: function () {
      advanceRunningJobs();
      return state.jobs.map(function (j) {
        return {
          job_id: j.job_id,
          status: j.status,
          phase: j.phase,
          progress_pct: j.progress_pct,
          attempt: j.attempt,
          seed: j.params.seed,
          created_at: j.created_at
        };
      });
    },

    /**
     * Mematikan atau menghidupkan kembali worker tertentu untuk simulasi crash node.
     * Jika worker tersebut adalah Master/Acting Master, memicu Bully Election.
     * @param {string} nodeId - ID node target.
     */
    toggleWorker: function (nodeId) {
      var w = state.workers.find(function (item) { return item.id === nodeId; });
      if (!w) return;
      if (w.status === 'alive') {
        w.status = 'dead';
        w.rtt_ms = 0;
        if (w.is_master || w.is_acting_master) {
          w.is_master = false;
          w.is_acting_master = false;
          state.master.alive = false;
          state.master.election_in_progress = true;
          if (state.electionTimer) clearTimeout(state.electionTimer);
          state.electionTimer = setTimeout(runBullyElection, 1800);
        }
      } else {
        w.status = 'alive';
        w.last_heartbeat_at = new Date().toISOString();
      }
    },

    /** Mematikan Master saat ini dan memicu Bully Election setelah jeda deteksi 1.8 detik. */
    killMasterAndElect: function () {
      var cur = state.workers.find(function (w) { return w.is_master || w.is_acting_master; });
      if (cur) {
        cur.status = 'dead';
        cur.is_master = false;
        cur.is_acting_master = false;
      }
      state.master.alive = false;
      state.master.election_in_progress = true;
      if (state.electionTimer) clearTimeout(state.electionTimer);
      state.electionTimer = setTimeout(runBullyElection, 1800);
    },

    /** Mengembalikan seluruh node worker dan peran Master ke kondisi awal yang sehat. */
    resetCluster: function () {
      if (state.electionTimer) clearTimeout(state.electionTimer);
      state.workers = createInitialWorkers();
      state.master = {
        node_id: 'node-1',
        address: '192.168.1.10:9000',
        role: 'master',
        term_epoch: state.master.term_epoch + 1,
        active_job_id: state.master.active_job_id,
        alive: true,
        election_in_progress: false
      };
    }
  };
})(window);
