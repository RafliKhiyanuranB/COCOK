/**
 * Modul Simulator Backend COCOK (Mode Offline / Demo Browser).
 * Selaras 1-banding-1 dengan skema JSON actual pada internal/gateway/gateway.go
 * (GET /healthz, GET /api/v1/cluster, POST/GET/DELETE /api/v1/jobs, dan rekomendasi).
 */
(function (global) {
  'use strict';

  /** Katalog item sintetis dengan penamaan identik dengan internal/job/dataset.go. */
  var CATALOG = [
    { id: 'item-00001', title: 'Cahaya Nusantara #1', category: 'Sci-Fi', basePop: 4.82 },
    { id: 'item-00006', title: 'Gelombang Sinyal #6', category: 'Sci-Fi', basePop: 4.74 },
    { id: 'item-00011', title: 'Cakrawala Orbit #11', category: 'Sci-Fi', basePop: 4.65 },
    { id: 'item-00016', title: 'Bintang Galaksi #16', category: 'Sci-Fi', basePop: 4.52 },
    { id: 'item-00021', title: 'Rahasia Waktu #21', category: 'Sci-Fi', basePop: 4.38 },
    { id: 'item-00002', title: 'Bayangan Kota #2', category: 'Aksi', basePop: 4.88 },
    { id: 'item-00007', title: 'Jejak Rimbo #7', category: 'Aksi', basePop: 4.70 },
    { id: 'item-00012', title: 'Senja Cermin #12', category: 'Aksi', basePop: 4.55 },
    { id: 'item-00017', title: 'Samudra Sinyal #17', category: 'Aksi', basePop: 4.44 },
    { id: 'item-00003', title: 'Pelangi Lembah #3', category: 'Drama', basePop: 4.79 },
    { id: 'item-00008', title: 'Harmoni Nusantara #8', category: 'Drama', basePop: 4.66 },
    { id: 'item-00013', title: 'Senja Lembah #13', category: 'Drama', basePop: 4.50 },
    { id: 'item-00018', title: 'Cermin Waktu #18', category: 'Drama', basePop: 4.31 },
    { id: 'item-00004', title: 'Jejak Harmoni #4', category: 'Komedi', basePop: 4.61 },
    { id: 'item-00009', title: 'Pelangi Kota #9', category: 'Komedi', basePop: 4.42 },
    { id: 'item-00005', title: 'Rahasia Orbit #5', category: 'Dokumenter', basePop: 4.77 },
    { id: 'item-00010', title: 'Cakrawala Nusantara #10', category: 'Dokumenter', basePop: 4.63 },
    { id: 'item-00015', title: 'Gelombang Galaksi #15', category: 'Misteri', basePop: 4.58 }
  ];

  /** Profil pengguna preset; user di luar daftar ini masuk ke jalur cold-start. */
  var USER_PROFILES = {
    'user-00001': {
      anchor: { item_id: 'item-00001', title: 'Cahaya Nusantara #1', rating: 5 },
      rated: ['item-00001', 'item-00016'],
      preferredCategories: ['Sci-Fi', 'Dokumenter']
    },
    'user-00002': {
      anchor: { item_id: 'item-00002', title: 'Bayangan Kota #2', rating: 5 },
      rated: ['item-00002', 'item-00017'],
      preferredCategories: ['Aksi', 'Misteri']
    },
    'user-00003': {
      anchor: { item_id: 'item-00003', title: 'Pelangi Lembah #3', rating: 5 },
      rated: ['item-00003', 'item-00018'],
      preferredCategories: ['Drama', 'Komedi']
    }
  };

  /**
   * Membuat daftar awal 4 node worker dengan struktur WorkerInfo JSON milik gateway.go.
   * @returns {Array<Object>} Daftar objek worker awal.
   */
  function createInitialWorkers() {
    return [
      {
        worker_id: 'worker-1',
        chord_id: 472555280, // 0x1c2a9f10
        grpc_addr: '192.168.1.10:9001',
        status: 'WORKER_STATUS_ALIVE',
        role: 'NODE_ROLE_WORKER',
        rtt_ms: 0.4,
        clock_offset_ms: 0.0,
        active_tasks: 0,
        attributes: { cpu_cores: '8', memory_gb: '16', os: 'windows', arch: 'amd64', zone: 'lab-a' }
      },
      {
        worker_id: 'worker-2',
        chord_id: 1519259908, // 0x5a8e1104
        grpc_addr: '192.168.1.11:9001',
        status: 'WORKER_STATUS_ALIVE',
        role: 'NODE_ROLE_WORKER',
        rtt_ms: 1.8,
        clock_offset_ms: 2.1,
        active_tasks: 0,
        attributes: { cpu_cores: '8', memory_gb: '16', os: 'linux', arch: 'amd64', zone: 'lab-a' }
      },
      {
        worker_id: 'worker-3',
        chord_id: 2670974136, // 0x9f33d4b8
        grpc_addr: '192.168.1.12:9001',
        status: 'WORKER_STATUS_ALIVE',
        role: 'NODE_ROLE_WORKER',
        rtt_ms: 2.4,
        clock_offset_ms: -1.4,
        active_tasks: 0,
        attributes: { cpu_cores: '6', memory_gb: '8', os: 'darwin', arch: 'arm64', zone: 'lab-b' }
      },
      {
        worker_id: 'worker-4',
        chord_id: 3698787041, // 0xdc7702e1
        grpc_addr: '192.168.1.13:9001',
        status: 'WORKER_STATUS_ALIVE',
        role: 'NODE_ROLE_WORKER',
        rtt_ms: 3.1,
        clock_offset_ms: 4.5,
        active_tasks: 0,
        attributes: { cpu_cores: '4', memory_gb: '8', os: 'linux', arch: 'amd64', zone: 'lab-b' }
      }
    ];
  }

  /** State internal simulator in-memory (pengganti Gateway, Master, dan Chord DHT saat offline). */
  var state = {
    startedAt: Date.now(),
    modelVersionNum: 1,
    activeSeed: 42,
    currentModel: {
      version: 'v1',
      num_items: 150,
      num_users: 300,
      total_ratings: 3600,
      top_k: 15,
      num_workers: 4,
      pairs_compared: 11175
    },
    master: {
      master_id: 'master-1',
      master_addr: '192.168.1.10:9000',
      master_role: 'NODE_ROLE_MASTER',
      alive: true,
      election_in_progress: false,
      active_job_id: ''
    },
    workers: createInitialWorkers(),
    jobs: [],
    jobSeq: 0,
    lamport: 100,
    vectorClock: { 'worker-1': 10, 'worker-2': 8, 'worker-3': 8, 'worker-4': 7 },
    edgeCache: {},       // L1 Edge Cache di Gateway (TTL 5 detik)
    blockLeaseCache: {}, // L2 Block Cache di Worker (Lease 10 detik)
    dedupTable: {},      // Tabel deduplikasi RPC at-most-once
    electionTimer: null
  };

  /**
   * Membentuk objek error standar RFC 9457 (application/problem+json).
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

  /** Membuat salinan dalam (deep clone) agar UI tidak mengubah state internal simulator. */
  function clone(obj) {
    return JSON.parse(JSON.stringify(obj));
  }

  /**
   * Mencatat satu event log terstruktur dengan cap waktu Lamport dan Vector Clock pada job.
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
   * Mengevaluasi apakah satu worker hidup memenuhi sebuah predikat atribut (>= atau =).
   */
  function workerMatchesReq(worker, req) {
    if (worker.status === 'WORKER_STATUS_DEAD') return false;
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
   * Memilih worker hidup yang lolos semua predikat requirements; maxWorkers == 0 berarti semua worker.
   */
  function selectWorkers(reqs, maxWorkers) {
    var matched = state.workers.filter(function (w) {
      return (reqs || []).every(function (r) { return workerMatchesReq(w, r); });
    });
    if (maxWorkers && maxWorkers > 0) {
      return matched.slice(0, maxWorkers);
    }
    return matched;
  }

  /**
   * Menghasilkan variasi skor deterministik berbasis seed model dan ID item.
   */
  function seededJitter(seed, itemId) {
    var h = (seed || 42) * 31;
    for (var i = 0; i < itemId.length; i++) {
      h = (h * 33 + itemId.charCodeAt(i)) % 997;
    }
    return (h % 90) / 1000;
  }

  /** Mencari metadata item katalog berdasarkan item_id. */
  function lookupItemMeta(itemId) {
    var found = CATALOG.find(function (c) { return c.id === itemId; });
    return found ? { item_id: found.id, title: found.title, category: found.category } : { item_id: itemId, title: itemId, category: 'Item' };
  }

  /**
   * Menyusun payload respons GET /api/v1/users/{id}/recommendations persis seperti gateway.go.
   */
  function buildRecommendationPayload(userId, limit, sourceLabel, latencyMs) {
    var model = state.currentModel;
    var profile = USER_PROFILES[userId] || null;
    var coldStart = !profile;
    var seed = state.activeSeed || 42;
    var ver = model.version;

    var popularList = CATALOG.slice().sort(function (a, b) {
      return b.basePop - a.basePop;
    }).slice(0, Math.min(limit, 10)).map(function (item, idx) {
      return {
        item_id: item.id,
        title: item.title,
        category: item.category,
        score: Number((item.basePop - idx * 0.04).toFixed(4)),
        reason: 'Sedang populer (' + (30 - idx * 2) + ' rating)'
      };
    });

    var recommendations = [];
    var becauseShelf = null;
    var ratedItems = [];

    if (coldStart) {
      recommendations = popularList.slice(0, limit).map(function (item) {
        return Object.assign({}, item, {
          reason: 'Sedang populer (pengguna baru)'
        });
      });
    } else {
      ratedItems = profile.rated.map(lookupItemMeta);

      // Hitung skor teragregasi (sim * rating) seperti computeRecommendations pada gateway.go
      var candidates = CATALOG.filter(function (item) {
        return profile.rated.indexOf(item.id) === -1;
      }).map(function (item) {
        var inCluster = profile.preferredCategories.indexOf(item.category) !== -1;
        var sim = Math.min(0.96, Math.max(0.25, (inCluster ? 0.78 : 0.34) + seededJitter(seed, item.id)));
        var aggScore = sim * profile.anchor.rating + (inCluster ? 1.25 : 0.15);
        return {
          item_id: item.id,
          title: item.title,
          category: item.category,
          sim: Number(sim.toFixed(4)),
          score: Number(aggScore.toFixed(4)),
          reason: 'Mirip dengan ' + profile.anchor.title
        };
      });

      candidates.sort(function (a, b) { return b.score - a.score; });
      recommendations = candidates.slice(0, limit).map(function (c) {
        return {
          item_id: c.item_id,
          title: c.title,
          category: c.category,
          score: c.score,
          reason: c.reason
        };
      });

      var bItems = candidates.filter(function (c) {
        return c.category === profile.preferredCategories[0];
      }).slice(0, 6).map(function (c) {
        return {
          item_id: c.item_id,
          title: c.title,
          category: c.category,
          score: c.sim,
          reason: 'Kemiripan ' + c.sim.toFixed(2) + ' dengan ' + profile.anchor.title
        };
      });

      if (bItems.length > 0) {
        becauseShelf = {
          anchor_item_id: profile.anchor.item_id,
          anchor_title: profile.anchor.title,
          items: bItems
        };
      }
    }

    return {
      user_id: userId,
      model_version: ver,
      source: sourceLabel,
      latency_ms: Number(latencyMs.toFixed(2)),
      cold_start: coldStart,
      rated_items: ratedItems,
      recommendations: recommendations,
      because_you_liked: becauseShelf,
      popular: popularList
    };
  }

  /** Memperbarui fluktuasi kecil RTT pada worker yang masih hidup. */
  function tickClusterTelemetry() {
    state.workers.forEach(function (w, idx) {
      if (w.status !== 'WORKER_STATUS_DEAD') {
        var base = idx === 0 ? 0.4 : (0.9 + idx * 0.65);
        w.rtt_ms = Number((base + (Math.random() * 0.35 - 0.15)).toFixed(2));
      }
    });
  }

  /**
   * Memajukan eksekusi job training yang sedang RUNNING (MapReduce -> Ring All-Pairs -> 2PC)
   * serta menjalankan job PENDING berikutnya secara antrean FIFO.
   */
  function advanceRunningJobs() {
    var activeJob = state.jobs.find(function (j) { return j.state === 'RUNNING'; });
    if (!activeJob) {
      var pending = state.jobs.find(function (j) { return j.state === 'PENDING'; });
      if (pending && state.master.alive) {
        startJobExecution(pending);
      }
      return;
    }

    if (activeJob._simStep === undefined) activeJob._simStep = 0;
    var nowMs = Date.now();
    var stepInterval = Math.max(180, Number(activeJob._params.throttle_ms) || 320);
    if (nowMs - activeJob._lastTickMs < stepInterval) return;

    activeJob._lastTickMs = nowMs;
    activeJob._simStep += 1;

    var step = activeJob._simStep;
    var rank0Node = activeJob.ranks[0] ? activeJob.ranks[0].worker_id : state.workers[0].worker_id;

    // Simulasi worker crash di tengah attempt 1
    if (activeJob._faults.workerCrash && activeJob.attempt === 1 && step === 4) {
      var victimId = activeJob.ranks.length > 1 ? activeJob.ranks[activeJob.ranks.length - 1].worker_id : null;
      if (victimId) {
        var victim = state.workers.find(function (w) { return w.worker_id === victimId; });
        if (victim) {
          victim.status = 'WORKER_STATUS_DEAD';
          victim.active_tasks = 0;
        }
        appendJobEvent(activeJob, state.master.master_id, 'Deteksi crash: ' + victimId + ' gagal 3 heartbeat; attempt 1 dibatalkan');
      }
      var survivors = selectWorkers(activeJob._params.requirements, activeJob._params.max_workers);
      if (survivors.length === 0) {
        failJob(activeJob, 'Semua worker yang memenuhi requirements mati saat eksekusi.');
        return;
      }
      activeJob.attempt += 1;
      activeJob.world_size = survivors.length;
      activeJob._simStep = 1;
      activeJob.phase = 'MAP_REDUCE';
      activeJob.progress_pct = 15;
      activeJob.ranks = survivors.map(function (w, idx) {
        w.status = 'WORKER_STATUS_BUSY';
        w.active_tasks = 1;
        return {
          rank: idx,
          worker_id: w.worker_id,
          progress_pct: 15,
          lamport_ts: state.lamport + idx
        };
      });
      appendJobEvent(activeJob, state.master.master_id, 'Reschedule attempt ' + activeJob.attempt + '/3 pada ' + survivors.length + ' worker hidup');
      bumpEtag(activeJob);
      return;
    }

    if (step <= 2) {
      activeJob.phase = 'MAP_REDUCE';
      var pctA = step === 1 ? 20 : 38;
      activeJob.progress_pct = pctA;
      appendJobEvent(
        activeJob,
        rank0Node,
        step === 1
          ? 'Tahap A (MapReduce): Bcast parameter & Scatter split ke ' + activeJob.ranks.length + ' rank'
          : 'Tahap A (MapReduce): Alltoall shuffle partisi hash & Reduce vektor item'
      );
      updateRanks(activeJob, pctA);
    } else if (step <= 5) {
      activeJob.phase = 'RING_ALL_PAIRS';
      var roundNum = step - 2;
      var pctB = 38 + Math.round((roundNum / 3) * 44);
      activeJob.progress_pct = pctB;
      var senderNode = activeJob.ranks[roundNum % activeJob.ranks.length].worker_id;
      appendJobEvent(
        activeJob,
        senderNode,
        'Tahap B (Ring All-Pairs) putaran ' + roundNum + ': Isend/Irecv non-blocking & hitung cosine similarity'
      );
      updateRanks(activeJob, pctB);
    } else if (step === 6) {
      activeJob.phase = 'TWO_PHASE_COMMIT';
      activeJob.progress_pct = 90;
      appendJobEvent(activeJob, rank0Node, '2PC Prepare: tulis kunci berversi m:<versi>:* ke Chord & Reduce(Min) vote');
      updateRanks(activeJob, 90);
    } else {
      releaseBusyWorkers(activeJob);

      if (activeJob._faults.abort2pc) {
        activeJob.state = 'FAILED';
        activeJob.phase = 'TWO_PHASE_COMMIT';
        activeJob.progress_pct = 92;
        activeJob.error = '2PC aborted before commit (injected fault)';
        activeJob.completed_at = new Date().toISOString();
        appendJobEvent(activeJob, rank0Node, '2PC Abort: suara TIDAK diterima, versi bertahap dibuang & model lama dipertahankan');
        activeJob.result = {
          model_version: state.currentModel.version,
          pairs_compared: 0,
          co_rated_pairs: 0,
          total_ratings: 0,
          num_workers: activeJob.world_size,
          duration_ms: Date.now() - activeJob._startedAtMs,
          committed: false,
          abort_reason: '2PC vote NO / fault injected before commit',
          phase_a_ms: 42,
          phase_b_ms: 95
        };
        state.master.active_job_id = '';
        bumpEtag(activeJob);
        return;
      }

      state.modelVersionNum += 1;
      state.activeSeed = activeJob._params.seed;
      var newVer = 'v' + state.modelVersionNum;
      var numUsers = activeJob._params.num_users || 300;
      var numItems = activeJob._params.num_items || 150;
      var pairsTotal = Math.round((numItems * (numItems - 1)) / 2);
      var pCount = Math.max(1, activeJob.world_size);

      var rawElapsed = Math.max(220, Date.now() - activeJob._startedAtMs);
      var speedupScale = pCount === 1 ? 1.85 : (pCount === 2 ? 1.25 : 1.0);
      var totalMs = Math.round(rawElapsed * speedupScale);
      var phaseAMs = Math.round(totalMs * 0.28);
      var phaseBMs = Math.round(totalMs * 0.62);

      state.currentModel = {
        version: newVer,
        num_items: numItems,
        num_users: numUsers,
        total_ratings: numUsers * 12,
        top_k: activeJob._params.top_k,
        num_workers: pCount,
        pairs_compared: pairsTotal
      };

      // Invalidasi callback saat model:current ditimpa pada 2PC Commit
      state.edgeCache = {};
      state.blockLeaseCache = {};

      appendJobEvent(activeJob, rank0Node, '2PC Commit: model:current -> ' + newVer + '; callback invalidasi L1/L2 dikirim');
      activeJob.state = 'SUCCEEDED';
      activeJob.phase = 'COMMITTED';
      activeJob.progress_pct = 100;
      activeJob.completed_at = new Date().toISOString();
      updateRanks(activeJob, 100);
      activeJob.result = {
        model_version: newVer,
        pairs_compared: pairsTotal,
        co_rated_pairs: Math.round(pairsTotal * 0.36),
        total_ratings: numUsers * 12,
        num_workers: pCount,
        duration_ms: totalMs,
        committed: true,
        phase_a_ms: phaseAMs,
        phase_b_ms: phaseBMs
      };
      state.master.active_job_id = '';
      bumpEtag(activeJob);
    }
  }

  /** Melepas status BUSY pada worker setelah job selesai atau gagal. */
  function releaseBusyWorkers(job) {
    (job.ranks || []).forEach(function (r) {
      var w = state.workers.find(function (item) { return item.worker_id === r.worker_id; });
      if (w && w.status === 'WORKER_STATUS_BUSY') {
        w.status = 'WORKER_STATUS_ALIVE';
        w.active_tasks = 0;
      }
    });
  }

  /** Memperbarui persentase progres dan cap waktu Lamport per rank worker. */
  function updateRanks(job, pct) {
    job.ranks.forEach(function (r, idx) {
      r.progress_pct = Math.min(100, pct + (idx % 2 === 0 ? 0 : -2));
      r.lamport_ts = state.lamport + idx;
    });
    bumpEtag(job);
  }

  /** Menandai job sebagai FAILED dan melepas kunci mutex pada Master. */
  function failJob(job, message) {
    releaseBusyWorkers(job);
    job.state = 'FAILED';
    job.error = message;
    job.completed_at = new Date().toISOString();
    appendJobEvent(job, state.master.master_id, 'Job gagal: ' + message);
    state.master.active_job_id = '';
    bumpEtag(job);
  }

  /** Menaikkan revisi ETag dan header Last-Modified job untuk Conditional GET (304). */
  function bumpEtag(job) {
    job._rev = (job._rev || 0) + 1;
    job.updated_at = new Date().toISOString();
    job._lastModified = new Date().toUTCString();
    job._etag = '"sim-' + job.job_id + '-r' + job._rev + '"';
  }

  /** Memulai eksekusi job dan menandai worker terpilih sebagai BUSY. */
  function startJobExecution(job) {
    var workers = selectWorkers(job._params.requirements, job._params.max_workers);
    if (workers.length === 0) {
      failJob(job, 'Tidak ada worker hidup yang memenuhi requirements.');
      return;
    }
    job.state = 'RUNNING';
    job.phase = 'MAP_REDUCE';
    job.world_size = workers.length;
    job.progress_pct = 5;
    job._startedAtMs = Date.now();
    job._lastTickMs = Date.now();
    job._simStep = 0;
    state.master.active_job_id = job.job_id;
    job.ranks = workers.map(function (w, idx) {
      w.status = 'WORKER_STATUS_BUSY';
      w.active_tasks = 1;
      return {
        rank: idx,
        worker_id: w.worker_id,
        progress_pct: 5,
        lamport_ts: state.lamport + idx
      };
    });
    appendJobEvent(job, state.master.master_id, 'Master mengunci mutex train & StartTask ke ' + workers.length + ' rank MPI');
    bumpEtag(job);
  }

  /** Menjalankan Bully Election: worker hidup dengan ID tertinggi menjadi Acting Master. */
  function runBullyElection() {
    state.master.election_in_progress = false;
    var aliveCandidates = state.workers.filter(function (w) { return w.status !== 'WORKER_STATUS_DEAD'; });
    if (aliveCandidates.length === 0) return;

    aliveCandidates.sort(function (a, b) {
      return a.worker_id.localeCompare(b.worker_id);
    });
    var winner = aliveCandidates[aliveCandidates.length - 1];
    state.workers.forEach(function (w) {
      w.role = w.worker_id === winner.worker_id ? 'NODE_ROLE_ACTING_MASTER' : 'NODE_ROLE_WORKER';
    });
    state.master.master_id = winner.worker_id;
    state.master.master_addr = winner.grpc_addr;
    state.master.master_role = 'NODE_ROLE_ACTING_MASTER';
    state.master.alive = true;
  }

  /** Antarmuka publik simulator yang diekspos ke window.COCOK_MOCK. */
  global.COCOK_MOCK = {
    /** Mengembalikan status liveness Gateway simulasi (GET /healthz). */
    getHealth: function () {
      return { status: 'ok', mode: 'simulator' };
    },

    /** Mengembalikan snapshot cluster persis dengan JSON GET /api/v1/cluster milik gateway.go. */
    getCluster: function () {
      tickClusterTelemetry();
      advanceRunningJobs();
      var aliveWorkers = state.workers.filter(function (w) { return w.status !== 'WORKER_STATUS_DEAD'; });
      var maxOffset = aliveWorkers.reduce(function (acc, w) {
        return Math.max(acc, Math.abs(Number(w.clock_offset_ms || 0)));
      }, 0);

      return {
        master_id: state.master.alive ? state.master.master_id : '',
        master_addr: state.master.alive ? state.master.master_addr : '',
        master_role: state.master.alive ? state.master.master_role : (state.master.election_in_progress ? 'ELECTING' : 'UNREACHABLE'),
        ring_size: aliveWorkers.length,
        max_clock_offset_ms: Number(maxOffset.toFixed(2)),
        current_model: clone(state.currentModel),
        workers: clone(state.workers)
      };
    },

    /** Mengambil rekomendasi top-N dengan simulasi L1 Edge -> L2 Lease -> Chord DHT. */
    getRecommendations: function (userId, limit) {
      if (!userId || !String(userId).trim() || String(userId).length > 128) {
        throw makeProblem(400, 'Invalid User ID', 'user_id must be 1-128 characters', '/api/v1/users/' + userId + '/recommendations', 'invalid-user-id');
      }
      if (isNaN(limit) || limit < 1 || limit > 50) {
        throw makeProblem(400, 'Invalid Limit', 'limit must be an integer between 1 and 50', '/api/v1/users/' + userId + '/recommendations', 'invalid-limit');
      }
      var aliveCount = state.workers.filter(function (w) { return w.status !== 'WORKER_STATUS_DEAD'; }).length;
      if (aliveCount === 0) {
        throw makeProblem(502, 'Chord Lookup Error', 'Seluruh worker DHT dalam kondisi mati.', '/api/v1/users/' + userId + '/recommendations', 'chord-lookup-error');
      }

      var key = userId + '|' + limit + '|' + state.currentModel.version;
      var now = Date.now();

      var l1 = state.edgeCache[key];
      if (l1 && now - l1.cachedAt < 5000) {
        return buildRecommendationPayload(userId, limit, 'edge', 1.2 + Math.random() * 1.4);
      }

      var l2Key = userId + '|' + state.currentModel.version;
      var l2 = state.blockLeaseCache[l2Key];
      if (l2 && now - l2.cachedAt < 10000) {
        state.edgeCache[key] = { cachedAt: now };
        return buildRecommendationPayload(userId, limit, 'lease', 5.0 + Math.random() * 3.0);
      }

      state.blockLeaseCache[l2Key] = { cachedAt: now };
      state.edgeCache[key] = { cachedAt: now };
      return buildRecommendationPayload(userId, limit, 'chord', 15.0 + Math.random() * 9.0);
    },

    /** Mengosongkan L1 Edge Cache untuk menguji hit L2 Lease. */
    evictEdgeCache: function () {
      state.edgeCache = {};
    },

    /** Mengosongkan L1 Edge & L2 Block Lease untuk menguji lookup penuh ke Chord DHT. */
    evictAllCaches: function () {
      state.edgeCache = {};
      state.blockLeaseCache = {};
    },

    /** Mengantrekan job train baru dengan validasi identik terhadap gateway.go. */
    submitJob: function (payload, opts) {
      opts = opts || {};
      if (!state.master.alive) {
        throw makeProblem(503, 'Master Unavailable', 'master and acting master unreachable', '/api/v1/jobs', 'master-unavailable');
      }
      if (!payload || (payload.job_type && payload.job_type !== 'train')) {
        throw makeProblem(400, 'Unsupported Job Type', 'job_type tidak didukung.', '/api/v1/jobs', 'unsupported-job-type');
      }
      if (payload.top_k < 0 || payload.top_k > 200 || payload.num_users < 0 || payload.num_items < 0 || payload.max_workers < 0) {
        throw makeProblem(422, 'Invalid Parameters', 'numeric parameters must be non-negative and top_k <= 200', '/api/v1/jobs', 'invalid-parameters');
      }
      if (payload.source === 'inline' && (!Array.isArray(payload.inline_ratings) || payload.inline_ratings.length === 0)) {
        throw makeProblem(400, 'Validation Error', 'inline_ratings minimal 1 entri untuk source=inline.', '/api/v1/jobs', 'validation-error');
      }
      if ((payload.source === 'movielens' || payload.source === 'file') && !payload.dataset_path) {
        throw makeProblem(400, 'Validation Error', 'dataset_path wajib diisi untuk source=' + payload.source, '/api/v1/jobs', 'validation-error');
      }

      var reqs = Array.isArray(payload.requirements) ? payload.requirements : [];
      var matching = selectWorkers(reqs, payload.max_workers);
      if (matching.length === 0) {
        throw makeProblem(503, 'Master Unavailable', 'Tidak ada worker hidup yang cocok dengan requirements.', '/api/v1/jobs', 'master-unavailable');
      }

      if (opts.idempotencyKey && state.dedupTable[opts.idempotencyKey]) {
        var existing = state.dedupTable[opts.idempotencyKey];
        appendJobEvent(existing, state.master.master_id, 'Duplicate filter RPC: retry SubmitJob ditahan (tetap 1 job)');
        bumpEtag(existing);
        return clone(existing);
      }

      state.jobSeq += 1;
      var jobId = 'job-' + String(state.jobSeq).padStart(4, '0');
      var nowIso = new Date().toISOString();
      var job = {
        job_id: jobId,
        job_type: 'train',
        state: 'PENDING',
        attempt: 1,
        world_size: matching.length,
        phase: 'QUEUED',
        progress_pct: 0,
        ranks: [],
        events: [],
        result: null,
        error: '',
        created_at: nowIso,
        updated_at: nowIso,
        _params: {
          source: payload.source || 'synthetic',
          seed: payload.seed || 42,
          num_users: payload.num_users || 300,
          num_items: payload.num_items || 150,
          num_clusters: payload.num_clusters || 5,
          top_k: payload.top_k || 15,
          max_workers: payload.max_workers || 0,
          requirements: reqs,
          throttle_ms: payload.throttle_ms || 0
        },
        _faults: {
          workerCrash: Boolean(opts.faultWorkerCrash),
          abort2pc: Boolean(opts.faultAbort2pc)
        },
        _rev: 1,
        _lastModified: new Date().toUTCString(),
        _etag: '"sim-' + jobId + '-r1"'
      };

      appendJobEvent(job, state.master.master_id, 'Gateway RPC SubmitJob (at-most-once) masuk antrean FIFO');
      state.jobs.unshift(job);
      if (opts.idempotencyKey) {
        state.dedupTable[opts.idempotencyKey] = job;
      }

      var someoneRunning = state.jobs.some(function (j) { return j.state === 'RUNNING'; });
      if (!someoneRunning) {
        startJobExecution(job);
      }

      var out = clone(job);
      delete out._params;
      delete out._faults;
      delete out._rev;
      delete out._etag;
      delete out._lastModified;
      return out;
    },

    /** Mengambil detail job + Conditional GET (ETag / Last-Modified -> 304). */
    getJob: function (jobId, ifNoneMatch, ifModifiedSince) {
      advanceRunningJobs();
      var job = state.jobs.find(function (j) { return j.job_id === jobId; });
      if (!job) {
        throw makeProblem(404, 'Job Not Found', 'job "' + jobId + '" not found', '/api/v1/jobs/' + jobId, 'job-not-found');
      }
      if ((ifNoneMatch && ifNoneMatch === job._etag) || (ifModifiedSince && ifModifiedSince === job._lastModified)) {
        return { notModified: true, status: 304, etag: job._etag, lastModified: job._lastModified };
      }
      var clean = clone(job);
      delete clean._params;
      delete clean._faults;
      delete clean._rev;
      delete clean._etag;
      delete clean._lastModified;
      delete clean._simStep;
      delete clean._startedAtMs;
      delete clean._lastTickMs;
      return { notModified: false, status: 200, etag: job._etag, lastModified: job._lastModified, data: clean };
    },

    /** Membatalkan atau menghapus rekaman job persis seperti gateway.go. */
    deleteJob: function (jobId) {
      var idx = state.jobs.findIndex(function (j) { return j.job_id === jobId; });
      if (idx === -1) {
        throw makeProblem(404, 'Job Not Found', 'job "' + jobId + '" not found', '/api/v1/jobs/' + jobId, 'job-not-found');
      }
      var job = state.jobs[idx];
      if (job.state === 'PENDING' || job.state === 'RUNNING') {
        releaseBusyWorkers(job);
        job.state = 'CANCELLED';
        job.phase = 'CANCELLED';
        job.completed_at = new Date().toISOString();
        appendJobEvent(job, state.master.master_id, 'Job dibatalkan melalui DELETE /api/v1/jobs/' + jobId);
        bumpEtag(job);
        if (state.master.active_job_id === job.job_id) {
          state.master.active_job_id = '';
        }
        return { deleted: true, cancelled: true, final_state: 'CANCELLED' };
      }
      var prevState = job.state;
      state.jobs.splice(idx, 1);
      return { deleted: true, cancelled: false, final_state: prevState };
    },

    /** Mematikan/menghidupkan worker untuk demo crash node. */
    toggleWorker: function (workerId) {
      var w = state.workers.find(function (item) { return item.worker_id === workerId; });
      if (!w) return;
      if (w.status !== 'WORKER_STATUS_DEAD') {
        w.status = 'WORKER_STATUS_DEAD';
        w.rtt_ms = 0;
        w.active_tasks = 0;
        if (w.role === 'NODE_ROLE_ACTING_MASTER') {
          w.role = 'NODE_ROLE_WORKER';
          state.master.alive = false;
          state.master.election_in_progress = true;
          if (state.electionTimer) clearTimeout(state.electionTimer);
          state.electionTimer = setTimeout(runBullyElection, 1800);
        }
      } else {
        w.status = 'WORKER_STATUS_ALIVE';
      }
    },

    /** Mematikan Master saat ini dan memicu Bully Election setelah jeda 1.8 detik. */
    killMasterAndElect: function () {
      var curActing = state.workers.find(function (w) { return w.role === 'NODE_ROLE_ACTING_MASTER'; });
      if (curActing) {
        curActing.status = 'WORKER_STATUS_DEAD';
        curActing.role = 'NODE_ROLE_WORKER';
      }
      state.master.alive = false;
      state.master.election_in_progress = true;
      if (state.electionTimer) clearTimeout(state.electionTimer);
      state.electionTimer = setTimeout(runBullyElection, 1800);
    },

    /** Mengembalikan seluruh worker dan Master ke kondisi awal. */
    resetCluster: function () {
      if (state.electionTimer) clearTimeout(state.electionTimer);
      state.workers = createInitialWorkers();
      state.master = {
        master_id: 'master-1',
        master_addr: '192.168.1.10:9000',
        master_role: 'NODE_ROLE_MASTER',
        alive: true,
        election_in_progress: false,
        active_job_id: state.master.active_job_id
      };
    }
  };
})(window);
