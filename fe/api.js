/**
 * Klien REST API v1 untuk antarmuka web COCOK.
 * Mendukung perpindahan transparan antara Mode Simulator (COCOK_MOCK) dan Live Gateway Go,
 * deteksi otomatis /healthz, penanganan Conditional GET (ETag & Last-Modified -> 304),
 * serta parsing error standar RFC 9457 (application/problem+json).
 */
(function (global) {
  'use strict';

  /** Konfigurasi koneksi aktif. */
  var config = {
    mode: 'mock',
    baseUrl: ''
  };

  /** Penyimpanan header cache terakhir (ETag & Last-Modified) per job_id. */
  var jobCacheHeaders = {};

  /**
   * Menggabungkan baseUrl (jika diisi) dengan path endpoint REST.
   * @param {string} path - Path relatif seperti /api/v1/cluster.
   * @returns {string} URL lengkap atau relatif origin.
   */
  function resolveUrl(path) {
    var base = (config.baseUrl || '').replace(/\/+$/, '');
    return base + path;
  }

  /**
   * Menormalisasi error jaringan maupun HTTP ke format objek problem+json yang seragam.
   * @param {*} err - Error asal.
   * @param {string} fallbackPath - Path endpoint untuk field instance.
   * @returns {Object} Objek error terstruktur.
   */
  function normalizeError(err, fallbackPath) {
    if (err && err.isProblem) return err;
    return {
      isProblem: true,
      type: 'about:blank',
      title: 'Koneksi Gateway Gagal',
      status: err && err.status ? err.status : 0,
      detail: err && err.message ? err.message : 'Tidak dapat menghubungi endpoint Gateway.',
      instance: fallbackPath
    };
  }

  /**
   * Wrapper fetch HTTP dengan dukungan timeout opsional, pengukuran latensi klien,
   * penanganan status 304, serta parsing JSON & RFC 9457 application/problem+json.
   * @param {string} path - Path REST target.
   * @param {RequestInit} [options] - Opsi fetch standar.
   * @param {number} [timeoutMs] - Batas waktu tunggu dalam milidetik.
   * @returns {Promise<Object>} Hasil respons berisi status, etag, lastModified, data, dan elapsedMs.
   */
  async function requestJson(path, options, timeoutMs) {
    var start = performance.now();
    var fetchOpts = Object.assign({}, options || {});
    var timer = null;

    if (timeoutMs && typeof AbortController !== 'undefined') {
      var ctrl = new AbortController();
      fetchOpts.signal = ctrl.signal;
      timer = setTimeout(function () { ctrl.abort(); }, timeoutMs);
    }

    var res;
    try {
      res = await fetch(resolveUrl(path), fetchOpts);
    } finally {
      if (timer) clearTimeout(timer);
    }
    var elapsed = performance.now() - start;

    if (res.status === 304) {
      return {
        notModified: true,
        status: 304,
        etag: res.headers.get('ETag') || (fetchOpts.headers && fetchOpts.headers['If-None-Match']) || '',
        lastModified: res.headers.get('Last-Modified') || (fetchOpts.headers && fetchOpts.headers['If-Modified-Since']) || '',
        elapsedMs: elapsed
      };
    }

    var body = null;
    var text = await res.text();
    if (text) {
      try {
        body = JSON.parse(text);
      } catch (_) {
        body = { detail: text };
      }
    }

    if (!res.ok) {
      throw {
        isProblem: true,
        type: (body && body.type) || 'about:blank',
        title: (body && body.title) || ('HTTP ' + res.status),
        status: (body && body.status) || res.status,
        detail: (body && (body.detail || body.error)) || res.statusText || 'Permintaan ditolak server.',
        instance: (body && body.instance) || path
      };
    }

    return {
      notModified: false,
      status: res.status,
      etag: res.headers.get('ETag') || '',
      lastModified: res.headers.get('Last-Modified') || '',
      data: body,
      elapsedMs: elapsed
    };
  }

  /** Antarmuka publik klien API yang diekspos ke window.COCOK_API. */
  global.COCOK_API = {
    /** Mengubah mode operasi API ('mock' atau 'live'). */
    setMode: function (mode) {
      config.mode = mode === 'live' ? 'live' : 'mock';
    },

    /** Mengembalikan mode operasi saat ini ('mock' atau 'live'). */
    getMode: function () {
      return config.mode;
    },

    /** Mengatur URL dasar Gateway Go (kosong berarti memakai origin halaman). */
    setBaseUrl: function (url) {
      config.baseUrl = (url || '').trim();
    },

    /** Mengembalikan URL dasar Gateway yang sedang tersimpan. */
    getBaseUrl: function () {
      return config.baseUrl;
    },

    /**
     * Memeriksa apakah endpoint /healthz Go Gateway hidup pada origin aktif (untuk auto-deteksi).
     * @returns {Promise<boolean>} True jika server Go Gateway merespons HTTP 200 dengan status ok.
     */
    probeLiveGateway: async function () {
      if (typeof window !== 'undefined' && window.location && window.location.protocol === 'file:') {
        return false;
      }
      try {
        var res = await requestJson('/healthz', { method: 'GET' }, 1200);
        return Boolean(res && res.data && res.data.status === 'ok');
      } catch (_) {
        return false;
      }
    },

    /** Memeriksa liveness Gateway melalui GET /healthz. */
    checkHealth: async function () {
      if (config.mode === 'mock') {
        return global.COCOK_MOCK.getHealth();
      }
      var res = await requestJson('/healthz', { method: 'GET' }, 3000);
      return res.data;
    },

    /** Mengambil snapshot cluster, ring Chord, dan worker melalui GET /api/v1/cluster. */
    getCluster: async function () {
      if (config.mode === 'mock') {
        return global.COCOK_MOCK.getCluster();
      }
      try {
        var res = await requestJson('/api/v1/cluster', { method: 'GET' });
        return res.data;
      } catch (err) {
        throw normalizeError(err, '/api/v1/cluster');
      }
    },

    /** Meminta daftar rekomendasi top-N untuk pengguna tertentu. */
    getRecommendations: async function (userId, limit) {
      var safeUser = encodeURIComponent(userId);
      var path = '/api/v1/users/' + safeUser + '/recommendations?limit=' + encodeURIComponent(limit);
      if (config.mode === 'mock') {
        var t0 = performance.now();
        var data = global.COCOK_MOCK.getRecommendations(userId, Number(limit));
        return { data: data, clientMs: Math.max(data.latency_ms, performance.now() - t0) };
      }
      try {
        var res = await requestJson(path, { method: 'GET' });
        return { data: res.data, clientMs: res.elapsedMs };
      } catch (err) {
        throw normalizeError(err, path);
      }
    },

    /** Mengirimkan job pelatihan baru ke Master melalui POST /api/v1/jobs. */
    submitJob: async function (payload, simOpts) {
      if (config.mode === 'mock') {
        return global.COCOK_MOCK.submitJob(payload, simOpts);
      }
      try {
        var res = await requestJson('/api/v1/jobs', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(payload)
        });
        return res.data;
      } catch (err) {
        throw normalizeError(err, '/api/v1/jobs');
      }
    },

    /** Mengambil status dan progres job melalui GET /api/v1/jobs/{job_id} dengan If-None-Match & If-Modified-Since. */
    getJob: async function (jobId) {
      var path = '/api/v1/jobs/' + encodeURIComponent(jobId);
      var prev = jobCacheHeaders[jobId] || {};
      if (config.mode === 'mock') {
        var mockRes = global.COCOK_MOCK.getJob(jobId, prev.etag || '', prev.lastModified || '');
        if (mockRes.etag || mockRes.lastModified) {
          jobCacheHeaders[jobId] = { etag: mockRes.etag, lastModified: mockRes.lastModified };
        }
        return mockRes;
      }
      try {
        var headers = {};
        if (prev.etag) headers['If-None-Match'] = prev.etag;
        if (prev.lastModified) headers['If-Modified-Since'] = prev.lastModified;
        var res = await requestJson(path, { method: 'GET', headers: headers });
        if (res.etag || res.lastModified) {
          jobCacheHeaders[jobId] = { etag: res.etag, lastModified: res.lastModified };
        }
        return res;
      } catch (err) {
        throw normalizeError(err, path);
      }
    },

    /** Membatalkan job aktif atau menghapus rekaman job terminal melalui DELETE /api/v1/jobs/{job_id}. */
    deleteJob: async function (jobId) {
      var path = '/api/v1/jobs/' + encodeURIComponent(jobId);
      delete jobCacheHeaders[jobId];
      if (config.mode === 'mock') {
        return global.COCOK_MOCK.deleteJob(jobId);
      }
      try {
        var res = await requestJson(path, { method: 'DELETE' });
        return res.data;
      } catch (err) {
        throw normalizeError(err, path);
      }
    }
  };
})(window);
