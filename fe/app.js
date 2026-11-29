/**
 * Controller Antarmuka Web COCOK (Vanilla JavaScript tanpa framework/build).
 * Mengelola navigasi 3 panel (Recommend, Train, Cluster), polling otomatis cluster & job,
 * pelacakan cache L1/L2/Chord, jejak latensi, log Lamport/Vector Clock, inspektor cincin Chord R=2,
 * serta modal detail item dengan focus trap aksesibel.
 */
(function (global) {
  'use strict';

  /** State antarmuka aplikasi di sisi klien. */
  var ui = {
    activePanel: 'recommend',
    viewMode: 'stream',
    activeJobId: null,
    poll304Hits: 0,
    lastFocusedBeforeModal: null,
    jobHistory: [],
    latencyLog: [],
    selectedRingNodeId: null,
    lastClusterData: null,
    clusterPollingEnabled: true,
    clusterTimer: null,
    jobTimer: null,
    lastRecPayload: null
  };

  /**
   * Mengambil elemen DOM berdasarkan atribut id.
   * @param {string} id - ID elemen HTML.
   * @returns {HTMLElement|null} Elemen yang ditemukan.
   */
  function $(id) {
    return document.getElementById(id);
  }

  /**
   * Melakukan sanitasi karakter HTML untuk mencegah injeksi XSS saat merender string ke innerHTML.
   * @param {*} val - Nilai teks sumber.
   * @returns {string} Teks yang sudah di-escape.
   */
  function esc(val) {
    return String(val == null ? '' : val)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  /**
   * Menampilkan banner error terstruktur (format RFC 9457 application/problem+json).
   * @param {Object} err - Objek error hasil normalisasi COCOK_API.
   */
  function showError(err) {
    var banner = $('error-banner');
    $('error-title').textContent = (err.title || 'Terjadi Kesalahan') + (err.status ? ' (' + err.status + ')' : '');
    $('error-detail').textContent = err.detail || 'Permintaan gagal diproses.';
    $('error-meta').textContent = (err.type ? err.type + ' · ' : '') + (err.instance || '');
    banner.hidden = false;
  }

  /** Menyembunyikan banner error global. */
  function clearError() {
    $('error-banner').hidden = true;
  }

  /**
   * Mengembalikan palet warna poster SVG berdasarkan kategori item.
   * @param {string} cat - Nama kategori/genre.
   * @returns {Object} Objek warna latar, garis, dan aksen.
   */
  function categoryPalette(cat) {
    var map = {
      'Sci-Fi': { bg: '#0c1926', stroke: '#38bdf8', accent: '#0ea5e9' },
      'Drama': { bg: '#1e1611', stroke: '#fbbf24', accent: '#f59e0b' },
      'Thriller': { bg: '#201116', stroke: '#fb7185', accent: '#ef4444' },
      'Documentary': { bg: '#0d1d17', stroke: '#34d399', accent: '#10b981' }
    };
    return map[cat] || { bg: '#15181e', stroke: '#a1a1aa', accent: '#71717a' };
  }

  /**
   * Membuat ilustrasi poster SVG geometris secara inline (deterministik per item_id)
   * agar tampilan kartu streaming berjalan 100% offline tanpa gambar eksternal atau CDN.
   * @param {Object} item - Objek item rekomendasi.
   * @returns {string} Markup SVG siap render.
   */
  function buildPosterSvg(item) {
    var catLabel = item.category || 'ITEM';
    var pal = categoryPalette(catLabel);
    var idText = String(item.item_id || 'i-000');
    var hash = 0;
    for (var i = 0; i < idText.length; i++) {
      hash = (hash * 31 + idText.charCodeAt(i)) % 360;
    }
    var cx = 60 + (hash % 120);
    var cy = 36 + (hash % 55);
    return (
      '<svg viewBox="0 0 240 150" xmlns="http://www.w3.org/2000/svg" aria-hidden="true">' +
      '<rect width="240" height="150" fill="' + pal.bg + '"/>' +
      '<circle cx="' + cx + '" cy="' + cy + '" r="46" fill="none" stroke="' + pal.stroke + '" stroke-width="1.2" opacity="0.28"/>' +
      '<circle cx="' + cx + '" cy="' + cy + '" r="22" fill="' + pal.accent + '" opacity="0.18"/>' +
      '<path d="M0 118 L240 82" stroke="' + pal.stroke + '" stroke-width="1" opacity="0.18"/>' +
      '<text x="14" y="24" fill="' + pal.stroke + '" font-family="monospace" font-size="11" font-weight="600">' + esc(String(catLabel).toUpperCase()) + '</text>' +
      '<text x="14" y="132" fill="#e4e4e7" font-family="monospace" font-size="11" opacity="0.75">' + esc(idText) + ' · ' + esc(item.year || '') + '</text>' +
      '</svg>'
    );
  }

  /* ==================== NAVIGASI PANEL UTAMA ==================== */

  /**
   * Berpindah antar panel tab ('recommend', 'train', 'cluster') dan memperbarui atribut ARIA.
   * @param {string} panelName - Nama panel tujuan.
   */
  function switchPanel(panelName) {
    ui.activePanel = panelName;
    var panels = ['recommend', 'train', 'cluster'];
    panels.forEach(function (name) {
      var tab = $('tab-' + name);
      var sec = $('panel-' + name);
      var active = name === panelName;
      tab.classList.toggle('is-active', active);
      tab.setAttribute('aria-selected', active ? 'true' : 'false');
      sec.hidden = !active;
    });
    if (panelName === 'cluster') refreshCluster();
  }

  /* ==================== PANEL RECOMMEND ==================== */

  /**
   * Merender indikator jalur cache (L1 Edge -> L2 Lease -> Chord DHT), latensi, dan versi model,
   * serta menyimpan riwayat 5 permintaan terakhir untuk perbandingan latensi Demo #3.
   * @param {Object} payload - Respons JSON rekomendasi.
   * @param {number} clientMs - Waktu tempuh yang diukur sisi klien (ms).
   */
  function renderCacheTrace(payload, clientMs) {
    var badge = $('rec-source-badge');
    var src = (payload.source || 'chord').toLowerCase();
    badge.textContent = src.toUpperCase();
    badge.className = 'source-badge source-badge--' + (src === 'edge' || src === 'lease' ? src : 'chord');

    var lat = payload.latency_ms != null ? Number(payload.latency_ms) : Number(clientMs || 0);
    $('rec-latency-val').textContent = lat.toFixed(2) + ' ms';
    $('rec-model-val').textContent = payload.model_version || '—';
    $('rec-profile-mode').textContent = payload.cold_start ? 'Cold-Start (Populer)' : 'Personalisasi Profil';

    var l1 = $('hop-l1');
    var l2 = $('hop-l2');
    var dht = $('hop-dht');
    l1.className = 'hop-pill';
    l2.className = 'hop-pill';
    dht.className = 'hop-pill';

    // Menandai lapisan yang miss dan lapisan yang akhirnya melayani permintaan
    if (src === 'edge') {
      l1.classList.add('is-hit');
    } else if (src === 'lease') {
      l1.classList.add('is-miss');
      l2.classList.add('is-hit');
    } else {
      l1.classList.add('is-miss');
      l2.classList.add('is-miss');
      dht.classList.add('is-hit');
    }

    // Catat 5 permintaan terakhir untuk membandingkan cold vs warm latency
    ui.latencyLog.unshift({
      user: payload.user_id,
      source: src.toUpperCase(),
      latency: lat.toFixed(2),
      ver: payload.model_version || '—'
    });
    if (ui.latencyLog.length > 5) ui.latencyLog.pop();

    $('rec-latency-log').innerHTML = ui.latencyLog.map(function (entry, idx) {
      return (
        '<span class="latency-chip tabular">#' + (ui.latencyLog.length - idx) + ' ' +
        esc(entry.user) + ' · ' + esc(entry.source) + ' · ' + esc(entry.latency) + ' ms (' + esc(entry.ver) + ')</span>'
      );
    }).join('');
  }

  /**
   * Merender daftar item yang sudah dinilai user (membuktikan FR-06: item ternilai dikeluarkan).
   * @param {Object} payload - Payload rekomendasi.
   */
  function renderRatedHistory(payload) {
    var container = $('rec-rated-list');
    if (payload.cold_start) {
      container.innerHTML = '<span class="muted">User belum memiliki rating (menggunakan fallback populer).</span>';
      return;
    }
    var rated = payload.rated_items || (payload.anchor_item ? [payload.anchor_item] : []);
    if (rated.length === 0) {
      container.innerHTML = '<span class="muted">Profil terdeteksi; item yang pernah dinilai disaring di server.</span>';
      return;
    }
    container.innerHTML = rated.map(function (item) {
      return '<span class="attr-chip">' + esc(item.item_id) + ' · ' + esc(item.title) + '</span>';
    }).join('');
  }

  /**
   * Merender deretan kartu item bergaya beranda layanan streaming ke dalam wadah rak.
   * @param {HTMLElement} container - Elemen wadah rak kartu.
   * @param {Array<Object>} items - Daftar item rekomendasi.
   */
  function renderCardList(container, items) {
    if (!items || items.length === 0) {
      container.innerHTML = '<p class="empty-hint">Tidak ada item pada baris ini.</p>';
      return;
    }
    container.innerHTML = items.map(function (item) {
      var pct = Math.round(Number(item.score || 0) * 100);
      return (
        '<button type="button" class="media-card" data-item-id="' + esc(item.item_id) + '">' +
        '  <div class="media-card__poster">' +
             buildPosterSvg(item) +
        '    <span class="media-card__score tabular">' + pct + '%</span>' +
        '  </div>' +
        '  <div class="media-card__body">' +
        '    <span class="media-card__title" title="' + esc(item.title) + '">' + esc(item.title) + '</span>' +
        '    <div class="media-card__meta"><span>' + esc(item.category || 'Item') + '</span><span class="mono tabular">' + Number(item.score || 0).toFixed(3) + '</span></div>' +
        '    <span class="media-card__reason">' + esc(item.reason || '') + '</span>' +
        '  </div>' +
        '</button>'
      );
    }).join('');
  }

  /**
   * Memperbarui seluruh tampilan panel Recommend (mode Streaming Showcase maupun mode Tabel).
   * @param {Object} payload - Payload JSON dari endpoint rekomendasi.
   * @param {number} clientMs - Latensi terukur di browser.
   */
  function renderRecommendations(payload, clientMs) {
    ui.lastRecPayload = payload;
    renderCacheTrace(payload, clientMs);
    renderRatedHistory(payload);

    $('stream-primary-title').textContent = payload.cold_start
      ? 'Populer untuk Pengguna Baru (' + payload.user_id + ')'
      : 'Rekomendasi untuk ' + payload.user_id;
    $('stream-primary-count').textContent = (payload.recommendations || []).length + ' item';
    renderCardList($('shelf-primary'), payload.recommendations);

    // Baris "Karena kamu menyukai X" hanya muncul untuk pengguna yang sudah punya riwayat
    var secBecause = $('section-because');
    if (!payload.cold_start && payload.anchor_item && payload.because_you_liked && payload.because_you_liked.length > 0) {
      secBecause.hidden = false;
      $('stream-because-title').textContent = 'Karena kamu menyukai ' + payload.anchor_item.title;
      renderCardList($('shelf-because'), payload.because_you_liked);
    } else {
      secBecause.hidden = true;
    }

    renderCardList($('shelf-popular'), payload.popular || payload.recommendations);

    // Merender tabel detail skor untuk inspeksi teknis (Fase 1 PRD)
    var tbody = $('rec-table-body');
    var rows = payload.recommendations || [];
    if (rows.length === 0) {
      tbody.innerHTML = '<tr><td colspan="7" class="muted">Tidak ada rekomendasi.</td></tr>';
    } else {
      tbody.innerHTML = rows.map(function (item, idx) {
        return (
          '<tr>' +
          '<td class="mono tabular">' + esc(item.rank || idx + 1) + '</td>' +
          '<td class="mono">' + esc(item.item_id) + '</td>' +
          '<td><strong>' + esc(item.title) + '</strong></td>' +
          '<td>' + esc(item.category || '—') + '</td>' +
          '<td class="num">' + Number(item.score || 0).toFixed(4) + '</td>' +
          '<td class="muted">' + esc(item.reason || '—') + '</td>' +
          '<td class="mono muted">' + esc(item.chord_key || ('m:' + (payload.model_version || 'v1') + ':i:' + item.item_id)) + '</td>' +
          '</tr>'
        );
      }).join('');
    }
  }

  /**
   * Mengambil data rekomendasi berdasarkan input User ID dan Limit pada form panel Recommend,
   * disertai validasi klien yang memunculkan banner RFC 9457 jika input tidak valid.
   */
  async function loadRecommendations() {
    clearError();
    var userId = $('rec-user-id').value.trim();
    var limit = Number($('rec-limit').value);
    if (!userId) {
      showError({ status: 400, title: 'User ID Wajib Diisi', detail: 'Masukkan User ID (misalnya u-101 atau u-999).', instance: '/api/v1/users//recommendations' });
      return;
    }
    if (isNaN(limit) || limit < 1 || limit > 50) {
      showError({ status: 400, title: 'Limit Tidak Valid', detail: 'Nilai limit harus berada di antara 1 sampai 50.', instance: '/api/v1/users/' + userId + '/recommendations' });
      return;
    }

    var btn = $('btn-fetch-rec');
    btn.disabled = true;
    try {
      var res = await global.COCOK_API.getRecommendations(userId, limit);
      renderRecommendations(res.data, res.clientMs);
    } catch (err) {
      showError(err);
    } finally {
      btn.disabled = false;
    }
  }

  /**
   * Mencari objek item di dalam payload rekomendasi terakhir berdasarkan item_id.
   * @param {string} itemId - ID item yang diklik.
   * @returns {Object|null} Objek item atau null bila tidak ada.
   */
  function findItemById(itemId) {
    if (!ui.lastRecPayload) return null;
    var lists = [ui.lastRecPayload.recommendations, ui.lastRecPayload.because_you_liked, ui.lastRecPayload.popular];
    for (var i = 0; i < lists.length; i++) {
      var list = lists[i] || [];
      for (var j = 0; j < list.length; j++) {
        if (list[j].item_id === itemId) return list[j];
      }
    }
    return null;
  }

  /**
   * Membuka modal detail item untuk menampilkan skor similaritas, alasan, dan kunci Chord DHT.
   * @param {string} itemId - ID item target.
   * @param {HTMLElement} triggerEl - Elemen tombol pemicu agar fokus dapat dikembalikan saat tutup.
   */
  function openItemModal(itemId, triggerEl) {
    var item = findItemById(itemId);
    if (!item) return;
    ui.lastFocusedBeforeModal = triggerEl || document.activeElement;
    $('modal-item-id').textContent = item.item_id;
    $('modal-item-title').textContent = item.title;

    var ver = (ui.lastRecPayload && ui.lastRecPayload.model_version) || 'v1';
    var chordKey = item.chord_key || ('m:' + ver + ':i:' + item.item_id);
    $('modal-item-body').innerHTML =
      '<div class="modal__row"><span>Kategori</span><strong>' + esc(item.category || '—') + ' (' + esc(item.year || '—') + ')</strong></div>' +
      '<div class="modal__row"><span>Skor Similaritas</span><strong class="mono tabular">' + Number(item.score || 0).toFixed(4) + '</strong></div>' +
      '<div class="modal__row"><span>Alasan</span><strong>' + esc(item.reason || '—') + '</strong></div>' +
      '<div class="modal__row"><span>Kunci Chord DHT</span><code class="mono">' + esc(chordKey) + '</code></div>';
    $('item-modal').hidden = false;
    $('btn-close-modal').focus();
  }

  /** Menutup modal detail item dan mengembalikan fokus ke tombol kartu pemicu sebelumnya. */
  function closeItemModal() {
    $('item-modal').hidden = true;
    if (ui.lastFocusedBeforeModal && typeof ui.lastFocusedBeforeModal.focus === 'function') {
      ui.lastFocusedBeforeModal.focus();
    }
  }

  /**
   * Menjaga fokus tombol Tab / Shift+Tab tetap di dalam dialog modal saat terbuka (focus trap).
   * @param {KeyboardEvent} e - Event keyboard.
   */
  function trapModalFocus(e) {
    if (e.key !== 'Tab' || $('item-modal').hidden) return;
    var modalEl = $('item-modal').querySelector('.modal');
    var focusables = modalEl.querySelectorAll('button, [href], input, select, textarea, [tabindex]:not([tabindex="-1"])');
    if (focusables.length === 0) return;
    var first = focusables[0];
    var last = focusables[focusables.length - 1];
    if (e.shiftKey && document.activeElement === first) {
      e.preventDefault();
      last.focus();
    } else if (!e.shiftKey && document.activeElement === last) {
      e.preventDefault();
      first.focus();
    }
  }

  /* ==================== PANEL TRAIN ==================== */

  /**
   * Menyinkronkan data job terbaru ke daftar riwayat job lokal UI.
   * @param {Object} job - Objek status job.
   */
  function syncJobRecord(job) {
    var idx = ui.jobHistory.findIndex(function (j) { return j.job_id === job.job_id; });
    if (idx === -1) {
      ui.jobHistory.unshift(job);
    } else {
      ui.jobHistory[idx] = job;
    }
    renderJobHistory();
  }

  /**
   * Merender daftar riwayat job training beserta ringkasan worker (P), durasi,
   * serta perbandingan speedup (mis. P=4 dibanding P=1) untuk Demo #2 & NFR-03.
   */
  function renderJobHistory() {
    var wrap = $('job-history-list');
    $('job-history-count').textContent = ui.jobHistory.length + ' job';

    // Hitung speedup otomatis jika terdapat job SUCCEEDED untuk P=1 dan P>1
    var succeeded = ui.jobHistory.filter(function (j) { return j.status === 'SUCCEEDED' && j.result && j.result.duration_ms > 0; });
    var baselineP1 = succeeded.find(function (j) { return (j.ranks || []).length === 1; });
    var multiP = succeeded.find(function (j) { return (j.ranks || []).length > 1; });
    var speedupBadge = $('job-speedup-badge');
    if (baselineP1 && multiP) {
      var ratio = baselineP1.result.duration_ms / multiP.result.duration_ms;
      speedupBadge.textContent = 'Speedup P=' + multiP.ranks.length + ' vs P=1: ' + ratio.toFixed(2) + 'x';
      speedupBadge.hidden = false;
    } else {
      speedupBadge.hidden = true;
    }

    if (ui.jobHistory.length === 0) {
      wrap.innerHTML = '<p class="empty-hint">Belum ada riwayat job.</p>';
      return;
    }
    wrap.innerHTML = ui.jobHistory.map(function (j) {
      var selected = j.job_id === ui.activeJobId ? ' is-selected' : '';
      var pCount = (j.ranks && j.ranks.length) || (j.params && j.params.max_workers) || '?';
      var durText = j.result && j.result.duration_ms ? ' · ' + j.result.duration_ms + ' ms' : '';
      return (
        '<button type="button" class="history-item' + selected + '" data-job-id="' + esc(j.job_id) + '">' +
        '  <span><strong class="mono">' + esc(j.job_id) + '</strong> <span class="muted">· P=' + esc(pCount) + ' · ' + esc(j.phase || j.status) + esc(durText) + '</span></span>' +
        '  <span class="mono tabular">' + esc(j.status) + ' (' + esc(j.progress_pct || 0) + '%)</span>' +
        '</button>'
      );
    }).join('');
  }

  /**
   * Merender monitor detail eksekusi job aktif: status, attempt, ETag/Last-Modified, 304 hits,
   * stepper 3 tahap (MapReduce -> Ring All-Pairs -> 2PC), progres rank, hasil Reduce, dan log Lamport.
   * @param {Object} job - Payload detail job.
   * @param {string} etag - Nilai header ETag terbaru.
   */
  function renderActiveJob(job, etag) {
    $('job-id-display').textContent = job.job_id;
    var statusBadge = $('job-status-badge');
    statusBadge.textContent = job.status;
    statusBadge.className = 'status-pill-sm status-pill-sm--' + String(job.status || '').toLowerCase();

    $('job-attempt-val').textContent = (job.attempt || 1) + ' / ' + (job.max_attempts || 3);
    $('job-etag-val').textContent = etag || job.updated_at || '—';
    $('job-304-val').textContent = String(ui.poll304Hits);
    $('job-pct-val').textContent = (job.progress_pct || 0) + '%';

    var actionBtn = $('btn-job-action');
    actionBtn.hidden = false;
    actionBtn.textContent = (job.status === 'PENDING' || job.status === 'RUNNING') ? 'Batalkan Job' : 'Hapus Rekaman';

    // Perbarui visualisasi stepper 3 fase eksekusi
    var stageOrder = ['MAP_REDUCE', 'RING_ALL_PAIRS', 'TWO_PHASE_COMMIT'];
    var activeIdx = stageOrder.indexOf(job.phase);
    var steps = $('job-stepper').querySelectorAll('.stepper__step');
    steps.forEach(function (el, idx) {
      el.classList.remove('is-active', 'is-done', 'is-aborted');
      if (job.status === 'SUCCEEDED' || job.phase === 'COMMITTED') {
        el.classList.add('is-done');
      } else if (job.status === 'FAILED') {
        if (idx < activeIdx) el.classList.add('is-done');
        else if (idx === activeIdx || (activeIdx === -1 && idx === 0)) el.classList.add('is-aborted');
      } else if (activeIdx !== -1) {
        if (idx < activeIdx) el.classList.add('is-done');
        else if (idx === activeIdx) el.classList.add('is-active');
      }
    });

    // Progres tiap rank MPI beserta cap jam logis Lamport
    var ranksWrap = $('job-ranks-list');
    var ranks = job.ranks || [];
    if (ranks.length === 0) {
      ranksWrap.innerHTML = '<p class="empty-hint">Menunggu scheduler mengalokasikan rank MPI...</p>';
    } else {
      ranksWrap.innerHTML = ranks.map(function (r) {
        return (
          '<div class="rank-row">' +
          '  <span class="mono">Rank ' + esc(r.rank) + ' (' + esc(r.worker_id) + ')</span>' +
          '  <div class="progress-track"><div class="progress-fill" style="width:' + Math.min(100, Number(r.progress_pct || 0)) + '%"></div></div>' +
          '  <span class="mono tabular muted">L:' + esc(r.lamport_ts || 0) + '</span>' +
          '</div>'
        );
      }).join('');
    }

    // Ringkasan metrik hasil Reduce(Sum) saat job selesai
    var resStrip = $('job-result-strip');
    if (job.result) {
      resStrip.hidden = false;
      $('res-model-ver').textContent = (job.result.model_version || '—') + ' · ' + (job.result.two_phase_commit || '—');
      $('res-duration').textContent = (job.result.duration_ms || 0) + ' ms';
      $('res-pairs').textContent = Number(job.result.pairs_compared || 0).toLocaleString('id-ID');
      $('res-ratings').textContent = Number(job.result.total_ratings || 0).toLocaleString('id-ID');
      $('res-hitrate').textContent = job.result.taste_group_hit_rate
        ? Math.round(job.result.taste_group_hit_rate * 100) + '%'
        : '—';
    } else {
      resStrip.hidden = true;
    }

    // Render log urutan peristiwa Lamport & Vector Clock bila tersedia
    var eventsBox = $('job-events-box');
    var events = job.events || [];
    if (events.length > 0) {
      eventsBox.hidden = false;
      $('job-events-count').textContent = events.length + ' event';
      var listEl = $('job-events-list');
      listEl.innerHTML = events.map(function (ev) {
        var vc = ev.vector_clock ? JSON.stringify(ev.vector_clock) : '';
        return (
          '<div class="event-log-line">' +
          '<span class="event-log-lamport">[L:' + esc(ev.lamport_ts) + ']</span>' +
          '<span class="muted">(' + esc(ev.node_id || 'node') + ')</span>' +
          '<span>' + esc(ev.message) + (vc ? ' <span class="muted">' + esc(vc) + '</span>' : '') + '</span>' +
          '</div>'
        );
      }).join('');
      listEl.scrollTop = listEl.scrollHeight;
    } else {
      eventsBox.hidden = true;
    }

    if (job.error) {
      showError(job.error);
    }
  }

  /**
   * Melakukan satu siklus polling GET /api/v1/jobs/{id}.
   * Menghitung respons 304 Not Modified ketika ETag/Last-Modified belum berubah dan menghentikan polling bila terminal.
   */
  async function pollActiveJob() {
    if (!ui.activeJobId) return;
    try {
      var res = await global.COCOK_API.getJob(ui.activeJobId);
      if (res.notModified) {
        ui.poll304Hits += 1;
        $('job-304-val').textContent = String(ui.poll304Hits);
        return;
      }
      renderActiveJob(res.data, res.etag || res.lastModified);
      syncJobRecord(res.data);

      if (res.data.status === 'SUCCEEDED' || res.data.status === 'FAILED' || res.data.status === 'CANCELLED') {
        stopJobPolling();
        refreshCluster();
      }
    } catch (err) {
      showError(err);
      stopJobPolling();
    }
  }

  /**
   * Memulai polling berkala setiap 450 ms untuk memantau job tertentu.
   * @param {string} jobId - ID job yang akan dipantau.
   */
  function startJobPolling(jobId) {
    stopJobPolling();
    ui.activeJobId = jobId;
    ui.poll304Hits = 0;
    pollActiveJob();
    ui.jobTimer = setInterval(pollActiveJob, 450);
  }

  /** Menghentikan interval polling job aktif. */
  function stopJobPolling() {
    if (ui.jobTimer) {
      clearInterval(ui.jobTimer);
      ui.jobTimer = null;
    }
  }

  /**
   * Menangani submit form Train (POST /api/v1/jobs), termasuk validasi JSON inline
   * dan simulasi pengiriman ulang duplikat RPC (at-most-once).
   * @param {SubmitEvent} e - Event submit form.
   */
  async function handleSubmitTrain(e) {
    e.preventDefault();
    clearError();

    var source = $('train-source').value;
    var ratingsJson = null;
    if (source === 'json') {
      try {
        ratingsJson = JSON.parse($('train-ratings-json').value || '[]');
      } catch (_) {
        showError({ status: 400, title: 'JSON Tidak Valid', detail: 'Format ratings JSON tidak bisa di-parse.', instance: '/api/v1/jobs' });
        return;
      }
    }

    var reqRaw = $('train-requirements').value.trim();
    var payload = {
      type: 'train',
      dataset: {
        source: source,
        seed: Number($('train-seed').value),
        num_users: Number($('train-users').value),
        num_items: Number($('train-items').value),
        ratings_json: ratingsJson
      },
      k: Number($('train-k').value),
      max_workers: Number($('train-max-workers').value),
      requirements: reqRaw ? reqRaw.split(',').map(function (s) { return s.trim(); }).filter(Boolean) : [],
      requirements_raw: reqRaw,
      throttle_ms: Number($('train-throttle').value)
    };

    var simOpts = {
      faultWorkerCrash: $('sim-fault-worker-crash').checked,
      faultAbort2pc: $('sim-fault-2pc-abort').checked
    };

    var dupTest = global.COCOK_API.getMode() === 'mock' && $('sim-fault-dup-submit').checked;
    if (dupTest) {
      simOpts.idempotencyKey = 'dup-' + Date.now();
    }

    var btn = $('btn-submit-train');
    btn.disabled = true;
    try {
      var created = await global.COCOK_API.submitJob(payload, simOpts);
      if (dupTest) {
        // Simulasi retry RPC akibat balasan hilang -> harus mengembalikan job_id yang sama persis
        await global.COCOK_API.submitJob(payload, simOpts);
      }
      startJobPolling(created.job_id);
    } catch (err) {
      showError(err);
    } finally {
      btn.disabled = false;
    }
  }

  /**
   * Menangani tombol aksi job (membatalkan job aktif atau menghapus rekaman job terminal).
   */
  async function handleJobAction() {
    if (!ui.activeJobId) return;
    clearError();
    try {
      var res = await global.COCOK_API.deleteJob(ui.activeJobId);
      if (res.action === 'deleted') {
        ui.jobHistory = ui.jobHistory.filter(function (j) { return j.job_id !== ui.activeJobId; });
        ui.activeJobId = null;
        stopJobPolling();
        $('job-id-display').textContent = 'Belum ada job aktif';
        $('job-status-badge').textContent = '—';
        $('job-status-badge').className = 'status-pill-sm';
        $('btn-job-action').hidden = true;
        $('job-ranks-list').innerHTML = '<p class="empty-hint">Job dihapus.</p>';
        $('job-result-strip').hidden = true;
        $('job-events-box').hidden = true;
        renderJobHistory();
      } else {
        await pollActiveJob();
      }
    } catch (err) {
      showError(err);
    }
  }

  /* ==================== PANEL CLUSTER ==================== */

  /**
   * Mencari successor hidup berikutnya di cincin Chord sebagai pemegang backup replika (R=2).
   * @param {Array<Object>} workers - Daftar node.
   * @param {string} nodeId - ID node primary terpilih.
   * @returns {Object|null} Node backup successor atau null jika tidak ada node hidup lain.
   */
  function findBackupSuccessor(workers, nodeId) {
    var idx = workers.findIndex(function (w) { return w.id === nodeId; });
    if (idx === -1 || workers.length < 2) return null;
    for (var offset = 1; offset < workers.length; offset++) {
      var candidate = workers[(idx + offset) % workers.length];
      if (candidate.status === 'alive') return candidate;
    }
    return null;
  }

  /**
   * Memperbarui teks inspektor cincin Chord saat user mengklik salah satu node di diagram SVG.
   * @param {Array<Object>} workers - Daftar node.
   */
  function updateRingInspector(workers) {
    var box = $('ring-node-inspector');
    if (!ui.selectedRingNodeId) {
      box.textContent = 'Klik salah satu node pada cincin untuk melihat successor backup replika (R=2).';
      return;
    }
    var primary = workers.find(function (w) { return w.id === ui.selectedRingNodeId; });
    if (!primary) {
      box.textContent = 'Node tidak ditemukan.';
      return;
    }
    var backup = findBackupSuccessor(workers, primary.id);
    box.innerHTML =
      '<strong>Primary:</strong> <code class="mono">' + esc(primary.id) + ' (' + esc(primary.chord_id || '—') + ')</code> · ' +
      '<strong>Backup R=2:</strong> <code class="mono">' + esc(backup ? backup.id + ' (' + (backup.chord_id || '—') + ')' : 'tidak tersedia') + '</code>';
  }

  /**
   * Menggambar diagram SVG cincin Chord DHT 32-bit beserta posisi setiap node worker
   * dan panah garis putus-putus Primary -> Backup (R=2) jika ada node yang dipilih.
   * @param {Array<Object>} workers - Daftar node worker dari snapshot cluster.
   */
  function renderChordRing(workers) {
    var svg = $('chord-ring-svg');
    var cx = 150;
    var cy = 150;
    var r = 104;
    var count = workers.length || 1;

    var coords = {};
    workers.forEach(function (w, idx) {
      var angle = (Math.PI * 2 * idx) / count - Math.PI / 2;
      coords[w.id] = {
        nx: cx + r * Math.cos(angle),
        ny: cy + r * Math.sin(angle),
        lx: cx + (r + 24) * Math.cos(angle),
        ly: cy + (r + 24) * Math.sin(angle)
      };
    });

    var parts = [
      '<circle cx="' + cx + '" cy="' + cy + '" r="' + r + '" fill="none" stroke="rgba(255,255,255,0.12)" stroke-width="2"/>',
      '<text x="' + cx + '" y="' + (cy - 6) + '" text-anchor="middle" fill="#a1a1aa" font-family="monospace" font-size="11">CHORD 32-BIT</text>',
      '<text x="' + cx + '" y="' + (cy + 12) + '" text-anchor="middle" fill="#f4f4f5" font-family="monospace" font-size="12" font-weight="600">R = 2 Replica</text>'
    ];

    // Gambar garis hubungan Primary -> Backup jika ada node yang dipilih
    if (ui.selectedRingNodeId && coords[ui.selectedRingNodeId]) {
      var backup = findBackupSuccessor(workers, ui.selectedRingNodeId);
      if (backup && coords[backup.id]) {
        var p1 = coords[ui.selectedRingNodeId];
        var p2 = coords[backup.id];
        parts.push(
          '<line x1="' + p1.nx.toFixed(1) + '" y1="' + p1.ny.toFixed(1) + '" x2="' + p2.nx.toFixed(1) + '" y2="' + p2.ny.toFixed(1) + '" stroke="#f59e0b" stroke-width="2" stroke-dasharray="4 3"/>'
        );
      }
    }

    workers.forEach(function (w) {
      var c = coords[w.id];
      var isSelected = w.id === ui.selectedRingNodeId;
      var fill = w.status !== 'alive' ? '#ef4444' : (w.is_master || w.is_acting_master ? '#10b981' : '#0ea5e9');
      var ringStroke = isSelected ? '#f59e0b' : (w.is_master || w.is_acting_master ? '#6ee7b7' : '#0b0d10');
      var roleTag = w.is_master ? ' (M)' : (w.is_acting_master ? ' (AM)' : '');

      parts.push(
        '<g class="ring-node-hit" data-ring-node="' + esc(w.id) + '" tabindex="0" role="button" aria-label="Inspeksi node ' + esc(w.id) + '">' +
        '<circle cx="' + c.nx.toFixed(1) + '" cy="' + c.ny.toFixed(1) + '" r="' + (isSelected ? 13 : 11) + '" fill="' + fill + '" stroke="' + ringStroke + '" stroke-width="2.5"/>' +
        '<text x="' + c.lx.toFixed(1) + '" y="' + (c.ly + 4).toFixed(1) + '" text-anchor="middle" fill="#e4e4e7" font-family="monospace" font-size="11">' + esc(w.id + roleTag) + '</text>' +
        '</g>'
      );
    });

    svg.innerHTML = parts.join('');
    updateRingInspector(workers);
  }

  /**
   * Memperbarui indikator status global pada topbar, KPI Cluster, tabel worker, dan ringkasan model.
   * @param {Object} data - Payload JSON dari GET /api/v1/cluster.
   */
  function renderCluster(data) {
    ui.lastClusterData = data;
    var workers = data.workers || [];
    var aliveWorkers = workers.filter(function (w) { return w.status === 'alive'; });
    var master = data.master || {};
    var model = data.active_model || {};
    var ring = data.chord_ring || {};
    var isElecting = master.role === 'electing' || master.election_in_progress;

    // Sumber kebenaran tunggal untuk status pill di header
    var dot = $('global-status-dot');
    dot.className = 'status-dot ' + (
      master.role === 'unreachable' || aliveWorkers.length === 0
        ? 'status-dot--err'
        : (isElecting || aliveWorkers.length < workers.length || master.role === 'acting_master' ? 'status-dot--warn' : 'status-dot--ok')
    );

    if (isElecting) {
      $('global-status-text').textContent = aliveWorkers.length + '/' + workers.length + ' alive · Bully Election... · ' + (model.version || 'no model');
    } else {
      $('global-status-text').textContent =
        aliveWorkers.length + '/' + workers.length + ' alive · ' +
        (master.role === 'acting_master' ? 'Acting ' : '') +
        (master.node_id || 'none') + ' · ' + (model.version || 'no model');
    }

    // KPI 4 kolom
    $('kpi-workers').textContent = aliveWorkers.length + ' / ' + workers.length;
    $('kpi-ring').textContent = (ring.bits || 32) + '-bit · R=' + (ring.replication_factor || 2);
    $('kpi-model').textContent = model.version || 'none';
    $('kpi-master').textContent = isElecting
      ? 'Bully Election...'
      : (master.node_id || '—') + ' (' + (master.role || '—') + ')';

    renderChordRing(workers);

    var isMock = global.COCOK_API.getMode() === 'mock';
    $('cluster-sim-controls').hidden = !isMock;
    $('th-sim-action').hidden = !isMock;

    var tbody = $('cluster-workers-body');
    tbody.innerHTML = workers.map(function (w) {
      var roleLabel = w.is_master ? 'Master' : (w.is_acting_master ? 'Acting Master' : 'Worker');
      var attrs = w.attributes || {};
      var attrHtml = Object.keys(attrs).map(function (k) {
        return '<span class="attr-chip">' + esc(k + '=' + attrs[k]) + '</span>';
      }).join('');
      var statusDotCls = w.status === 'alive' ? 'status-dot--ok' : 'status-dot--err';
      var actionCell = isMock
        ? '<td><button type="button" class="btn btn--secondary btn--sm" data-toggle-worker="' + esc(w.id) + '">' +
          (w.status === 'alive' ? 'Matikan' : 'Hidupkan') + '</button></td>'
        : '';

      return (
        '<tr>' +
        '<td class="mono"><strong>' + esc(w.id) + '</strong><br><small class="muted">' + esc(w.address) + '</small></td>' +
        '<td><span class="status-dot ' + statusDotCls + '" style="display:inline-block;margin-right:6px;"></span>' + esc(w.status) + '</td>' +
        '<td>' + esc(roleLabel) + '</td>' +
        '<td class="mono muted">' + esc(w.chord_id || '—') + '</td>' +
        '<td><div class="attr-list">' + attrHtml + '</div></td>' +
        '<td class="num">' + (w.status === 'alive' ? Number(w.rtt_ms || 0).toFixed(2) + ' ms' : '—') + '</td>' +
        '<td class="num">' + (w.status === 'alive' ? (w.clock_offset_ms >= 0 ? '+' : '') + Number(w.clock_offset_ms || 0).toFixed(2) + ' ms' : '—') + '</td>' +
        actionCell +
        '</tr>'
      );
    }).join('');

    $('cluster-model-box').innerHTML =
      '<span><strong>model:current</strong>: <code class="mono">' + esc(model.version || '—') + '</code></span>' +
      '<span>Seed: <code class="mono">' + esc(model.seed || '—') + '</code></span>' +
      '<span>K: <code class="mono">' + esc(model.k_neighbors || '—') + '</code></span>' +
      '<span>Dataset: <code class="mono">' + esc(model.num_users || 0) + ' users / ' + esc(model.num_items || 0) + ' items</code></span>' +
      '<span>Commit: <code class="mono">' + esc(model.committed_at ? new Date(model.committed_at).toLocaleTimeString('id-ID') : '—') + '</code></span>';
  }

  /** Mengambil snapshot cluster terbaru dari Gateway atau Simulator. */
  async function refreshCluster() {
    try {
      var data = await global.COCOK_API.getCluster();
      renderCluster(data);
    } catch (err) {
      $('global-status-dot').className = 'status-dot status-dot--err';
      $('global-status-text').textContent = 'Gateway offline / error';
      if (ui.activePanel === 'cluster') showError(err);
    }
  }

  /* ==================== PENGATURAN MODE & INISIALISASI ==================== */

  /**
   * Mengatur mode API ('mock' atau 'live') serta menampilkan/menyembunyikan kontrol simulasi.
   * @param {string} mode - Target mode API.
   */
  function setApiMode(mode) {
    global.COCOK_API.setMode(mode);
    $('btn-mode-mock').classList.toggle('is-active', mode === 'mock');
    $('btn-mode-live').classList.toggle('is-active', mode === 'live');
    $('train-sim-faults').hidden = mode !== 'mock';
    $('btn-evict-edge').hidden = mode !== 'mock';
    $('btn-evict-all').hidden = mode !== 'mock';
    $('healthz-result').textContent = mode === 'mock'
      ? 'Mode Simulator aktif — tidak butuh server Go.'
      : 'Mode Live API aktif — mengarah ke ' + (global.COCOK_API.getBaseUrl() || window.location.origin);
    clearError();
    refreshCluster();
  }

  /** Mendaftarkan seluruh event listener interaksi pengguna pada DOM. */
  function bindEvents() {
    // Tab panel utama
    ['recommend', 'train', 'cluster'].forEach(function (name) {
      $('tab-' + name).addEventListener('click', function () {
        switchPanel(name);
      });
    });

    // Pengalih mode API & popover konfigurasi Gateway
    $('btn-mode-mock').addEventListener('click', function () { setApiMode('mock'); });
    $('btn-mode-live').addEventListener('click', function () { setApiMode('live'); });

    $('btn-toggle-settings').addEventListener('click', function (e) {
      e.stopPropagation();
      var pop = $('gateway-popover');
      var open = pop.hidden;
      pop.hidden = !open;
      $('btn-toggle-settings').setAttribute('aria-expanded', open ? 'true' : 'false');
    });
    $('btn-close-settings').addEventListener('click', function () {
      $('gateway-popover').hidden = true;
      $('btn-toggle-settings').setAttribute('aria-expanded', 'false');
    });
    document.addEventListener('click', function (e) {
      var pop = $('gateway-popover');
      if (!pop.hidden && !pop.contains(e.target) && e.target !== $('btn-toggle-settings')) {
        pop.hidden = true;
        $('btn-toggle-settings').setAttribute('aria-expanded', 'false');
      }
    });

    $('btn-save-base-url').addEventListener('click', function () {
      global.COCOK_API.setBaseUrl($('input-base-url').value);
      setApiMode('live');
      $('gateway-popover').hidden = true;
    });
    $('btn-test-health').addEventListener('click', async function () {
      try {
        var h = await global.COCOK_API.checkHealth();
        $('healthz-result').textContent = 'OK: ' + (h.role || 'gateway') + ' (uptime ' + (h.uptime_seconds || 0) + 's)';
      } catch (err) {
        $('healthz-result').textContent = 'Gagal: ' + (err.detail || err.message || 'tidak terjangkau');
      }
    });

    $('btn-dismiss-error').addEventListener('click', clearError);

    // Event panel Recommend
    $('form-recommend').addEventListener('submit', function (e) {
      e.preventDefault();
      loadRecommendations();
    });

    document.querySelectorAll('.preset-chip').forEach(function (chip) {
      chip.addEventListener('click', function () {
        document.querySelectorAll('.preset-chip').forEach(function (c) { c.classList.remove('is-selected'); });
        chip.classList.add('is-selected');
        $('rec-user-id').value = chip.getAttribute('data-user');
        loadRecommendations();
      });
    });

    $('btn-view-stream').addEventListener('click', function () {
      ui.viewMode = 'stream';
      $('btn-view-stream').classList.add('is-active');
      $('btn-view-table').classList.remove('is-active');
      $('rec-stream-view').hidden = false;
      $('rec-table-view').hidden = true;
    });
    $('btn-view-table').addEventListener('click', function () {
      ui.viewMode = 'table';
      $('btn-view-table').classList.add('is-active');
      $('btn-view-stream').classList.remove('is-active');
      $('rec-stream-view').hidden = true;
      $('rec-table-view').hidden = false;
    });

    $('btn-evict-edge').addEventListener('click', function () {
      global.COCOK_MOCK.evictEdgeCache();
      loadRecommendations();
    });
    $('btn-evict-all').addEventListener('click', function () {
      global.COCOK_MOCK.evictAllCaches();
      loadRecommendations();
    });

    // Delegasi klik kartu streaming untuk membuka modal detail item
    $('rec-stream-view').addEventListener('click', function (e) {
      var card = e.target.closest('.media-card');
      if (card) openItemModal(card.getAttribute('data-item-id'), card);
    });
    $('btn-close-modal').addEventListener('click', closeItemModal);
    $('btn-modal-done').addEventListener('click', closeItemModal);
    $('item-modal').addEventListener('click', function (e) {
      if (e.target === $('item-modal')) closeItemModal();
    });
    document.addEventListener('keydown', function (e) {
      if (e.key === 'Escape') {
        if (!$('item-modal').hidden) closeItemModal();
        if (!$('gateway-popover').hidden) {
          $('gateway-popover').hidden = true;
          $('btn-toggle-settings').setAttribute('aria-expanded', 'false');
        }
      }
      trapModalFocus(e);
    });

    // Event panel Train
    $('train-source').addEventListener('change', function () {
      var isJson = $('train-source').value === 'json';
      $('synthetic-params').hidden = isJson;
      $('inline-json-wrap').hidden = !isJson;
    });
    $('btn-fill-json-sample').addEventListener('click', function () {
      $('train-ratings-json').value = JSON.stringify([
        { user_id: 'u-101', item_id: 'i-014', rating: 5 },
        { user_id: 'u-101', item_id: 'i-088', rating: 5 },
        { user_id: 'u-204', item_id: 'i-021', rating: 5 },
        { user_id: 'u-318', item_id: 'i-031', rating: 4 }
      ], null, 2);
    });
    $('form-train').addEventListener('submit', handleSubmitTrain);
    $('btn-job-action').addEventListener('click', handleJobAction);
    $('form-lookup-job').addEventListener('submit', function (e) {
      e.preventDefault();
      var jid = $('input-lookup-job-id').value.trim();
      if (jid) startJobPolling(jid);
    });
    $('job-history-list').addEventListener('click', function (e) {
      var item = e.target.closest('.history-item');
      if (!item) return;
      startJobPolling(item.getAttribute('data-job-id'));
    });

    // Event panel Cluster
    $('btn-refresh-cluster').addEventListener('click', refreshCluster);
    $('btn-toggle-cluster-poll').addEventListener('click', function () {
      ui.clusterPollingEnabled = !ui.clusterPollingEnabled;
      $('btn-toggle-cluster-poll').textContent = ui.clusterPollingEnabled ? 'Auto-Refresh: Aktif' : 'Auto-Refresh: Jeda';
      $('btn-toggle-cluster-poll').setAttribute('aria-pressed', ui.clusterPollingEnabled ? 'true' : 'false');
    });
    $('chord-ring-svg').addEventListener('click', function (e) {
      var nodeEl = e.target.closest('[data-ring-node]');
      if (!nodeEl || !ui.lastClusterData) return;
      ui.selectedRingNodeId = nodeEl.getAttribute('data-ring-node');
      renderChordRing(ui.lastClusterData.workers || []);
    });
    $('chord-ring-svg').addEventListener('keydown', function (e) {
      if (e.key !== 'Enter' && e.key !== ' ') return;
      var nodeEl = e.target.closest('[data-ring-node]');
      if (!nodeEl || !ui.lastClusterData) return;
      e.preventDefault();
      ui.selectedRingNodeId = nodeEl.getAttribute('data-ring-node');
      renderChordRing(ui.lastClusterData.workers || []);
    });

    $('cluster-workers-body').addEventListener('click', function (e) {
      var btn = e.target.closest('[data-toggle-worker]');
      if (!btn) return;
      global.COCOK_MOCK.toggleWorker(btn.getAttribute('data-toggle-worker'));
      refreshCluster();
    });
    $('btn-sim-kill-master').addEventListener('click', function () {
      global.COCOK_MOCK.killMasterAndElect();
      refreshCluster();
    });
    $('btn-sim-reset-cluster').addEventListener('click', function () {
      global.COCOK_MOCK.resetCluster();
      refreshCluster();
    });
  }

  /** Titik masuk inisialisasi saat seluruh DOM halaman selesai dimuat. */
  document.addEventListener('DOMContentLoaded', function () {
    bindEvents();
    setApiMode('mock');
    loadRecommendations();
    ui.clusterTimer = setInterval(function () {
      if (ui.clusterPollingEnabled && !document.hidden) refreshCluster();
    }, 2000);
  });
})(window);
