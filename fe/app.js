/**
 * Controller Antarmuka Web COCOK (Vanilla JavaScript tanpa framework/build).
 * Tersambung langsung dengan REST API internal/gateway/gateway.go dan mendukung
 * deteksi otomatis server Go (/healthz) vs mode Simulator offline.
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
   * Menampilkan banner error terstruktur (mendukung problem+json maupun string error biasa).
   * @param {Object|string} err - Objek error atau pesan teks.
   */
  function showError(err) {
    var banner = $('error-banner');
    if (typeof err === 'string') {
      $('error-title').textContent = 'Terjadi Kesalahan';
      $('error-detail').textContent = err;
      $('error-meta').textContent = '';
    } else {
      $('error-title').textContent = (err.title || 'Terjadi Kesalahan') + (err.status ? ' (' + err.status + ')' : '');
      $('error-detail').textContent = err.detail || err.message || 'Permintaan gagal diproses.';
      $('error-meta').textContent = (err.type ? err.type + ' · ' : '') + (err.instance || '');
    }
    banner.hidden = false;
  }

  /** Menyembunyikan banner error global. */
  function clearError() {
    $('error-banner').hidden = true;
  }

  /**
   * Memformat chord_id uint32 (atau string hex) ke representasi heksadesimal 32-bit yang konsisten.
   * @param {number|string} chordId - Nilai identifier Chord 32-bit.
   * @returns {string} String hex seperti 0x1c2a9f10.
   */
  function formatChordHex(chordId) {
    if (chordId == null || chordId === '') return '—';
    if (typeof chordId === 'string' && chordId.indexOf('0x') === 0) return chordId;
    var num = Number(chordId);
    if (isNaN(num)) return String(chordId);
    return '0x' + (num >>> 0).toString(16).padStart(8, '0');
  }

  /**
   * Mengembalikan palet warna poster SVG berdasarkan kategori item dari dataset.go maupun katalog umum.
   * @param {string} cat - Nama kategori/genre.
   * @returns {Object} Objek warna latar, garis, dan aksen.
   */
  function categoryPalette(cat) {
    var map = {
      'Sci-Fi': { bg: '#0c1926', stroke: '#38bdf8', accent: '#0ea5e9' },
      'Aksi': { bg: '#221314', stroke: '#fb7185', accent: '#ef4444' },
      'Drama': { bg: '#1e1611', stroke: '#fbbf24', accent: '#f59e0b' },
      'Komedi': { bg: '#1c1b10', stroke: '#facc15', accent: '#eab308' },
      'Dokumenter': { bg: '#0d1d17', stroke: '#34d399', accent: '#10b981' },
      'Documentary': { bg: '#0d1d17', stroke: '#34d399', accent: '#10b981' },
      'Misteri': { bg: '#171321', stroke: '#c084fc', accent: '#a855f7' },
      'Animasi': { bg: '#0f1c20', stroke: '#2dd4bf', accent: '#14b8a6' },
      'Petualangan': { bg: '#181a10', stroke: '#a3e635', accent: '#84cc16' },
      'Thriller': { bg: '#201116', stroke: '#fb7185', accent: '#ef4444' }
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
    var idText = String(item.item_id || 'item-00000');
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
      '<text x="14" y="132" fill="#e4e4e7" font-family="monospace" font-size="11" opacity="0.75">' + esc(idText) + '</text>' +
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
   * Merender informasi anchor/item yang pernah dinilai agar pembuktian FR-06 (item ternilai dikeluarkan) terlihat jelas.
   */
  function renderRatedHistory(payload) {
    var container = $('rec-rated-list');
    if (payload.cold_start) {
      container.innerHTML = '<span class="muted">User belum memiliki rating (menggunakan fallback populer).</span>';
      return;
    }
    var rated = payload.rated_items || [];
    if (rated.length === 0 && payload.because_you_liked && payload.because_you_liked.anchor_item_id) {
      rated = [{
        item_id: payload.because_you_liked.anchor_item_id,
        title: payload.because_you_liked.anchor_title || payload.because_you_liked.anchor_item_id
      }];
    }
    if (rated.length === 0) {
      container.innerHTML = '<span class="muted">Profil terdeteksi; seluruh item yang pernah dinilai telah dikeluarkan dari hasil.</span>';
      return;
    }
    container.innerHTML = rated.map(function (item) {
      return '<span class="attr-chip">' + esc(item.item_id) + ' · ' + esc(item.title) + '</span>';
    }).join('');
  }

  /**
   * Merender deretan kartu item bergaya beranda layanan streaming ke dalam wadah rak.
   * Menampilkan skor aktual (Skor X.XX) karena agregasi CF gateway.go memakai pembobotan similaritas * rating.
   */
  function renderCardList(container, items) {
    if (!items || items.length === 0) {
      container.innerHTML = '<p class="empty-hint">Tidak ada item pada baris ini.</p>';
      return;
    }
    container.innerHTML = items.map(function (item) {
      var scoreText = Number(item.score || 0).toFixed(2);
      return (
        '<button type="button" class="media-card" data-item-id="' + esc(item.item_id) + '">' +
        '  <div class="media-card__poster">' +
             buildPosterSvg(item) +
        '    <span class="media-card__score tabular">Skor ' + esc(scoreText) + '</span>' +
        '  </div>' +
        '  <div class="media-card__body">' +
        '    <span class="media-card__title" title="' + esc(item.title || item.item_id) + '">' + esc(item.title || item.item_id) + '</span>' +
        '    <div class="media-card__meta"><span>' + esc(item.category || 'Item') + '</span><span class="mono tabular">' + Number(item.score || 0).toFixed(3) + '</span></div>' +
        '    <span class="media-card__reason">' + esc(item.reason || '') + '</span>' +
        '  </div>' +
        '</button>'
      );
    }).join('');
  }

  /**
   * Memperbarui seluruh tampilan panel Recommend (mode Streaming Showcase maupun mode Tabel).
   * Mendukung format object `because_you_liked: { anchor_item_id, anchor_title, items }` dari gateway.go.
   */
  function renderRecommendations(payload, clientMs) {
    ui.lastRecPayload = payload;
    renderCacheTrace(payload, clientMs);
    renderRatedHistory(payload);

    var recs = payload.recommendations || [];
    $('stream-primary-title').textContent = payload.cold_start
      ? 'Populer untuk Pengguna Baru (' + payload.user_id + ')'
      : 'Rekomendasi untuk ' + payload.user_id;
    $('stream-primary-count').textContent = recs.length + ' item';
    renderCardList($('shelf-primary'), recs);

    // Tangani format objek BecauseYouLikedShelf dari gateway.go (atau array jika fallback)
    var secBecause = $('section-because');
    var bObj = payload.because_you_liked;
    var bItems = Array.isArray(bObj) ? bObj : (bObj && Array.isArray(bObj.items) ? bObj.items : []);
    var anchorTitle = (!Array.isArray(bObj) && bObj && bObj.anchor_title) || '';

    if (!payload.cold_start && bItems.length > 0 && anchorTitle) {
      secBecause.hidden = false;
      $('stream-because-title').textContent = 'Karena kamu menyukai ' + anchorTitle;
      renderCardList($('shelf-because'), bItems);
    } else {
      secBecause.hidden = true;
    }

    renderCardList($('shelf-popular'), payload.popular || recs);

    // Merender tabel detail skor untuk inspeksi teknis (Fase 1 PRD)
    var tbody = $('rec-table-body');
    if (recs.length === 0) {
      tbody.innerHTML = '<tr><td colspan="7" class="muted">Tidak ada rekomendasi.</td></tr>';
    } else {
      var ver = payload.model_version || 'v1';
      tbody.innerHTML = recs.map(function (item, idx) {
        var cKey = payload.cold_start ? ('m:' + ver + ':popular') : ('m:' + ver + ':i:' + item.item_id);
        return (
          '<tr>' +
          '<td class="mono tabular">' + (idx + 1) + '</td>' +
          '<td class="mono">' + esc(item.item_id) + '</td>' +
          '<td><strong>' + esc(item.title || item.item_id) + '</strong></td>' +
          '<td>' + esc(item.category || '—') + '</td>' +
          '<td class="num">' + Number(item.score || 0).toFixed(4) + '</td>' +
          '<td class="muted">' + esc(item.reason || '—') + '</td>' +
          '<td class="mono muted">' + esc(cKey) + '</td>' +
          '</tr>'
        );
      }).join('');
    }
  }

  /**
   * Mengambil data rekomendasi berdasarkan input User ID dan Limit pada form panel Recommend.
   */
  async function loadRecommendations() {
    clearError();
    var userId = $('rec-user-id').value.trim();
    var limit = Number($('rec-limit').value);
    if (!userId) {
      showError({ status: 400, title: 'Invalid User ID', detail: 'user_id tidak boleh kosong (contoh: user-00001).', instance: '/api/v1/users//recommendations' });
      return;
    }
    if (isNaN(limit) || limit < 1 || limit > 50) {
      showError({ status: 400, title: 'Invalid Limit', detail: 'limit harus bilangan bulat antara 1 sampai 50.', instance: '/api/v1/users/' + userId + '/recommendations' });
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

  /** Mencari objek item di dalam payload rekomendasi terakhir berdasarkan item_id. */
  function findItemById(itemId) {
    if (!ui.lastRecPayload) return null;
    var bObj = ui.lastRecPayload.because_you_liked;
    var bItems = Array.isArray(bObj) ? bObj : (bObj && bObj.items) || [];
    var lists = [ui.lastRecPayload.recommendations, bItems, ui.lastRecPayload.popular];
    for (var i = 0; i < lists.length; i++) {
      var list = lists[i] || [];
      for (var j = 0; j < list.length; j++) {
        if (list[j].item_id === itemId) return list[j];
      }
    }
    return null;
  }

  /** Membuka modal detail item untuk menampilkan skor similaritas, alasan, dan kunci Chord DHT. */
  function openItemModal(itemId, triggerEl) {
    var item = findItemById(itemId);
    if (!item) return;
    ui.lastFocusedBeforeModal = triggerEl || document.activeElement;
    $('modal-item-id').textContent = item.item_id;
    $('modal-item-title').textContent = item.title || item.item_id;

    var ver = (ui.lastRecPayload && ui.lastRecPayload.model_version) || 'v1';
    var isPopularOnly = ui.lastRecPayload && ui.lastRecPayload.cold_start;
    var chordKey = isPopularOnly ? ('m:' + ver + ':popular') : ('m:' + ver + ':i:' + item.item_id);
    $('modal-item-body').innerHTML =
      '<div class="modal__row"><span>Kategori</span><strong>' + esc(item.category || '—') + '</strong></div>' +
      '<div class="modal__row"><span>Skor Rekomendasi</span><strong class="mono tabular">' + Number(item.score || 0).toFixed(4) + '</strong></div>' +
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

  /** Menjaga fokus tombol Tab / Shift+Tab tetap di dalam dialog modal saat terbuka (focus trap). */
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

  /** Menyinkronkan data job terbaru ke daftar riwayat job lokal UI. */
  function syncJobRecord(job) {
    var idx = ui.jobHistory.findIndex(function (j) { return j.job_id === job.job_id; });
    if (idx === -1) {
      ui.jobHistory.unshift(job);
    } else {
      ui.jobHistory[idx] = job;
    }
    renderJobHistory();
  }

  /** Merender daftar riwayat job training beserta jumlah worker (P), durasi, dan speedup. */
  function renderJobHistory() {
    var wrap = $('job-history-list');
    $('job-history-count').textContent = ui.jobHistory.length + ' job';

    var succeeded = ui.jobHistory.filter(function (j) { return j.state === 'SUCCEEDED' && j.result && j.result.duration_ms > 0; });
    var baselineP1 = succeeded.find(function (j) { return (j.world_size || (j.result && j.result.num_workers)) === 1; });
    var multiP = succeeded.find(function (j) { return (j.world_size || (j.result && j.result.num_workers)) > 1; });
    var speedupBadge = $('job-speedup-badge');
    if (baselineP1 && multiP) {
      var pMulti = multiP.world_size || multiP.result.num_workers;
      var ratio = baselineP1.result.duration_ms / multiP.result.duration_ms;
      speedupBadge.textContent = 'Speedup P=' + pMulti + ' vs P=1: ' + ratio.toFixed(2) + 'x';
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
      var pCount = j.world_size || (j.result && j.result.num_workers) || '?';
      var durText = j.result && j.result.duration_ms != null ? ' · ' + j.result.duration_ms + ' ms' : '';
      return (
        '<button type="button" class="history-item' + selected + '" data-job-id="' + esc(j.job_id) + '">' +
        '  <span><strong class="mono">' + esc(j.job_id) + '</strong> <span class="muted">· P=' + esc(pCount) + esc(durText) + '</span></span>' +
        '  <span class="mono tabular">' + esc(j.state) + '</span>' +
        '</button>'
      );
    }).join('');
  }

  /**
   * Merender monitor detail eksekusi JobJSON milik gateway.go (`state`, `world_size`, `attempt`,
   * `result`, `error`, serta telemetry tambahan `ranks`/`events` jika disediakan simulator).
   */
  function renderActiveJob(job, etag) {
    var st = job.state || 'UNKNOWN';
    $('job-id-display').textContent = job.job_id;
    var statusBadge = $('job-status-badge');
    statusBadge.textContent = st;
    statusBadge.className = 'status-pill-sm status-pill-sm--' + st.toLowerCase();

    $('job-attempt-val').textContent = (job.attempt || 1) + ' / 3';
    $('job-etag-val').textContent = etag || job.updated_at || '—';
    $('job-304-val').textContent = String(ui.poll304Hits);
    $('job-pct-val').textContent = String(job.world_size || (job.result && job.result.num_workers) || '—');

    var actionBtn = $('btn-job-action');
    actionBtn.hidden = false;
    actionBtn.textContent = (st === 'PENDING' || st === 'RUNNING') ? 'Batalkan Job' : 'Hapus Rekaman';

    // Perbarui visualisasi stepper 3 fase eksekusi
    var stageOrder = ['MAP_REDUCE', 'RING_ALL_PAIRS', 'TWO_PHASE_COMMIT'];
    var activeIdx = stageOrder.indexOf(job.phase || '');
    var steps = $('job-stepper').querySelectorAll('.stepper__step');
    steps.forEach(function (el, idx) {
      el.classList.remove('is-active', 'is-done', 'is-aborted');
      if (st === 'SUCCEEDED' || job.phase === 'COMMITTED') {
        el.classList.add('is-done');
      } else if (st === 'FAILED') {
        if (idx < activeIdx) el.classList.add('is-done');
        else if (idx === activeIdx || (activeIdx === -1 && idx === 2)) el.classList.add('is-aborted');
      } else if (st === 'RUNNING') {
        if (activeIdx !== -1) {
          if (idx < activeIdx) el.classList.add('is-done');
          else if (idx === activeIdx) el.classList.add('is-active');
        } else {
          // Pada Live API (tanpa field phase), tandai langkah sedang berjalan paralel
          el.classList.add('is-active');
        }
      }
    });

    // Progres per rank MPI: gunakan ranks[] dari simulator atau world_size dari Live API
    var ranksWrap = $('job-ranks-list');
    var ranks = job.ranks || [];
    if (ranks.length > 0) {
      ranksWrap.innerHTML = ranks.map(function (r) {
        return (
          '<div class="rank-row">' +
          '  <span class="mono">Rank ' + esc(r.rank) + ' (' + esc(r.worker_id) + ')</span>' +
          '  <div class="progress-track"><div class="progress-fill" style="width:' + Math.min(100, Number(r.progress_pct || 0)) + '%"></div></div>' +
          '  <span class="mono tabular muted">L:' + esc(r.lamport_ts || 0) + '</span>' +
          '</div>'
        );
      }).join('');
    } else if (job.world_size > 0) {
      var fallbackPct = st === 'SUCCEEDED' ? 100 : (st === 'RUNNING' ? 60 : 0);
      var rowsHtml = [];
      for (var rIdx = 0; rIdx < job.world_size; rIdx++) {
        rowsHtml.push(
          '<div class="rank-row">' +
          '  <span class="mono">MPI Rank ' + rIdx + '</span>' +
          '  <div class="progress-track"><div class="progress-fill" style="width:' + fallbackPct + '%"></div></div>' +
          '  <span class="mono tabular muted">' + esc(st) + '</span>' +
          '</div>'
        );
      }
      ranksWrap.innerHTML = rowsHtml.join('');
    } else {
      ranksWrap.innerHTML = '<p class="empty-hint">Menunggu scheduler mengalokasikan rank MPI...</p>';
    }

    // Ringkasan metrik hasil JobResultJSON Go
    var resStrip = $('job-result-strip');
    if (job.result) {
      resStrip.hidden = false;
      var commitTag = job.result.committed ? 'COMMITTED' : 'ABORTED';
      $('res-model-ver').textContent = (job.result.model_version || '—') + ' · ' + commitTag;
      $('res-duration').textContent =
        (job.result.duration_ms || 0) + ' ms (' + (job.result.phase_a_ms || 0) + '/' + (job.result.phase_b_ms || 0) + ')';
      $('res-pairs').textContent = Number(job.result.pairs_compared || 0).toLocaleString('id-ID');
      $('res-coraters').textContent = Number(job.result.co_rated_pairs || 0).toLocaleString('id-ID');
      $('res-ratings').textContent = Number(job.result.total_ratings || 0).toLocaleString('id-ID');
    } else {
      resStrip.hidden = true;
    }

    // Render log Lamport & Vector Clock bila tersedia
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
      showError(typeof job.error === 'string'
        ? { status: 500, title: 'Job Execution Error', detail: job.error, instance: '/api/v1/jobs/' + job.job_id }
        : job.error);
    }
  }

  /** Melakukan satu siklus polling GET /api/v1/jobs/{id} dengan Conditional GET (304). */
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

      var st = res.data.state;
      if (st === 'SUCCEEDED' || st === 'FAILED' || st === 'CANCELLED') {
        stopJobPolling();
        refreshCluster();
      }
    } catch (err) {
      showError(err);
      stopJobPolling();
    }
  }

  /** Memulai polling berkala setiap 450 ms untuk memantau job tertentu. */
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
   * Menangani submit form Train (POST /api/v1/jobs).
   * Membentuk JSON flat persis seperti submitJobJSONRequest pada gateway.go (DisallowUnknownFields).
   */
  async function handleSubmitTrain(e) {
    e.preventDefault();
    clearError();

    var source = $('train-source').value;
    var inlineRatings = [];
    if (source === 'inline') {
      try {
        inlineRatings = JSON.parse($('train-ratings-json').value || '[]');
      } catch (_) {
        showError({ status: 400, title: 'Invalid JSON', detail: 'Format inline_ratings JSON tidak dapat di-parse.', instance: '/api/v1/jobs' });
        return;
      }
    }

    var reqRaw = $('train-requirements').value.trim();
    var payload = {
      job_type: 'train',
      source: source,
      seed: Number($('train-seed').value) || 42,
      num_users: Number($('train-users').value) || 0,
      num_items: Number($('train-items').value) || 0,
      num_clusters: Number($('train-clusters').value) || 5,
      top_k: Number($('train-k').value) || 15,
      max_workers: Number($('train-max-workers').value) || 0,
      requirements: reqRaw ? reqRaw.split(',').map(function (s) { return s.trim(); }).filter(Boolean) : [],
      throttle_ms: Number($('train-throttle').value) || 0,
      dataset_path: source === 'movielens' ? $('train-dataset-path').value.trim() : '',
      inline_ratings: source === 'inline' ? inlineRatings : []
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
   * Memakai format respons DeleteJob Go: `{ deleted, cancelled, final_state }`.
   */
  async function handleJobAction() {
    if (!ui.activeJobId) return;
    clearError();
    try {
      var res = await global.COCOK_API.deleteJob(ui.activeJobId);
      if (res && res.deleted && !res.cancelled) {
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

  /** Mengurutkan node berdasarkan chord_id numerik menaik agar cincin sesuai urutan hash Chord. */
  function sortWorkersByChord(workers) {
    return (workers || []).slice().sort(function (a, b) {
      return (Number(a.chord_id) >>> 0) - (Number(b.chord_id) >>> 0);
    });
  }

  /** Mencari successor hidup berikutnya di cincin Chord yang sudah terurut sebagai pemegang backup replika (R=2). */
  function findBackupSuccessor(sortedWorkers, workerId) {
    var idx = sortedWorkers.findIndex(function (w) { return w.worker_id === workerId; });
    if (idx === -1 || sortedWorkers.length < 2) return null;
    for (var offset = 1; offset < sortedWorkers.length; offset++) {
      var candidate = sortedWorkers[(idx + offset) % sortedWorkers.length];
      if (candidate.status !== 'WORKER_STATUS_DEAD') return candidate;
    }
    return null;
  }

  /** Memperbarui teks inspektor cincin Chord saat user memilih salah satu node pada diagram SVG. */
  function updateRingInspector(sortedWorkers) {
    var box = $('ring-node-inspector');
    if (!ui.selectedRingNodeId) {
      box.textContent = 'Klik salah satu node pada cincin untuk melihat successor backup replika (R=2).';
      return;
    }
    var primary = sortedWorkers.find(function (w) { return w.worker_id === ui.selectedRingNodeId; });
    if (!primary) {
      box.textContent = 'Node tidak ditemukan pada ring.';
      return;
    }
    var backup = findBackupSuccessor(sortedWorkers, primary.worker_id);
    box.innerHTML =
      '<strong>Primary:</strong> <code class="mono">' + esc(primary.worker_id) + ' (' + esc(formatChordHex(primary.chord_id)) + ')</code> · ' +
      '<strong>Backup R=2:</strong> <code class="mono">' + esc(backup ? backup.worker_id + ' (' + formatChordHex(backup.chord_id) + ')' : 'tidak tersedia') + '</code>';
  }

  /** Menggambar diagram SVG cincin Chord DHT 32-bit beserta garis Primary -> Backup (R=2). */
  function renderChordRing(workers) {
    var svg = $('chord-ring-svg');
    var sorted = sortWorkersByChord(workers);
    var cx = 150;
    var cy = 150;
    var r = 104;
    var count = sorted.length || 1;

    var coords = {};
    sorted.forEach(function (w, idx) {
      var angle = (Math.PI * 2 * idx) / count - Math.PI / 2;
      coords[w.worker_id] = {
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

    if (sorted.length === 0) {
      parts.push('<text x="' + cx + '" y="' + (cy + 36) + '" text-anchor="middle" fill="#71717a" font-family="monospace" font-size="11">0 node terdaftar</text>');
      svg.innerHTML = parts.join('');
      $('ring-node-inspector').textContent = 'Belum ada worker terdaftar atau Master sedang tidak terjangkau.';
      return;
    }

    if (ui.selectedRingNodeId && coords[ui.selectedRingNodeId]) {
      var backup = findBackupSuccessor(sorted, ui.selectedRingNodeId);
      if (backup && coords[backup.worker_id]) {
        var p1 = coords[ui.selectedRingNodeId];
        var p2 = coords[backup.worker_id];
        parts.push(
          '<line x1="' + p1.nx.toFixed(1) + '" y1="' + p1.ny.toFixed(1) + '" x2="' + p2.nx.toFixed(1) + '" y2="' + p2.ny.toFixed(1) + '" stroke="#f59e0b" stroke-width="2" stroke-dasharray="4 3"/>'
        );
      }
    }

    sorted.forEach(function (w) {
      var c = coords[w.worker_id];
      var isDead = w.status === 'WORKER_STATUS_DEAD';
      var isMasterRole = w.role === 'NODE_ROLE_MASTER' || w.role === 'NODE_ROLE_ACTING_MASTER';
      var isSelected = w.worker_id === ui.selectedRingNodeId;
      var fill = isDead ? '#ef4444' : (isMasterRole ? '#10b981' : '#0ea5e9');
      var ringStroke = isSelected ? '#f59e0b' : (isMasterRole ? '#6ee7b7' : '#0b0d10');
      var roleTag = w.role === 'NODE_ROLE_MASTER' ? ' (M)' : (w.role === 'NODE_ROLE_ACTING_MASTER' ? ' (AM)' : '');

      parts.push(
        '<g class="ring-node-hit" data-ring-node="' + esc(w.worker_id) + '" tabindex="0" role="button" aria-label="Inspeksi node ' + esc(w.worker_id) + '">' +
        '<circle cx="' + c.nx.toFixed(1) + '" cy="' + c.ny.toFixed(1) + '" r="' + (isSelected ? 13 : 11) + '" fill="' + fill + '" stroke="' + ringStroke + '" stroke-width="2.5"/>' +
        '<text x="' + c.lx.toFixed(1) + '" y="' + (c.ly + 4).toFixed(1) + '" text-anchor="middle" fill="#e4e4e7" font-family="monospace" font-size="11">' + esc(w.worker_id + roleTag) + '</text>' +
        '</g>'
      );
    });

    svg.innerHTML = parts.join('');
    updateRingInspector(sorted);
  }

  /** Menerjemahkan enum status & peran proto menjadi label ringkas yang mudah dibaca. */
  function formatWorkerRole(role) {
    if (role === 'NODE_ROLE_MASTER') return 'Master';
    if (role === 'NODE_ROLE_ACTING_MASTER') return 'Acting Master';
    return 'Worker';
  }

  function formatWorkerStatus(st) {
    if (st === 'WORKER_STATUS_ALIVE') return 'ALIVE';
    if (st === 'WORKER_STATUS_BUSY') return 'BUSY';
    if (st === 'WORKER_STATUS_DEAD') return 'DEAD';
    return st || 'UNKNOWN';
  }

  /**
   * Memperbarui indikator status global pada topbar, KPI Cluster, tabel worker, dan ringkasan model
   * sesuai payload JSON GET /api/v1/cluster milik gateway.go.
   */
  function renderCluster(data) {
    ui.lastClusterData = data;
    var workers = data.workers || [];
    var aliveWorkers = workers.filter(function (w) { return w.status !== 'WORKER_STATUS_DEAD'; });
    var model = data.current_model || null;
    var masterId = data.master_id || '—';
    var masterRole = data.master_role || 'UNREACHABLE';
    var isElecting = masterRole === 'ELECTING';
    var isUnreachable = masterRole === 'UNREACHABLE';
    var isActing = masterRole === 'NODE_ROLE_ACTING_MASTER';

    // Sumber kebenaran tunggal untuk status pill di header
    var dot = $('global-status-dot');
    dot.className = 'status-dot ' + (
      isUnreachable || (workers.length > 0 && aliveWorkers.length === 0)
        ? 'status-dot--err'
        : (isElecting || isActing || aliveWorkers.length < workers.length ? 'status-dot--warn' : 'status-dot--ok')
    );

    var verLabel = (model && model.version) || 'no model';
    if (isElecting) {
      $('global-status-text').textContent = aliveWorkers.length + '/' + workers.length + ' alive · Bully Election... · ' + verLabel;
    } else if (isUnreachable) {
      $('global-status-text').textContent = 'Master unreachable · Read Path Chord aktif · ' + verLabel;
    } else {
      $('global-status-text').textContent =
        aliveWorkers.length + '/' + workers.length + ' alive · ' +
        (isActing ? 'Acting ' : '') + masterId + ' · ' + verLabel;
    }

    $('kpi-workers').textContent = workers.length > 0 ? (aliveWorkers.length + ' / ' + workers.length) : (data.ring_size + ' ring');
    $('kpi-ring').textContent = '32-bit (' + (data.ring_size || aliveWorkers.length) + ' node) · R=2';
    $('kpi-model').textContent = (model && model.version) ? model.version : 'Belum ada';
    $('kpi-master').textContent = isElecting
      ? 'Bully Election...'
      : (isUnreachable ? 'UNREACHABLE' : masterId + ' (' + formatWorkerRole(masterRole) + ')');

    renderChordRing(workers);

    var isMock = global.COCOK_API.getMode() === 'mock';
    $('cluster-sim-controls').hidden = !isMock;
    $('th-sim-action').hidden = !isMock;

    var tbody = $('cluster-workers-body');
    if (workers.length === 0) {
      tbody.innerHTML = '<tr><td colspan="' + (isMock ? 8 : 7) + '" class="muted">Belum ada worker terdaftar atau Master sedang tidak terjangkau.</td></tr>';
    } else {
      tbody.innerHTML = workers.map(function (w) {
        var isDead = w.status === 'WORKER_STATUS_DEAD';
        var attrs = w.attributes || {};
        var attrHtml = Object.keys(attrs).map(function (k) {
          return '<span class="attr-chip">' + esc(k + '=' + attrs[k]) + '</span>';
        }).join('');
        var statusDotCls = isDead ? 'status-dot--err' : (w.status === 'WORKER_STATUS_BUSY' ? 'status-dot--warn' : 'status-dot--ok');
        var actionCell = isMock
          ? '<td><button type="button" class="btn btn--secondary btn--sm" data-toggle-worker="' + esc(w.worker_id) + '">' +
            (isDead ? 'Hidupkan' : 'Matikan') + '</button></td>'
          : '';

        return (
          '<tr>' +
          '<td class="mono"><strong>' + esc(w.worker_id) + '</strong><br><small class="muted">' + esc(w.grpc_addr || '—') + '</small></td>' +
          '<td><span class="status-dot ' + statusDotCls + '" style="display:inline-block;margin-right:6px;"></span>' + esc(formatWorkerStatus(w.status)) + '</td>' +
          '<td>' + esc(formatWorkerRole(w.role)) + '</td>' +
          '<td class="mono muted">' + esc(formatChordHex(w.chord_id)) + '</td>' +
          '<td><div class="attr-list">' + (attrHtml || '<span class="muted">—</span>') + '</div></td>' +
          '<td class="num">' + (!isDead ? Number(w.rtt_ms || 0).toFixed(2) + ' ms' : '—') + '</td>' +
          '<td class="num">' + (!isDead ? (w.clock_offset_ms >= 0 ? '+' : '') + Number(w.clock_offset_ms || 0).toFixed(2) + ' ms' : '—') + '</td>' +
          actionCell +
          '</tr>'
        );
      }).join('');
    }

    $('cluster-model-box').innerHTML = model
      ? ('<span><strong>model:current</strong>: <code class="mono">' + esc(model.version) + '</code></span>' +
         '<span>Top-K: <code class="mono">' + esc(model.top_k || '—') + '</code></span>' +
         '<span>Dataset: <code class="mono">' + esc(model.num_users || 0) + ' users / ' + esc(model.num_items || 0) + ' items</code></span>' +
         '<span>Pairs: <code class="mono">' + esc(Number(model.pairs_compared || 0).toLocaleString('id-ID')) + '</code></span>' +
         '<span>Max Offset: <code class="mono">' + esc(Number(data.max_clock_offset_ms || 0).toFixed(2)) + ' ms</code></span>')
      : '<span>Belum ada model yang di-commit di Chord DHT. Jalankan job <code>train</code> terlebih dahulu.</span>';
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

  /** Mengatur mode API ('mock' atau 'live') serta menampilkan/menyembunyikan kontrol simulasi. */
  function setApiMode(mode, skipRefresh) {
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
    if (!skipRefresh) refreshCluster();
  }

  /** Mendaftarkan seluruh event listener interaksi pengguna pada DOM. */
  function bindEvents() {
    ['recommend', 'train', 'cluster'].forEach(function (name) {
      $('tab-' + name).addEventListener('click', function () {
        switchPanel(name);
      });
    });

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
      $('btn-toggle-settings').setAttribute('aria-expanded', 'false');
    });
    $('btn-test-health').addEventListener('click', async function () {
      try {
        var h = await global.COCOK_API.checkHealth();
        $('healthz-result').textContent = 'OK: status=' + (h.status || 'ok');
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

    // Event panel Train (synthetic / inline / movielens)
    $('train-source').addEventListener('change', function () {
      var src = $('train-source').value;
      var isSynthetic = src === 'synthetic';
      $('synthetic-params').hidden = !isSynthetic;
      $('synthetic-cluster-row').querySelector('label').hidden = !isSynthetic;
      $('inline-json-wrap').hidden = src !== 'inline';
      $('movielens-path-wrap').hidden = src !== 'movielens';
    });
    $('btn-fill-json-sample').addEventListener('click', function () {
      $('train-ratings-json').value = JSON.stringify([
        { user_id: 'user-00001', item_id: 'item-00001', rating: 5, title: 'Cahaya Nusantara #1', category: 'Sci-Fi' },
        { user_id: 'user-00001', item_id: 'item-00006', rating: 5, title: 'Gelombang Sinyal #6', category: 'Sci-Fi' },
        { user_id: 'user-00002', item_id: 'item-00002', rating: 5, title: 'Bayangan Kota #2', category: 'Aksi' },
        { user_id: 'user-00003', item_id: 'item-00003', rating: 4, title: 'Pelangi Lembah #3', category: 'Drama' }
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

  /**
   * Titik masuk inisialisasi: mendeteksi apakah halaman disajikan oleh server Go Gateway (/healthz)
   * untuk masuk ke mode Live API secara otomatis, atau fallback ke Simulator bila dibuka offline.
   */
  document.addEventListener('DOMContentLoaded', async function () {
    bindEvents();
    var isLive = await global.COCOK_API.probeLiveGateway();
    if (!isLive) {
      setApiMode('mock');
      loadRecommendations();
    } else {
      // Pada mode Live, muat cluster terlebih dahulu lewat switchPanel('cluster') tanpa refresh ganda
      setApiMode('live', true);
      switchPanel('cluster');
    }
    ui.clusterTimer = setInterval(function () {
      if (ui.clusterPollingEnabled && !document.hidden) refreshCluster();
    }, 2000);
  });
})(window);
