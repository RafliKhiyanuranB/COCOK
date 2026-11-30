// Package fe menyediakan aset web statis COCOK (HTML, CSS, dan JavaScript murni
// tanpa framework maupun build step) agar dapat disematkan langsung ke dalam
// satu biner Go Gateway dan disajikan pada rute GET / (PRD Bagian 9 & FR-09).
package fe

import "embed"

// Assets menampung seluruh file antarmuka web statis tanpa dependensi eksternal maupun CDN.
//
//go:embed index.html styles.css mock.js api.js app.js
var Assets embed.FS
