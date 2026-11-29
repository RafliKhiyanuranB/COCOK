// Package web meneruskan penyajian antarmuka web statis tersemat ke package fe (FR-09)
// sehingga seluruh aset frontend dikelola di satu tempat pada folder fe/.
package web

import (
	"net/http"

	"github.com/cocok/cocok/fe"
)

// Handler mengembalikan http.Handler yang menyajikan antarmuka web dari package fe.
func Handler() http.Handler {
	return fe.Handler()
}
