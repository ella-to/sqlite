package realtime

import (
	_ "embed"
	"net/http"
)

//go:embed js/realtime.js
var clientJS []byte

// ClientJS returns the source of realtime.js, the browser client: a cached,
// transaction-consistent view of subscribed tables plus reducer calls.
func ClientJS() []byte { return clientJS }

// ClientScript serves realtime.js as a JavaScript module:
//
//	mux.Handle("GET /realtime.js", realtime.ClientScript())
//
//	<script type="module">
//	  import { connect } from '/realtime.js'
//	</script>
func ClientScript() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/javascript; charset=utf-8")
		w.Header().Set("Cache-Control", "no-cache")
		w.Write(clientJS)
	})
}
