package app

import (
	"encoding/json"
	"net/http"
	"sync"

	"github.com/Bengo-Hub/httpware"
	"go.uber.org/zap"
)

// requireServiceKey admits a /internal/* call only with X-API-Key equal to INTERNAL_SERVICE_KEY.
// The routes create domains and mailboxes, destroy mailboxes and point Stalwart's webhook, so a
// pod elsewhere in the cluster must not reach them without the shared key. An empty key fails
// closed: every call is refused and the gap is logged once, so a missing secret shows up in the
// logs instead of silently opening the routes.
func requireServiceKey(key string, log *zap.Logger) func(http.Handler) http.Handler {
	var once sync.Once
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if key == "" {
				once.Do(func() {
					if log != nil {
						log.Error("INTERNAL_SERVICE_KEY is not set, refusing every /internal call")
					}
				})
			}
			if !httpware.ValidServiceKey(r, key) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusUnauthorized)
				_ = json.NewEncoder(w).Encode(map[string]string{"error": "invalid or missing service key"})
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}
