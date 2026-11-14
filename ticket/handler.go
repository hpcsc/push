package ticket

import (
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"

	"github.com/hpcsc/push"
)

// Handler answers {"ticket": "..."} when authenticate accepts the request. authenticate returns
// push.ErrUnauthenticated for a request without valid credentials.
func Handler(store Store, authenticate func(*http.Request) (push.Auth, error), logger *slog.Logger) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth, err := authenticate(r)
		if errors.Is(err, push.ErrUnauthenticated) {
			http.Error(w, "sign in first", http.StatusUnauthorized)
			return
		}
		if err != nil {
			logger.Error("authenticate ticket request", "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		ticket, err := store.Issue(r.Context(), auth)
		if err != nil {
			logger.Error("issue ticket", "user", auth.User, "error", err)
			http.Error(w, "internal error", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"ticket": ticket})
	})
}
