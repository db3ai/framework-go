package health

import (
	"encoding/json"
	"net/http"
)

// ServeHTTP exposes the portable readiness response. Degraded components keep
// the process in service, while an unhealthy component returns 503.
func (health *Health) ServeHTTP(w http.ResponseWriter, request *http.Request) {
	report := health.Report(request.Context())
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	status := http.StatusOK
	if report.Status == Unhealthy {
		status = http.StatusServiceUnavailable
	}
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(report)
}
