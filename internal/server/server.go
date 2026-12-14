package server

import (
	"bufio"
	"encoding/json"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	tracekit "medivhc/tracekit"

	"github.com/medivhc/floweye/internal/config"
	"github.com/medivhc/floweye/internal/telemetry"
)

type Server struct {
	cfg     config.Config
	tel     *telemetry.Service
	start   time.Time
	reqs    atomic.Uint64
	errors  atomic.Uint64
	traceIn atomic.Uint64

	mu   sync.Mutex
	tail []tracekit.Event

	latMu sync.Mutex
	lat   []float64
}

func New(cfg config.Config, tel *telemetry.Service) *Server {
	return &Server{cfg: cfg, tel: tel, start: time.Now()}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.health)
	mux.HandleFunc("/metrics", s.metrics)
	mux.HandleFunc("/version", s.version)
	mux.HandleFunc("/v1/trace", s.trace)
	mux.HandleFunc("/v1/trace/tail", s.traceTail)
	return s.count(mux)
}

func (s *Server) count(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.reqs.Add(1)
		start := time.Now()
		next.ServeHTTP(w, r)
		ms := float64(time.Since(start).Microseconds()) / 1000
		s.latMu.Lock()
		s.lat = append(s.lat, ms)
		if len(s.lat) > 256 {
			s.lat = s.lat[len(s.lat)-256:]
		}
		s.latMu.Unlock()
	})
}

func (s *Server) health(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":      true,
		"status":  "ok",
		"uptime":  time.Since(s.start).Seconds(),
		"version": s.cfg.Version,
	})
}

func (s *Server) version(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"version": s.cfg.Version, "mode": s.cfg.Mode})
}

func (s *Server) metrics(w http.ResponseWriter, _ *http.Request) {
	var stats tracekit.Stats
	if s.tel != nil {
		stats = s.tel.Stats()
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	write := func(line string) { _, _ = io.WriteString(w, line+"\n") }
	write("# HELP floweye_up Whether floweye is up")
	write("# TYPE floweye_up gauge")
	write("floweye_up 1")
	write("# HELP floweye_uptime_seconds Process uptime")
	write("# TYPE floweye_uptime_seconds gauge")
	write("floweye_uptime_seconds " + strconv.FormatFloat(time.Since(s.start).Seconds(), 'f', 3, 64))
	write("# HELP floweye_requests_total HTTP requests")
	write("# TYPE floweye_requests_total counter")
	write("floweye_requests_total " + strconv.FormatUint(s.reqs.Load(), 10))
	write("# HELP floweye_errors_total HTTP errors")
	write("# TYPE floweye_errors_total counter")
	write("floweye_errors_total " + strconv.FormatUint(s.errors.Load(), 10))
	write("# HELP floweye_trace_events_total Accepted tracekit NDJSON events")
	write("# TYPE floweye_trace_events_total counter")
	write("floweye_trace_events_total " + strconv.FormatUint(s.traceIn.Load(), 10))
	write("# HELP floweye_trace_ring_events Events currently in the tracekit ring")
	write("# TYPE floweye_trace_ring_events gauge")
	write("floweye_trace_ring_events " + strconv.Itoa(stats.RingLen))
	write("# HELP floweye_latency_ms_p99 HTTP request p99 latency")
	write("# TYPE floweye_latency_ms_p99 gauge")
	write("floweye_latency_ms_p99 " + strconv.FormatFloat(s.p99(), 'f', 3, 64))
}

func (s *Server) trace(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	sc := bufio.NewScanner(io.LimitReader(r.Body, 8<<20))
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	accepted := 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		ev, err := tracekit.DecodeLine([]byte(line))
		if err != nil {
			s.errors.Add(1)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid NDJSON: " + err.Error()})
			return
		}
		accepted++
		s.traceIn.Add(1)
		s.mu.Lock()
		s.tail = append(s.tail, ev)
		if len(s.tail) > 200 {
			s.tail = s.tail[len(s.tail)-200:]
		}
		s.mu.Unlock()
	}
	if err := sc.Err(); err != nil {
		s.errors.Add(1)
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if s.tel != nil {
		s.tel.Event("trace.ingest", tracekit.Int("accepted", int64(accepted)))
	}
	writeJSON(w, http.StatusAccepted, map[string]any{"accepted": accepted})
}

func (s *Server) traceTail(w http.ResponseWriter, r *http.Request) {
	if !s.authorized(r) {
		writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
		return
	}
	limit := 20
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 200 {
			limit = n
		}
	}
	s.mu.Lock()
	start := len(s.tail) - limit
	if start < 0 {
		start = 0
	}
	out := append([]tracekit.Event(nil), s.tail[start:]...)
	s.mu.Unlock()
	if out == nil {
		out = []tracekit.Event{}
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) authorized(r *http.Request) bool {
	if s.cfg.Token == "" {
		return true
	}
	return r.Header.Get("Authorization") == "Bearer "+s.cfg.Token
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (s *Server) p99() float64 {
	s.latMu.Lock()
	defer s.latMu.Unlock()
	if len(s.lat) == 0 {
		return 0
	}
	cp := append([]float64(nil), s.lat...)
	sort.Float64s(cp)
	idx := int(float64(len(cp)-1) * 0.99)
	return cp[idx]
}
