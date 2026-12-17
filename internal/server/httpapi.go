package server

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net"
	"net/http"
	"runtime/debug"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"google.golang.org/grpc/codes"

	aegisv1 "github.com/mahmoud-rhayel/aegiskv/gen/aegis/v1"
	"github.com/mahmoud-rhayel/aegiskv/internal/auth"
	"github.com/mahmoud-rhayel/aegiskv/internal/node"
	"github.com/mahmoud-rhayel/aegiskv/internal/telemetry"
	"github.com/mahmoud-rhayel/aegiskv/internal/transport"
)

type apiError struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code codes.Code, msg string) {
	writeJSON(w, httpStatus(code), map[string]apiError{"error": {Code: strings.ToUpper(code.String()), Message: msg}})
}

func writeErr(w http.ResponseWriter, err error) {
	code, msg := classify(err)
	writeError(w, code, msg)
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func httpRemoteIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

// middleware wraps every route with panic recovery, security headers, a
// body size cap, metrics and structured access logging.
func (s *Server) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		h := w.Header()
		h.Set("X-Content-Type-Options", "nosniff")
		h.Set("X-Frame-Options", "DENY")
		h.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
		h.Set("Referrer-Policy", "no-referrer")
		h.Set("Cache-Control", "no-store")
		h.Set("Strict-Transport-Security", "max-age=31536000")
		r.Body = http.MaxBytesReader(rec, r.Body, s.cfg.MaxBodyBytes)
		defer func() {
			if v := recover(); v != nil {
				if v == http.ErrAbortHandler {
					panic(v)
				}
				s.metrics.Panics.Inc()
				s.log.Error("panic in HTTP handler", "path", r.URL.Path, "panic", v, "stack", string(debug.Stack()))
				writeError(rec, codes.Internal, "internal error")
			}
			route := r.Pattern
			if route == "" {
				route = "unmatched"
			}
			d := time.Since(start)
			code := strconv.Itoa(rec.status)
			s.metrics.Requests.WithLabelValues("http", route, code).Inc()
			s.metrics.RequestDuration.WithLabelValues("http", route).Observe(d.Seconds())
			attrs := []any{"api", "http", "method", r.Method, "route", route, "status", rec.status,
				"duration_ms", float64(d.Microseconds()) / 1000, "remote", httpRemoteIP(r)}
			if p := principalFrom(r.Context()); p != nil {
				attrs = append(attrs, "principal", p.Name)
			}
			switch {
			case rec.status >= 500:
				s.log.Error("request", attrs...)
			case rec.status >= 400 && rec.status != http.StatusNotFound:
				s.log.Warn("request", attrs...)
			default:
				s.log.Debug("request", attrs...)
			}
		}()
		next.ServeHTTP(rec, r)
	})
}

// guard requires a bearer token holding perm.
func (s *Server) guard(perm auth.Permission, h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.TLS == nil || len(r.TLS.PeerCertificates) == 0 {
			writeError(w, codes.Unauthenticated, "client certificate required")
			return
		}
		p, code, msg := s.authenticate(httpRemoteIP(r), r.Header.Get("Authorization"), perm, "http")
		if code != codes.OK {
			if code == codes.Unauthenticated {
				w.Header().Set("WWW-Authenticate", `Bearer realm="aegiskv"`)
			}
			writeError(w, code, msg)
			return
		}
		h(w, r.WithContext(context.WithValue(r.Context(), principalKey, p)))
	}
}

func (s *Server) chaosGuard(h http.HandlerFunc) http.HandlerFunc {
	return s.guard(auth.PermChaos, func(w http.ResponseWriter, r *http.Request) {
		if !s.cfg.ChaosEnabled {
			writeError(w, codes.PermissionDenied, "chaos endpoints are disabled on this node (start with --chaos)")
			return
		}
		jsonOnly(h)(w, r)
	})
}

// jsonOnly rejects requests that do not declare a JSON body, even when the
// body is empty. Browsers can send text/plain, form and multipart bodies
// cross-origin without a CORS preflight, so requiring application/json
// means a page on another origin can never drive an admin endpoint through
// a proxy that injects credentials (such as the dashboard gateway): its
// preflight fails first. Clients that hold a bearer token themselves are
// unaffected; browsers never attach one on their own.
func jsonOnly(h http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		mt, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if err != nil || mt != "application/json" {
			writeJSON(w, http.StatusUnsupportedMediaType, map[string]apiError{"error": {
				Code: "UNSUPPORTED_MEDIA_TYPE", Message: "this endpoint requires Content-Type: application/json",
			}})
			return
		}
		h(w, r)
	}
}

func (s *Server) httpHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", s.handleHealth)
	mux.HandleFunc("GET /readyz", s.handleReady)
	mux.Handle("GET /metrics", promhttp.HandlerFor(s.metrics.Registry, promhttp.HandlerOpts{
		ErrorLog: promLogger{s}, MaxRequestsInFlight: 4, Timeout: 10 * time.Second,
	}))
	mux.HandleFunc("GET /v1/kv/{key...}", s.guard(auth.PermKVRead, s.handleGet))
	mux.HandleFunc("PUT /v1/kv/{key...}", s.guard(auth.PermKVWrite, s.handlePut))
	mux.HandleFunc("DELETE /v1/kv/{key...}", s.guard(auth.PermKVWrite, s.handleDelete))
	mux.HandleFunc("GET /v1/kv", s.guard(auth.PermKVRead, s.handleScan))
	mux.HandleFunc("GET /v1/cluster/status", s.guard(auth.PermClusterRead, s.handleStatus))
	mux.HandleFunc("POST /v1/cluster/transfer-leader", s.guard(auth.PermClusterAdmin, jsonOnly(s.handleTransfer)))
	mux.HandleFunc("POST /v1/chaos/crash", s.chaosGuard(s.handleCrash))
	mux.HandleFunc("POST /v1/chaos/recover", s.chaosGuard(s.handleRecover))
	mux.HandleFunc("PUT /v1/chaos/faults", s.chaosGuard(s.handleSetFaults))
	mux.HandleFunc("DELETE /v1/chaos/faults", s.chaosGuard(s.handleHeal))
	mux.HandleFunc("POST /v1/chaos/load", s.chaosGuard(s.handleLoad))
	mux.HandleFunc("DELETE /v1/chaos/load", s.chaosGuard(s.handleStopLoad))
	mux.HandleFunc("/", func(w http.ResponseWriter, _ *http.Request) {
		writeError(w, codes.NotFound, "no such endpoint")
	})
	return s.middleware(mux)
}

type promLogger struct{ s *Server }

func (l promLogger) Println(v ...any) { l.s.log.Warn("metrics", "error", v) }

// decodeJSON strictly decodes a bounded JSON body.
func decodeJSON(r *http.Request, v any) error {
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		if errors.Is(err, io.EOF) {
			return nil // empty body: defaults
		}
		return errors.New("malformed JSON body")
	}
	if dec.More() {
		return errors.New("malformed JSON body")
	}
	return nil
}

// ---------------------------------------------------------------- health

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "node_id": s.cfg.NodeID})
}

func (s *Server) handleReady(w http.ResponseWriter, _ *http.Request) {
	st, _, up := s.replica.Snapshot()
	ready := up && st.Lead != 0
	code := http.StatusOK
	if !ready {
		code = http.StatusServiceUnavailable
	}
	writeJSON(w, code, map[string]any{"ready": ready, "node_id": s.cfg.NodeID, "role": st.Role, "leader_id": st.Lead, "term": st.Term})
}

// ---------------------------------------------------------------- KV

type kvJSON struct {
	Key         string `json:"key"`
	Value       string `json:"value,omitempty"`
	ValueBase64 string `json:"value_base64,omitempty"`
	ExpiresAt   int64  `json:"expires_at_unix_ms,omitempty"`
}

func toKVJSON(k, v []byte, exp int64, keysOnly bool) kvJSON {
	out := kvJSON{Key: string(k), ExpiresAt: exp}
	if keysOnly {
		return out
	}
	if utf8.Valid(v) {
		out.Value = string(v)
	} else {
		out.ValueBase64 = base64.StdEncoding.EncodeToString(v)
	}
	return out
}

type headerJSON struct {
	NodeID   uint64 `json:"node_id"`
	Term     uint64 `json:"term"`
	Index    uint64 `json:"index"`
	LeaderID uint64 `json:"leader_id"`
}

func toHeaderJSON(h *aegisv1.ResponseHeader) headerJSON {
	return headerJSON{NodeID: h.GetNodeId(), Term: h.GetTerm(), Index: h.GetIndex(), LeaderID: h.GetLeaderId()}
}

func consistencyParam(r *http.Request) (aegisv1.Consistency, error) {
	switch r.URL.Query().Get("consistency") {
	case "", "linearizable":
		return aegisv1.Consistency_CONSISTENCY_LINEARIZABLE, nil
	case "stale":
		return aegisv1.Consistency_CONSISTENCY_STALE, nil
	}
	return 0, errors.New("consistency must be linearizable or stale")
}

func (s *Server) observeHTTP(op int, start time.Time, err error) {
	s.window.Observe(op, time.Since(start), err != nil)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	c, err := consistencyParam(r)
	if err != nil {
		writeError(w, codes.InvalidArgument, err.Error())
		return
	}
	resp, err := s.doGet(r.Context(), []byte(r.PathValue("key")), c)
	s.observeHTTP(telemetry.OpGet, start, err)
	if err != nil {
		writeErr(w, err)
		return
	}
	if !resp.GetFound() {
		writeJSON(w, http.StatusNotFound, map[string]any{"found": false, "key": r.PathValue("key"), "header": toHeaderJSON(resp.GetHeader())})
		return
	}
	kv := toKVJSON([]byte(r.PathValue("key")), resp.GetValue(), resp.GetExpiresAtUnixMs(), false)
	writeJSON(w, http.StatusOK, map[string]any{"found": true, "item": kv, "header": toHeaderJSON(resp.GetHeader())})
}

func parseTTL(r *http.Request) (time.Duration, error) {
	q := r.URL.Query()
	if v := q.Get("ttl"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 || d > MaxTTL {
			return 0, errBadTTL
		}
		return d, nil
	}
	if v := q.Get("ttl_ms"); v != "" {
		ms, err := strconv.ParseInt(v, 10, 64)
		if err != nil || ms < 0 || ms > MaxTTL.Milliseconds() {
			return 0, errBadTTL
		}
		return time.Duration(ms) * time.Millisecond, nil
	}
	return 0, nil
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	ttl, err := parseTTL(r)
	if err != nil {
		writeErr(w, err)
		return
	}
	value, err := io.ReadAll(r.Body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			writeError(w, codes.InvalidArgument, "request body too large")
			return
		}
		writeError(w, codes.InvalidArgument, "could not read request body")
		return
	}
	h, err := s.doPut(r.Context(), []byte(r.PathValue("key")), value, ttl)
	s.observeHTTP(telemetry.OpPut, start, err)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "header": toHeaderJSON(h)})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	h, existed, err := s.doDelete(r.Context(), []byte(r.PathValue("key")))
	s.observeHTTP(telemetry.OpDelete, start, err)
	if err != nil {
		writeErr(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"deleted": existed, "header": toHeaderJSON(h)})
}

func (s *Server) handleScan(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	q := r.URL.Query()
	c, err := consistencyParam(r)
	if err != nil {
		writeError(w, codes.InvalidArgument, err.Error())
		return
	}
	limit := 0
	if v := q.Get("limit"); v != "" {
		if limit, err = strconv.Atoi(v); err != nil {
			writeErr(w, errBadLimit)
			return
		}
	}
	if limit < 0 || limit > MaxScanLimit {
		writeErr(w, errBadLimit)
		return
	}
	keysOnly := q.Get("keys_only") == "true" || q.Get("keys_only") == "1"
	resp, err := s.doScan(r.Context(), &aegisv1.ScanRequest{
		Prefix: []byte(q.Get("prefix")), StartAfter: []byte(q.Get("start_after")),
		Limit: uint32(limit), Consistency: c, KeysOnly: keysOnly, // #nosec G115 -- bounded to [0,1000] above
	})
	s.observeHTTP(telemetry.OpScan, start, err)
	if err != nil {
		writeErr(w, err)
		return
	}
	items := make([]kvJSON, len(resp.GetItems()))
	for i, it := range resp.GetItems() {
		items[i] = toKVJSON(it.GetKey(), it.GetValue(), it.GetExpiresAtUnixMs(), keysOnly)
	}
	writeJSON(w, http.StatusOK, map[string]any{"items": items, "more": resp.GetMore(), "header": toHeaderJSON(resp.GetHeader())})
}

// ---------------------------------------------------------------- cluster

// StatusJSON is the dashboard-facing view of one node.
type StatusJSON struct {
	NodeID       uint64                         `json:"node_id"`
	Up           bool                           `json:"up"`
	DownUntil    *time.Time                     `json:"down_until,omitempty"`
	Version      string                         `json:"version"`
	UptimeSec    float64                        `json:"uptime_sec"`
	ChaosEnabled bool                           `json:"chaos_enabled"`
	Encrypted    bool                           `json:"encrypted_at_rest"`
	Voters       []uint64                       `json:"voters"`
	Raft         node.Status                    `json:"raft"`
	Transport    map[string]transport.PeerStats `json:"transport"`
	Faults       transport.FaultState           `json:"faults"`
	Telemetry    telemetry.Snapshot             `json:"telemetry"`
	Load         loadStatus                     `json:"load"`
	ServerTime   time.Time                      `json:"server_time"`
}

func (s *Server) statusJSON() StatusJSON {
	st, peers, up := s.replica.Snapshot()
	out := StatusJSON{
		NodeID: s.cfg.NodeID, Up: up, Version: s.cfg.Version, UptimeSec: time.Since(s.started).Seconds(),
		ChaosEnabled: s.cfg.ChaosEnabled, Encrypted: s.replica.keyring != nil, Voters: s.cfg.Voters(),
		Raft: st, Transport: map[string]transport.PeerStats{}, Faults: s.replica.faults.State(),
		Telemetry: s.window.Snapshot(3), Load: s.load.status(), ServerTime: time.Now().UTC(),
	}
	if down, until := s.replica.downInfo(); down {
		out.DownUntil = &until
		out.Raft.Role = "down"
	}
	for id, ps := range peers {
		out.Transport[nodeLabel(id)] = ps
	}
	return out
}

func (s *Server) handleStatus(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, s.statusJSON())
}

func (s *Server) handleTransfer(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Target uint64 `json:"target"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeError(w, codes.InvalidArgument, err.Error())
		return
	}
	if _, ok := s.cfg.Peers[req.Target]; req.Target != 0 && !ok {
		writeError(w, codes.InvalidArgument, "target is not a cluster member")
		return
	}
	n, err := s.replica.current()
	if err != nil {
		writeErr(w, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	if err := n.TransferLeadership(ctx, req.Target); err != nil {
		var nl *node.NotLeaderError
		if errors.As(err, &nl) {
			writeJSON(w, http.StatusConflict, map[string]apiError{"error": {Code: "NOT_LEADER", Message: nl.Error()}})
			return
		}
		writeErr(w, err)
		return
	}
	s.metrics.ChaosActions.WithLabelValues("transfer_leader").Inc()
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "leader_id": n.Status().Lead})
}
