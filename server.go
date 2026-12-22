package litestream

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"sync"
	"time"

	"github.com/superfly/ltx"
)

// SocketConfig configures the Unix socket for control commands.
type SocketConfig struct {
	Enabled     bool   `yaml:"enabled"`
	Path        string `yaml:"path"`
	Permissions uint32 `yaml:"permissions"`
}

// DefaultSocketConfig returns the default socket configuration.
func DefaultSocketConfig() SocketConfig {
	return SocketConfig{
		Enabled:     false,
		Path:        "/var/run/litestream.sock",
		Permissions: 0600,
	}
}

// Server manages runtime control via Unix socket using HTTP.
type Server struct {
	store *Store

	// SocketPath is the path to the Unix socket.
	SocketPath string

	// Listener, when set, is a socket the parent bound and handed down; Start
	// serves on it and never binds SocketPath.
	Listener net.Listener

	// SocketPerms is the file permissions for the socket.
	SocketPerms uint32

	// PathExpander optionally expands paths (e.g., ~ expansion).
	// If nil, paths are used as-is.
	PathExpander func(string) (string, error)

	// Version is the version string to report in /info.
	Version string

	// startedAt is set when the server starts.
	startedAt time.Time

	socketListener net.Listener
	httpServer     *http.Server

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	logger *slog.Logger
}

// NewServer creates a new Server instance.
func NewServer(store *Store) *Server {
	ctx, cancel := context.WithCancel(context.Background())
	s := &Server{
		store:       store,
		SocketPerms: 0600,
		ctx:         ctx,
		cancel:      cancel,
		logger:      slog.Default().With(LogKeySystem, LogSystemServer),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("POST /start", s.handleStart)
	mux.HandleFunc("POST /stop", s.handleStop)
	mux.HandleFunc("GET /txid", s.handleTXID)
	mux.HandleFunc("POST /register", s.handleRegister)
	mux.HandleFunc("POST /register-driven", s.handleRegisterDriven)
	mux.HandleFunc("POST /unregister", s.handleUnregister)
	mux.HandleFunc("POST /sync", s.handleSync)
	mux.HandleFunc("POST /hold", s.handleHold)
	mux.HandleFunc("GET /list", s.handleList)
	mux.HandleFunc("GET /info", s.handleInfo)
	mux.HandleFunc("GET /debug/sync-status", s.handleSyncStatus)

	// pprof endpoints
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)

	s.httpServer = &http.Server{Handler: mux}

	return s
}

// Start begins listening for control connections.
func (s *Server) Start() error {
	listener := s.Listener
	if listener == nil {
		bound, err := s.listen()
		if err != nil {
			return err
		}
		listener = bound
	}
	s.socketListener = listener

	// Set startedAt after successful socket setup to ensure uptime reflects
	// the actual time the server became available.
	s.startedAt = time.Now()

	s.logger.Info("control socket listening", "path", s.SocketPath)

	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		if err := s.httpServer.Serve(listener); err != nil && err != http.ErrServerClosed {
			s.logger.Error("http server error", "error", err)
		}
	}()

	return nil
}

func (s *Server) listen() (net.Listener, error) {
	if s.SocketPath == "" {
		return nil, fmt.Errorf("socket path required")
	}

	// Check if socket file exists and is actually a socket before removing
	if info, err := os.Lstat(s.SocketPath); err == nil {
		if info.Mode()&os.ModeSocket != 0 {
			if err := os.Remove(s.SocketPath); err != nil {
				return nil, fmt.Errorf("remove existing socket: %w", err)
			}
		} else {
			return nil, fmt.Errorf("socket path exists but is not a socket: %s", s.SocketPath)
		}
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("check socket path: %w", err)
	}

	listener, err := net.Listen("unix", s.SocketPath)
	if err != nil {
		return nil, fmt.Errorf("listen on unix socket: %w", err)
	}

	if err := os.Chmod(s.SocketPath, os.FileMode(s.SocketPerms)); err != nil {
		listener.Close()
		return nil, fmt.Errorf("chmod socket: %w", err)
	}
	return listener, nil
}

// Close gracefully shuts down the control server.
func (s *Server) Close() error {
	s.cancel()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if s.httpServer != nil {
		if err := s.httpServer.Shutdown(ctx); err != nil {
			s.logger.Error("http server shutdown error", "error", err)
		}
	}
	s.wg.Wait()
	return nil
}

// expandPath expands the path using PathExpander if set.
func (s *Server) expandPath(path string) (string, error) {
	if s.PathExpander != nil {
		return s.PathExpander(path)
	}
	return path, nil
}

func (s *Server) handleStart(w http.ResponseWriter, r *http.Request) {
	var req StartRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body", err.Error())
		return
	}

	if req.Path == "" {
		writeJSONError(w, http.StatusBadRequest, "path required", nil)
		return
	}

	expandedPath, err := s.expandPath(req.Path)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid path: %v", err), nil)
		return
	}

	ctx := s.ctx
	if req.Timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(s.ctx, time.Duration(req.Timeout)*time.Second)
		defer cancel()
	}

	db := s.store.FindDB(expandedPath)
	if db == nil {
		writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("database not found: %s", expandedPath), nil)
		return
	}

	status := "started"
	if db.IsOpen() {
		status = "already_running"
	} else {
		db.SetHandover(Handover{TXID: ltx.TXID(req.HandoverTXID), WAL: req.HandoverWAL})
		db.BaseTXID = ltx.TXID(req.BaseTXID)
		if err := s.store.EnableDB(ctx, expandedPath); err != nil {
			db.SetHandover(Handover{})
			writeJSONError(w, http.StatusInternalServerError, err.Error(), nil)
			return
		}
	}
	var handover *HandoverProof
	if req.HandoverTXID != 0 && db.HandoverClaimed() {
		proof, err := db.ProveHandover(ctx)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, err.Error(), nil)
			return
		}
		handover = &proof
	}
	txID, err := s.storeTXID(expandedPath)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error(), nil)
		return
	}

	writeJSON(w, http.StatusOK, StartResponse{
		Status:   status,
		Path:     expandedPath,
		TXID:     txID,
		Handover: handover,
	})
}

func (s *Server) handleStop(w http.ResponseWriter, r *http.Request) {
	var req StopRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body", err.Error())
		return
	}

	if req.Path == "" {
		writeJSONError(w, http.StatusBadRequest, "path required", nil)
		return
	}

	expandedPath, err := s.expandPath(req.Path)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid path: %v", err), nil)
		return
	}

	timeout := req.Timeout
	if timeout == 0 {
		timeout = 30
	}
	ctx, cancel := context.WithTimeout(s.ctx, time.Duration(timeout)*time.Second)
	defer cancel()

	db := s.store.FindDB(expandedPath)
	if db == nil {
		writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("database not found: %s", expandedPath), nil)
		return
	}

	status := "stopped"
	if !db.IsOpen() {
		status = "already_stopped"
	} else {
		if err := s.store.DisableDB(ctx, expandedPath); err != nil {
			writeJSONError(w, http.StatusInternalServerError, err.Error(), nil)
			return
		}
	}
	txID, err := s.storeTXID(expandedPath)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error(), nil)
		return
	}

	writeJSON(w, http.StatusOK, StopResponse{
		Status: status,
		Path:   expandedPath,
		TXID:   txID,
	})
}

func (s *Server) storeTXID(path string) (uint64, error) {
	db := s.store.FindDB(path)
	if db == nil {
		return 0, fmt.Errorf("database not found: %s", path)
	}

	_, maxTXID, err := db.MaxLTX()
	if err != nil {
		return 0, fmt.Errorf("read txid: %w", err)
	}
	return uint64(maxTXID), nil
}

func (s *Server) handleTXID(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Query().Get("path")
	if path == "" {
		writeJSONError(w, http.StatusBadRequest, "path required", nil)
		return
	}

	expandedPath, err := s.expandPath(path)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid path: %v", err), nil)
		return
	}

	db := s.store.FindDB(expandedPath)
	if db == nil {
		writeJSONError(w, http.StatusNotFound, "database not found", nil)
		return
	}

	pos, err := db.Pos()
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error(), nil)
		return
	}

	writeJSON(w, http.StatusOK, TXIDResponse{
		TXID: uint64(pos.TXID),
	})
}

func (s *Server) handleSyncStatus(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Query().Get("path")
	if path != "" {
		expandedPath, err := s.expandPath(path)
		if err != nil {
			writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid path: %v", err), nil)
			return
		}

		db := s.store.FindDB(expandedPath)
		if db == nil {
			writeJSONError(w, http.StatusNotFound, "database not found", nil)
			return
		}

		writeJSON(w, http.StatusOK, SyncDiagnosticsResponse{
			Databases: []SyncDiagnostic{db.SyncDiagnostic()},
		})
		return
	}

	dbs := s.store.DBs()
	diagnostics := make([]SyncDiagnostic, 0, len(dbs))
	for _, db := range dbs {
		diagnostics = append(diagnostics, db.SyncDiagnostic())
	}
	writeJSON(w, http.StatusOK, SyncDiagnosticsResponse{Databases: diagnostics})
}

func writeJSON(w http.ResponseWriter, status int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeJSONError(w http.ResponseWriter, status int, message string, details interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(ErrorResponse{
		Error:   message,
		Details: details,
	})
}

// StartRequest is the request body for the /start endpoint.
type StartRequest struct {
	Path         string `json:"path"`
	Timeout      int    `json:"timeout,omitempty"`
	HandoverTXID uint64 `json:"handover_txid,omitempty"`
	HandoverWAL  WALEnd `json:"handover_wal"`
	BaseTXID     uint64 `json:"base_txid,omitempty"`
}

// StartResponse is the response body for the /start endpoint.
type StartResponse struct {
	Status   string         `json:"status"`
	Path     string         `json:"path"`
	TXID     uint64         `json:"txid"`
	Handover *HandoverProof `json:"handover,omitempty"`
}

// StopRequest is the request body for the /stop endpoint.
type StopRequest struct {
	Path    string `json:"path"`
	Timeout int    `json:"timeout,omitempty"`
}

// StopResponse is the response body for the /stop endpoint.
type StopResponse struct {
	Status string `json:"status"`
	Path   string `json:"path"`
	TXID   uint64 `json:"txid"`
}

// ErrorResponse is returned when an error occurs.
type ErrorResponse struct {
	Error   string      `json:"error"`
	Details interface{} `json:"details,omitempty"`
}

// TXIDResponse is the response body for the /txid endpoint.
type TXIDResponse struct {
	TXID uint64 `json:"txid"`
}

// SyncDiagnosticsResponse is the response body for /debug/sync-status.
type SyncDiagnosticsResponse struct {
	Databases []SyncDiagnostic `json:"databases"`
}

func (s *Server) handleSync(w http.ResponseWriter, r *http.Request) {
	var req SyncRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body", err.Error())
		return
	}

	if req.Path == "" {
		writeJSONError(w, http.StatusBadRequest, "path required", nil)
		return
	}

	expandedPath, err := s.expandPath(req.Path)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid path: %v", err), nil)
		return
	}

	var handover *HandoverProof
	if req.DrivenReplica != nil {
		opened, status, err := s.openDriven(expandedPath, *req.DrivenReplica)
		if err != nil {
			writeJSONError(w, status, err.Error(), nil)
			return
		}
		handover = opened.Handover
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(s.ctx, cancel)
	defer stop()
	if req.Wait && req.Timeout == 0 && req.Stall == 0 {
		req.Timeout = 30
	}
	switch db := s.store.FindDB(expandedPath); {
	case req.Stall > 0 && db != nil:
		var cancel context.CancelFunc
		ctx, cancel = db.untilStalled(ctx, time.Duration(req.Stall)*time.Second)
		defer cancel()
	case req.Timeout > 0:
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, time.Duration(req.Timeout)*time.Second)
		defer cancel()
	}

	if db := s.store.FindDB(expandedPath); db != nil {
		db.AddCuts(req.Cuts)
		defer db.flushCuts()()
		if handover == nil && req.DrivenReplica != nil && req.HandoverTXID != 0 && db.HandoverClaimed() {
			proof, err := db.ProveHandover(ctx)
			if err != nil {
				writeJSONError(w, http.StatusInternalServerError, err.Error(), nil)
				return
			}
			handover = &proof
		}
	}
	result, err := s.store.SyncDB(ctx, expandedPath, req.Wait, req.Checkpoint)
	if err != nil {
		var waitErr *ExecutorWaitError
		switch {
		case errors.Is(context.Cause(ctx), ErrStalled):
			writeJSONError(w, http.StatusGatewayTimeout, err.Error(), nil)
		case errors.Is(err, ErrDatabaseNotFound):
			writeJSONError(w, http.StatusNotFound, err.Error(), nil)
		case errors.Is(err, ErrDatabaseNotOpen):
			writeJSONError(w, http.StatusConflict, err.Error(), nil)
		case errors.Is(err, ErrSnapshotting):
			writeJSONError(w, http.StatusServiceUnavailable, err.Error(), nil)
		case isRefused(err):
			writeJSONError(w, http.StatusForbidden, err.Error(), nil)
		case errors.As(err, &waitErr):
			writeJSONError(w, http.StatusInternalServerError, err.Error(), waitErr.Holder)
		default:
			writeJSONError(w, http.StatusInternalServerError, err.Error(), nil)
		}
		return
	}

	var status string
	if !result.Changed {
		status = "no_change"
	} else if req.Wait {
		status = "synced"
	} else {
		status = "synced_local"
	}

	writeJSON(w, http.StatusOK, SyncResponse{
		Status:         status,
		Path:           expandedPath,
		TXID:           result.TXID,
		ReplicatedTXID: result.ReplicatedTXID,
		Handover:       handover,
	})
}

// SyncRequest is the request body for the /sync endpoint. A request that
// names a replica opens a database the store does not hold open, as
// /register-driven does, before it syncs.
type SyncRequest struct {
	Path string `json:"path"`
	*DrivenReplica
	Wait       bool `json:"wait,omitempty"`
	Checkpoint bool `json:"checkpoint,omitempty"`
	Timeout    int  `json:"timeout,omitempty"`
	// Stall, in seconds, ends the sync only once it moves no bytes for that
	// long, in place of Timeout.
	Stall int   `json:"stall,omitempty"`
	Cuts  []Cut `json:"cuts,omitempty"`
}

// SyncResponse is the response body for the /sync endpoint.
type SyncResponse struct {
	Status         string         `json:"status"`
	Path           string         `json:"path"`
	TXID           uint64         `json:"txid"`
	ReplicatedTXID uint64         `json:"replicated_txid"`
	Handover       *HandoverProof `json:"handover,omitempty"`
}

func (s *Server) handleHold(w http.ResponseWriter, r *http.Request) {
	var req HoldRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body", err.Error())
		return
	}
	if req.Path == "" || req.Name == "" || req.ChildBase == "" {
		writeJSONError(w, http.StatusBadRequest, "path, name and child_base required", nil)
		return
	}
	expandedPath, err := s.expandPath(req.Path)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid path: %v", err), nil)
		return
	}
	db := s.store.FindDB(expandedPath)
	if db == nil {
		writeJSONError(w, http.StatusNotFound, "database not found", nil)
		return
	}
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	defer context.AfterFunc(s.ctx, cancel)()
	ctx, done, ok := db.admit(ctx)
	if !ok {
		writeJSONError(w, http.StatusConflict, fmt.Sprintf("%s: %s", ErrDatabaseNotOpen, expandedPath), nil)
		return
	}
	defer done()
	switch err := db.compactor.Hold(ctx, req.Name, req.Hold); {
	case err == nil:
		writeJSON(w, http.StatusOK, HoldResponse{Status: "held", Path: expandedPath, Name: req.Name})
	case errors.Is(err, ErrHeldFileGone):
		writeJSONError(w, http.StatusGone, err.Error(), nil)
	case isRefused(err):
		writeJSONError(w, http.StatusForbidden, err.Error(), nil)
	default:
		writeJSONError(w, http.StatusInternalServerError, err.Error(), nil)
	}
}

// HoldRequest is the request body for the /hold endpoint: it keeps the files
// a child database's base record reads from this database's replica.
type HoldRequest struct {
	Path string `json:"path"`
	Name string `json:"name"`
	Hold
}

// HoldResponse is the response body for the /hold endpoint.
type HoldResponse struct {
	Status string `json:"status"`
	Path   string `json:"path"`
	Name   string `json:"name"`
}

func (s *Server) handleList(w http.ResponseWriter, _ *http.Request) {
	dbs := s.store.DBs()
	resp := ListResponse{
		Databases: make([]DatabaseSummary, 0, len(dbs)),
	}

	for _, db := range dbs {
		var status string
		if db.IsOpen() {
			if db.Replica != nil && db.Replica.MonitorEnabled {
				status = "replicating"
			} else {
				status = "open"
			}
		} else {
			status = "stopped"
		}

		summary := DatabaseSummary{
			Path:   db.Path(),
			Status: status,
		}

		if t := db.LastSuccessfulSyncAt(); !t.IsZero() {
			summary.LastSyncAt = &t
		}

		resp.Databases = append(resp.Databases, summary)
	}

	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleInfo(w http.ResponseWriter, _ *http.Request) {
	resp := InfoResponse{
		Version:       s.Version,
		PID:           os.Getpid(),
		StartedAt:     s.startedAt,
		UptimeSeconds: int64(time.Since(s.startedAt).Seconds()),
		DatabaseCount: len(s.store.DBs()),
	}

	writeJSON(w, http.StatusOK, resp)
}

// ListResponse is the response body for the /list endpoint.
type ListResponse struct {
	Databases []DatabaseSummary `json:"databases"`
}

// DatabaseSummary contains summary information about a database.
type DatabaseSummary struct {
	Path   string `json:"path"`
	Status string `json:"status"`

	// LastSyncAt is the timestamp of the last successful replica sync.
	// This reflects when data was last successfully uploaded to the replica
	// storage backend, not just when the local WAL was processed.
	LastSyncAt *time.Time `json:"last_sync_at,omitempty"`
}

// InfoResponse is the response body for the /info endpoint.
type InfoResponse struct {
	Version       string    `json:"version"`
	PID           int       `json:"pid"`
	UptimeSeconds int64     `json:"uptime_seconds"`
	StartedAt     time.Time `json:"started_at"`
	DatabaseCount int       `json:"database_count"`
}

// RegisterDatabaseRequest is the request body for the /register endpoint.
type RegisterDatabaseRequest struct {
	Path                 string `json:"path"`
	ReplicaURL           string `json:"replica_url"`
	Head                 string `json:"head,omitempty"`
	HandoverTXID         uint64 `json:"handover_txid,omitempty"`
	HandoverWAL          WALEnd `json:"handover_wal"`
	BaseTXID             uint64 `json:"base_txid,omitempty"`
	ReplicatedTXID       uint64 `json:"replicated_txid,omitempty"`
	MonitorIntervalMS    int64  `json:"monitor_interval_ms,omitempty"`
	SyncIntervalMS       int64  `json:"sync_interval_ms,omitempty"`
	CheckpointIntervalMS int64  `json:"checkpoint_interval_ms,omitempty"`
	TruncatePageN        int    `json:"truncate_page_n,omitempty"`
	JournalSizeLimit     *int64 `json:"journal_size_limit,omitempty"`
}

// RegisterDrivenRequest is the request body for the /register-driven endpoint.
// The database runs no loop of its own: it syncs, and checkpoints PASSIVE,
// only when /sync wakes it, and its registration replaces a stopped one.
// Retention, when set, is the database's own and only narrows the store's.
type RegisterDrivenRequest struct {
	Path string `json:"path"`
	DrivenReplica
}

// DrivenReplica is the replica and position a sync-driven database opens with.
type DrivenReplica struct {
	ReplicaURL       string `json:"replica_url"`
	Head             string `json:"head,omitempty"`
	HandoverTXID     uint64 `json:"handover_txid,omitempty"`
	HandoverWAL      WALEnd `json:"handover_wal"`
	BaseTXID         uint64 `json:"base_txid,omitempty"`
	ReplicatedTXID   uint64 `json:"replicated_txid,omitempty"`
	Retention        *bool  `json:"retention,omitempty"`
	AutoRecover      bool   `json:"auto_recover,omitempty"`
	TruncatePageN    int    `json:"truncate_page_n,omitempty"`
	JournalSizeLimit *int64 `json:"journal_size_limit,omitempty"`
}

// RegisterDatabaseResponse is the response body for the /register endpoint.
type RegisterDatabaseResponse struct {
	Status   string         `json:"status"`
	Path     string         `json:"path"`
	Handover *HandoverProof `json:"handover,omitempty"`
}

// UnregisterDatabaseRequest is the request body for the /unregister endpoint.
type UnregisterDatabaseRequest struct {
	Path    string `json:"path"`
	Timeout int    `json:"timeout,omitempty"`
}

// UnregisterDatabaseResponse is the response body for the /unregister endpoint.
type UnregisterDatabaseResponse struct {
	Status string `json:"status"`
	Path   string `json:"path"`
	TXID   uint64 `json:"txid"`
}

func (s *Server) handleRegister(w http.ResponseWriter, r *http.Request) {
	var req RegisterDatabaseRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body", err.Error())
		return
	}

	if req.Path == "" {
		writeJSONError(w, http.StatusBadRequest, "path required", nil)
		return
	}

	if req.ReplicaURL == "" {
		writeJSONError(w, http.StatusBadRequest, "replica_url required", nil)
		return
	}

	expandedPath, err := s.expandPath(req.Path)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid path: %v", err), nil)
		return
	}

	// Check if database already exists.
	if existing := s.store.FindDB(expandedPath); existing != nil {
		writeJSON(w, http.StatusOK, RegisterDatabaseResponse{
			Status: "already_registered",
			Path:   expandedPath,
		})
		return
	}

	// Create replica client from URL.
	client, err := NewReplicaClientFromURL(req.ReplicaURL)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid replica url: %v", err), nil)
		return
	}

	// Create new database.
	db := NewDB(expandedPath)
	if req.TruncatePageN != 0 {
		db.TruncatePageN = req.TruncatePageN
	}
	if req.JournalSizeLimit != nil {
		db.JournalSizeLimit = *req.JournalSizeLimit
	}
	db.BaseTXID = ltx.TXID(req.BaseTXID)
	if req.HandoverTXID != 0 {
		db.SetHandover(Handover{TXID: ltx.TXID(req.HandoverTXID), WAL: req.HandoverWAL})
	}

	if req.MonitorIntervalMS > 0 {
		db.MonitorInterval = time.Duration(req.MonitorIntervalMS) * time.Millisecond
	}
	if req.CheckpointIntervalMS > 0 {
		db.CheckpointInterval = time.Duration(req.CheckpointIntervalMS) * time.Millisecond
	}

	// Create replica and attach client.
	replica := NewReplica(db)
	replica.Client = client
	replica.HeadKey = req.Head
	replica.LastUploadedTXID = ltx.TXID(req.ReplicatedTXID)
	if req.SyncIntervalMS > 0 {
		replica.SyncInterval = time.Duration(req.SyncIntervalMS) * time.Millisecond
	}
	db.Replica = replica

	// Register database with store (this also opens the database).
	held, err := s.store.RegisterDB(db)
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("failed to register database: %v", err), nil)
		return
	}
	if held != db {
		writeJSON(w, http.StatusOK, RegisterDatabaseResponse{
			Status: "already_registered",
			Path:   expandedPath,
		})
		return
	}

	var handover *HandoverProof
	if req.HandoverTXID != 0 {
		proof, err := db.ProveHandover(s.ctx)
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("failed to prove hand-over: %v", err), nil)
			return
		}
		handover = &proof
	}

	writeJSON(w, http.StatusOK, RegisterDatabaseResponse{
		Status:   "registered",
		Path:     expandedPath,
		Handover: handover,
	})
}

func (s *Server) handleRegisterDriven(w http.ResponseWriter, r *http.Request) {
	var req RegisterDrivenRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body", err.Error())
		return
	}

	if req.Path == "" {
		writeJSONError(w, http.StatusBadRequest, "path required", nil)
		return
	}

	if req.ReplicaURL == "" {
		writeJSONError(w, http.StatusBadRequest, "replica_url required", nil)
		return
	}

	expandedPath, err := s.expandPath(req.Path)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid path: %v", err), nil)
		return
	}

	registered, status, err := s.openDriven(expandedPath, req.DrivenReplica)
	if err != nil {
		writeJSONError(w, status, err.Error(), nil)
		return
	}
	writeJSON(w, http.StatusOK, registered)
}

func (s *Server) openDriven(expandedPath string, req DrivenReplica) (RegisterDatabaseResponse, int, error) {
	held := RegisterDatabaseResponse{Status: "already_registered", Path: expandedPath}
	if existing := s.store.FindDB(expandedPath); existing != nil && existing.IsOpen() {
		return held, 0, nil
	} else if existing != nil {
		if err := s.store.UnregisterDB(s.ctx, expandedPath); err != nil {
			return held, http.StatusInternalServerError, fmt.Errorf("failed to replace stopped database: %w", err)
		}
	}

	client, err := NewReplicaClientFromURL(req.ReplicaURL)
	if err != nil {
		return held, http.StatusBadRequest, fmt.Errorf("invalid replica url: %w", err)
	}

	db := NewDB(expandedPath)
	if req.TruncatePageN != 0 {
		db.TruncatePageN = req.TruncatePageN
	}
	if req.JournalSizeLimit != nil {
		db.JournalSizeLimit = *req.JournalSizeLimit
	}
	db.SyncDriven = true
	db.BaseTXID = ltx.TXID(req.BaseTXID)
	if req.Retention != nil {
		db.RetentionEnabled = *req.Retention
	}
	if req.HandoverTXID != 0 {
		db.SetHandover(Handover{TXID: ltx.TXID(req.HandoverTXID), WAL: req.HandoverWAL})
	}
	replica := NewReplica(db)
	replica.Client = client
	replica.AutoRecoverEnabled = req.AutoRecover
	replica.HeadKey = req.Head
	replica.LastUploadedTXID = ltx.TXID(req.ReplicatedTXID)
	db.Replica = replica

	registered, err := s.store.RegisterDB(db)
	if err != nil {
		return held, http.StatusInternalServerError, fmt.Errorf("failed to register database: %w", err)
	}
	if registered != db {
		return held, 0, nil
	}

	var handover *HandoverProof
	if req.HandoverTXID != 0 {
		proof, err := db.ProveHandover(s.ctx)
		if err != nil {
			return held, http.StatusInternalServerError, fmt.Errorf("failed to prove hand-over: %w", err)
		}
		handover = &proof
	}
	return RegisterDatabaseResponse{Status: "registered", Path: expandedPath, Handover: handover}, 0, nil
}

func (s *Server) handleUnregister(w http.ResponseWriter, r *http.Request) {
	var req UnregisterDatabaseRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid request body", err.Error())
		return
	}

	if req.Path == "" {
		writeJSONError(w, http.StatusBadRequest, "path required", nil)
		return
	}

	expandedPath, err := s.expandPath(req.Path)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, fmt.Sprintf("invalid path: %v", err), nil)
		return
	}

	// Set up timeout context. Treat non-positive values as default.
	timeout := req.Timeout
	if timeout <= 0 {
		timeout = 30
	}
	ctx, cancel := context.WithTimeout(s.ctx, time.Duration(timeout)*time.Second)
	defer cancel()

	db := s.store.FindDB(expandedPath)

	// Remove database from store (this also closes it).
	if err := s.store.UnregisterDB(ctx, expandedPath); err != nil {
		writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("failed to unregister database: %v", err), nil)
		return
	}
	var txID uint64
	status := "already_unregistered"
	if db != nil {
		_, maxTXID, err := db.MaxLTX()
		if err != nil {
			writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("failed to read final txid: %v", err), nil)
			return
		}
		txID = uint64(maxTXID)
		status = "unregistered"
	}

	writeJSON(w, http.StatusOK, UnregisterDatabaseResponse{
		Status: status,
		Path:   expandedPath,
		TXID:   txID,
	})
}
