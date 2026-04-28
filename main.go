package main

import (
	"context"
	"encoding/json"
	"flag"

	//"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

/*
igor.baranov@gmail.com
*/

var ErrQueueClosed = errors.New("queue closed")

type Queue struct {
	mu       sync.Mutex
	name     string
	messages []string
	waiters  []*waiter
	closed   bool
}

type waiter struct {
	ch chan string
}

func (q *Queue) Enqueue(msg string) error {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return ErrQueueClosed
	}

	if len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters = q.waiters[1:]
		w.ch <- msg
		close(w.ch)
		return nil
	}

	q.messages = append(q.messages, msg)
	return nil
}

func (q *Queue) Dequeue(ctx context.Context) (string, error) {
	q.mu.Lock()
	if q.closed {
		q.mu.Unlock()
		return "", ErrQueueClosed
	}

	if len(q.messages) > 0 {
		msg := q.messages[0]
		q.messages = q.messages[1:]
		q.mu.Unlock()
		return msg, nil
	}

	w := &waiter{ch: make(chan string, 1)}
	q.waiters = append(q.waiters, w)
	q.mu.Unlock()

	select {
	case msg, ok := <-w.ch:
		if !ok {
			return "", ErrQueueClosed
		}
		return msg, nil
	case <-ctx.Done():
		q.mu.Lock()
		for i, ww := range q.waiters {
			if ww == w {
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				break
			}
		}
		q.mu.Unlock()
		return "", ctx.Err()
	}
}

func (q *Queue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()

	if q.closed {
		return
	}
	q.closed = true

	for _, w := range q.waiters {
		close(w.ch)
	}
	q.waiters = nil
}

type QueueManager struct {
	mu     sync.RWMutex
	queues map[string]*Queue
}

func NewQueueManager() *QueueManager {
	return &QueueManager{
		queues: make(map[string]*Queue),
	}
}

func (m *QueueManager) Get(name string) (*Queue, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	q, ok := m.queues[name]
	return q, ok
}

func (m *QueueManager) GetOrCreate(name string) *Queue {
	m.mu.Lock()
	defer m.mu.Unlock()

	if q, ok := m.queues[name]; ok {
		return q
	}

	q := &Queue{
		name:     name,
		messages: make([]string, 0),
		waiters:  make([]*waiter, 0),
	}
	m.queues[name] = q
	return q
}

func (m *QueueManager) CloseAll() {
	m.mu.RLock()
	defer m.mu.RUnlock()

	for _, q := range m.queues {
		q.Close()
	}
}

type Server struct {
	mgr *QueueManager
}

func NewServer() *Server {
	return &Server{mgr: NewQueueManager()}
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/", s.handleQueue)
	return mux
}

func (s *Server) handleQueue(w http.ResponseWriter, r *http.Request) {
	path := strings.Trim(r.URL.Path, "/")
	if path == "" {
		http.Error(w, "missing queue name", http.StatusBadRequest)
		return
	}

	parts := strings.Split(path, "/")
	name := parts[0]

	switch r.Method {
	case http.MethodPut:
		s.handlePut(w, r, name)
	case http.MethodGet:
		s.handleGet(w, r, name)
	default:
		w.Header().Set("Allow", "PUT, GET")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handlePut(w http.ResponseWriter, r *http.Request, name string) {
	msg := r.URL.Query().Get("v")
	if strings.TrimSpace(msg) == "" {
		http.Error(w, "missing v", http.StatusBadRequest)
		return
	}

	q := s.mgr.GetOrCreate(name)
	if err := q.Enqueue(msg); err != nil {
		if errors.Is(err, ErrQueueClosed) {
			http.Error(w, "queue closed", http.StatusGone)
			return
		}
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.WriteHeader(http.StatusAccepted)
}

func (s *Server) handleGet(w http.ResponseWriter, r *http.Request, name string) {
	q, ok := s.mgr.Get(name)
	if !ok {
		http.NotFound(w, r)
		return
	}

	timeoutSec := 5 // default 5 sec, move to config!
	if raw := strings.TrimSpace(r.URL.Query().Get("timeout")); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v < 0 {
			http.Error(w, "invalid timeout", http.StatusBadRequest)
			return
		}
		timeoutSec = v
	}

	ctx := r.Context()
	var cancel context.CancelFunc
	if timeoutSec > 0 {
		ctx, cancel = context.WithTimeout(r.Context(), time.Duration(timeoutSec)*time.Second)
		defer cancel()
	}

	msg, err := q.Dequeue(ctx)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			http.NotFound(w, r)
			return
		}
		if errors.Is(err, ErrQueueClosed) {
			http.NotFound(w, r)
			return
		}
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]string{
		"queue": name,
		"v":     msg,
	})
}

func main() {

	port := flag.String("port", "8089", "port to listen on")
	flag.Parse()

	addr := ":" + *port

	server := NewServer()

	httpServer := &http.Server{
		Addr:    addr,
		Handler: server.routes(),
		BaseContext: func(_ net.Listener) context.Context {
			return context.Background()
		},
	}

	sigCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	go func() {
		log.Printf("listening on %s\n", addr)
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Fatalf("listen: %v", err)
		}
	}()

	<-sigCtx.Done()
	log.Println("shutdown signal received")

	server.mgr.CloseAll()

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := httpServer.Shutdown(shutdownCtx); err != nil {
		log.Printf("graceful shutdown error: %v", err)
	}
	log.Println("server stopped")
}
