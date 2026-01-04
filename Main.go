package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"time"
)

type Server struct {
	mu       sync.Mutex
	data     map[string]string
	requests int
}

func NewServer() *Server {
	return &Server{
		data: make(map[string]string),
	}
}

func (s *Server) postDataHandler(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests++
	defer s.mu.Unlock()

	var body map[string]string
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		http.Error(w, "invalid JSON", http.StatusBadRequest)
		return
	}

	for k, v := range body {
		s.data[k] = v
	}

	w.WriteHeader(http.StatusCreated)
}

func (s *Server) getDataHandler(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests++
	defer s.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(s.data)
}

func (s *Server) deleteDataHandler(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests++
	defer s.mu.Unlock()

	key := r.PathValue("key")
	delete(s.data, key)

	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) statsHandler(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	s.requests++
	stats := map[string]int{
		"total_requests": s.requests,
		"database_size":  len(s.data),
	}
	s.mu.Unlock()

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(stats)
}

func (s *Server) startBackgroundWorker(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			s.mu.Lock()
			fmt.Printf("Requests: %d, Database size: %d\n", s.requests, len(s.data))
			s.mu.Unlock()
		case <-ctx.Done():
			fmt.Println("Background worker stopped")
			return
		}
	}
}

func main() {
	server := NewServer()

	mux := http.NewServeMux()
	mux.HandleFunc("POST /data", server.postDataHandler)
	mux.HandleFunc("GET /data", server.getDataHandler)
	mux.HandleFunc("DELETE /data/{key}", server.deleteDataHandler)
	mux.HandleFunc("GET /stats", server.statsHandler)

	httpServer := &http.Server{
		Addr:    ":8081",
		Handler: mux,
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	go server.startBackgroundWorker(ctx)

	go func() {
		fmt.Println("Server started on :8081	")
		if err := httpServer.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			fmt.Println(err)
		}
	}()

	<-ctx.Done()
	fmt.Println("Shutting down server...")

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	httpServer.Shutdown(shutdownCtx)

	fmt.Println("Server stopped")
}
