package main

import (
	"context"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"download-service/internal/api"
	"download-service/internal/task"
)

func main() {
	dataDir := "./data"
	downloadDir := filepath.Join(dataDir, "downloads")

	if err := os.MkdirAll(downloadDir, 0755); err != nil {
		log.Fatal(err)
	}

	repo, err := task.NewRepository(dataDir)
	if err != nil {
		log.Fatal(err)
	}

	manager := task.NewManager(repo, downloadDir, 3)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	manager.Start(ctx)

	handlers := api.NewHandlers(manager)

	mux := http.NewServeMux()
	mux.HandleFunc("/tasks", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			handlers.CreateTask(w, r)
		default:
			http.Error(w, http.StatusText(http.StatusMethodNotAllowed), http.StatusMethodNotAllowed)
		}
	})
	mux.HandleFunc("/task", handlers.GetTaskStatus)

	server := &http.Server{
		Addr:    ":8080",
		Handler: mux,
	}

	go func() {
		log.Println("server listening on :8080")
		if err = server.ListenAndServe(); err != nil && !errors.Is(http.ErrServerClosed, err) {
			log.Fatal(err)
		}
	}()

	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	sig := <-quit
	log.Printf("Received signal: %s. Shutting down server...\n", sig)

	shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer shutdownCancel()

	if err = server.Shutdown(shutdownCtx); err != nil {
		log.Printf("Error shutting down server: %v\n", err)
	}

	cancel()
	manager.Stop()

	log.Println("Server stopped")
}
