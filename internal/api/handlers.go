package api

import (
	"download-service/internal/task"
	"encoding/json"
	"log"
	"net/http"
)

type Handlers struct {
	taskManager *task.Manager
}

func NewHandlers(tm *task.Manager) *Handlers {
	return &Handlers{taskManager: tm}
}

type CreateTaskRequest struct {
	URLs []string `json:"urls"`
}

type CreateTaskResponse struct {
	TaskID string `json:"task_id"`
}

func (h *Handlers) CreateTask(w http.ResponseWriter, r *http.Request) {
	var req CreateTaskRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if len(req.URLs) == 0 {
		http.Error(w, "urls is required", http.StatusBadRequest)
		return
	}

	taskObj, err := h.taskManager.AddTask(req.URLs)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)
	if err = json.NewEncoder(w).Encode(CreateTaskResponse{TaskID: taskObj.ID}); err != nil {
		log.Printf("Failed to encode response: %v", err)
	}

}

func (h *Handlers) GetTaskStatus(w http.ResponseWriter, r *http.Request) {
	taskID := r.URL.Query().Get("id")
	if taskID == "" {
		http.Error(w, "task id is required", http.StatusBadRequest)
		return
	}

	taskObj, err := h.taskManager.GetTask(taskID)
	if err != nil {
		http.Error(w, err.Error(), http.StatusNotFound)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	if err = json.NewEncoder(w).Encode(taskObj); err != nil {
		log.Printf("Failed to encode response: %v", err)
	}
}
