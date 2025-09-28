package task

import "time"

type TaskStatus string

const (
	StatusPending    TaskStatus = "pending"
	StatusComplete   TaskStatus = "complete"
	StatusProcessing TaskStatus = "processing"
	StatusFailed     TaskStatus = "failed"
)

type Task struct {
	ID        string       `json:"id"`
	URLs      []string     `json:"urls"`
	Status    TaskStatus   `json:"status"`
	CreatedAt time.Time    `json:"created_at"`
	UpdatedAt time.Time    `json:"updated_at"`
	Results   []FileResult `json:"results,omitempty"`
}

type FileResult struct {
	URL   string `json:"url"`
	Path  string `json:"path,omitempty"`
	Error string `json:"error,omitempty"`
}
