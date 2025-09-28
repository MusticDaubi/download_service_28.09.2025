package task

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
)

type Repository struct {
	dataDir string
	mu      sync.RWMutex
}

func NewRepository(dataDir string) (*Repository, error) {
	repo := &Repository{dataDir: dataDir}

	if err := os.MkdirAll(filepath.Join(dataDir, "tasks"), 0755); err != nil {
		return nil, err
	}

	return repo, nil
}

func (r *Repository) Save(task *Task) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	taskPath := filepath.Join(r.dataDir, "tasks", task.ID+".json")
	data, err := json.MarshalIndent(task, "", " ")
	if err != nil {
		return err
	}

	return os.WriteFile(taskPath, data, 0644)
}

func (r *Repository) Load(id string) (*Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	taskPath := filepath.Join(r.dataDir, "tasks", id+".json")
	data, err := os.ReadFile(taskPath)
	if err != nil {
		return nil, err
	}

	var task Task
	if err = json.Unmarshal(data, &task); err != nil {
		return nil, err
	}

	return &task, nil
}

func (r *Repository) GetAll() ([]*Task, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	taskPath := filepath.Join(r.dataDir, "tasks")
	files, err := os.ReadDir(taskPath)
	if err != nil {
		return nil, err
	}

	var tasks []*Task
	for _, f := range files {
		if f.IsDir() {
			continue
		}

		task, err := r.Load(f.Name()[:len(f.Name())-5])
		if err != nil {
			continue
		}

		tasks = append(tasks, task)
	}

	return tasks, nil
}
