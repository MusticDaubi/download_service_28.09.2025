package task

import (
	"context"
	"crypto/rand"
	"fmt"
	"log"
	"sync"
	"time"
)

type Manager struct {
	repo        *Repository
	downloadDir string
	workers     int
	taskChan    chan *Task
	wg          sync.WaitGroup
	mu          sync.RWMutex
	tasks       map[string]*Task
	cancel      context.CancelFunc
}

func NewManager(repo *Repository, downloadDir string, workers int) *Manager {
	return &Manager{
		repo:        repo,
		downloadDir: downloadDir,
		workers:     workers,
		taskChan:    make(chan *Task, 100),
		tasks:       make(map[string]*Task),
	}
}

func (m *Manager) Start(ctx context.Context) {
	if err := m.restoreTasks(); err != nil {
		fmt.Printf("Failed to restore tasks: %v\n", err)
	}

	for i := 0; i < m.workers; i++ {
		m.wg.Add(1)
		go m.worker(i, ctx)
	}

	go func() {
		<-ctx.Done()
		m.Stop()
	}()
}

func (m *Manager) Stop() {
	close(m.taskChan)
	m.wg.Wait()
}

func (m *Manager) generateID() string {
	timestamp := time.Now().Unix()

	randomBytes := make([]byte, 8)
	_, err := rand.Read(randomBytes)
	if err != nil {
		log.Printf("Failed to generate random bytes: %v", err)
		return fmt.Sprintf("task_%d", timestamp)
	}

	return fmt.Sprintf("task_%d_%x", timestamp, randomBytes)
}

func (m *Manager) AddTask(urls []string) (*Task, error) {
	task := &Task{
		ID:        m.generateID(),
		URLs:      urls,
		Status:    StatusPending,
		CreatedAt: time.Now(),
		UpdatedAt: time.Now(),
	}

	m.mu.Lock()
	m.tasks[task.ID] = task
	m.mu.Unlock()

	if err := m.repo.Save(task); err != nil {
		m.mu.Lock()
		delete(m.tasks, task.ID)
		m.mu.Unlock()
		return nil, err
	}

	select {
	case m.taskChan <- task:
	default:
		return nil, fmt.Errorf("task channel is full")
	}

	return task, nil
}

func (m *Manager) GetTask(id string) (*Task, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	task, exists := m.tasks[id]
	if !exists {
		return nil, fmt.Errorf("task %s not found", id)
	}

	return task, nil
}

func (m *Manager) restoreTasks() error {
	tasks, err := m.repo.GetAll()
	if err != nil {
		return fmt.Errorf("Failed to load tasks: %v\n", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	for _, task := range tasks {
		m.tasks[task.ID] = task

		if task.Status == StatusPending || task.Status == StatusProcessing {
			task.Status = StatusPending
			select {
			case m.taskChan <- task:
			default:
				log.Printf("task channel is full, skipping task %s", task.ID)
			}
		}
	}

	return nil
}

func (m *Manager) updateTaskStatus(task *Task, status TaskStatus) {
	m.mu.Lock()
	task.Status = status
	task.UpdatedAt = time.Now()
	m.mu.Unlock()

	if err := m.repo.Save(task); err != nil {
		log.Printf("Failed to save task: %v", err)
	}
}
