package task

import (
	"context"
	"fmt"
	"io"
	"log"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
)

func (m *Manager) worker(id int, ctx context.Context) {
	defer m.wg.Done()

	log.Printf("worker %d started", id)

	for {
		select {
		case task, ok := <-m.taskChan:
			if !ok {
				log.Printf("worker %d: channel closed, exiting", id)
				return
			}
			log.Printf("worker %d: processing task %s", id, task.ID)
			m.processTask(task, ctx)
		case <-ctx.Done():
			log.Printf("worker %d: context cancelled, exiting", id)
			return
		}
	}
}

func (m *Manager) processTask(task *Task, ctx context.Context) {
	log.Printf("Task %s: starting processing of %d", task.ID, len(task.URLs))
	m.updateTaskStatus(task, StatusProcessing)

	taskDir := filepath.Join(m.downloadDir, task.ID)
	if err := os.MkdirAll(taskDir, 0755); err != nil {
		log.Printf("Failed to create task directory %s: %v", taskDir, err)
		m.updateTaskStatus(task, StatusFailed)
		return
	}

	var results []FileResult
	var successCount, errorCount int

	for i, urlStr := range task.URLs {
		select {
		case <-ctx.Done():
			log.Printf("Task %s: context cancelled during processing", task.ID)
			m.updateTaskStatus(task, StatusFailed)
			return
		default:
			if !isValidURL(urlStr) {
				log.Printf("Task %s: URL %d is not a valid URL - %s", task.ID, i+1, urlStr)
				results = append(results, FileResult{
					URL:   urlStr,
					Error: "Invalid URL format",
				})
				errorCount++
				continue
			}

			log.Printf("Task %s: downloading URL %d/%d - %s", task.ID, i+1, len(task.URLs), urlStr)
			result := m.downloadFile(urlStr, taskDir, i)
			results = append(results, result)

			if result.Error != "" {
				log.Printf("Task %s: download failed: %s - %s", task.ID, urlStr, result.Error)
				errorCount++
			} else {
				log.Printf("Task %s: successfully downloaded %s to %s", task.ID, urlStr, result.Path)
				successCount++
			}
		}
	}

	task.Results = results

	if errorCount > 0 {
		m.updateTaskStatus(task, StatusFailed)
		log.Printf("Task %s: completed with %d successes and %d errors", task.ID, successCount, errorCount)
	} else {
		log.Printf("Task %s: completed successfully - all %d files downloaded", task.ID, successCount)
		m.updateTaskStatus(task, StatusComplete)
	}

}

func isValidURL(urlStr string) bool {
	u, err := url.Parse(urlStr)
	return err == nil && u.Scheme != "" && u.Host != ""
}

func (m *Manager) downloadFile(url string, taskDir string, i int) FileResult {
	result := FileResult{URL: url}

	client := &http.Client{Timeout: 60 * time.Second}

	req, err := http.NewRequest("GET", url, nil)
	if err != nil {
		result.Error = fmt.Sprintf("Failed to create HTTP request: %v", err)
		return result
	}

	req.Header.Add("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36")
	req.Header.Set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,image/webp,*/*;q=0.8")
	req.Header.Set("Accept-Language", "en-US,en;q=0.5")

	resp, err := client.Do(req)
	if err != nil {
		result.Error = fmt.Sprintf("Request failed: %v", err)
		return result
	}
	defer func() {
		if err = resp.Body.Close(); err != nil {
			log.Printf("Failed to close response body: %v", err)
		}
	}()

	if resp.ContentLength > 100*1024*1024 {
		result.Error = "file too large(max 100MB)"
		return result
	}

	if resp.StatusCode != http.StatusOK {
		result.Error = fmt.Sprintf("HTTP error %d: %s", resp.StatusCode, resp.Status)
		return result
	}

	buf := make([]byte, 512)
	n, err := resp.Body.Read(buf)
	if err != nil && err != io.EOF {
		result.Error = fmt.Sprintf("Failed to read response body: %v", err)
		return result
	}

	contentType := resp.Header.Get("Content-Type")
	if isHTMLContent(buf[:n], contentType) || isErrorContent(buf[:n]) {
		result.Error = "Server returned HTML or error page of image"
		return result
	}

	filename, err := getFilenameWithExtension(url, contentType, i, buf[:n])
	if err != nil {
		result.Error = fmt.Sprintf("Invalid URL: %v", err)
		return result
	}

	filePath := filepath.Join(taskDir, filename)

	file, err := os.Create(filePath)
	if err != nil {
		result.Error = fmt.Sprintf("Failed to create file: %v", err)
		return result
	}
	defer func() {
		if err = file.Close(); err != nil {
			log.Printf("Failed to close file %s: %v", filePath, err)
		}
	}()

	if _, err = file.Write(buf[:n]); err != nil {
		result.Error = fmt.Sprintf("Failed to write file: %v", err)
		file.Close()
		if removeErr := os.Remove(filePath); removeErr != nil {
			log.Printf("Failed to remove file %s: %v", filePath, removeErr)
		}
		return result
	}

	_, err = io.Copy(file, resp.Body)
	if err != nil {
		result.Error = fmt.Sprintf("Failed to write file: %v", err)
		file.Close()
		if removeErr := os.Remove(filePath); removeErr != nil {
			log.Printf("Failed to remove file %s: %v", filePath, removeErr)
		}
		return result
	}

	result.Path = filePath
	log.Printf("Successfully downloaded %s to %s", url, result.Path)
	return result
}

func isHTMLContent(data []byte, contentType string) bool {
	if strings.Contains(contentType, "text/html") {
		return true
	}

	contentStart := strings.ToLower(string(data))

	htmlSignature := []string{
		"<!DOCTYPE html>",
		"<html>",
		"<head>",
		"<body",
		"<title>",
	}

	for _, sig := range htmlSignature {
		if strings.Contains(contentStart, sig) {
			return true
		}
	}

	return false
}

func isErrorContent(data []byte) bool {
	contentStart := strings.ToLower(string(data))
	errorIndecators := []string{
		"error",
		"not found",
		"404",
		"forbidden",
		"unauthorized",
		"access denied",
		"image not found",
		"failed to load",
		"invalid",
	}

	for _, i := range errorIndecators {
		if strings.Contains(contentStart, i) {
			return true
		}
	}
	return false
}

func getFilenameFromURL(urlStr string, index int) (string, error) {
	u, err := url.Parse(urlStr)
	if err != nil {
		return "", err
	}

	filename := filepath.Base(u.Path)

	if filename == "" || filename == "." || filename == "/" {
		safeName := sanitizeFilename(filename)
		if safeName != "" {
			return safeName, nil
		}
	}

	return fmt.Sprintf("file_%d", index), nil
}

func getFilenameWithExtension(urlStr, contentType string, index int, fileHeader []byte) (string, error) {
	baseName, err := getFilenameFromURL(urlStr, index)
	if err != nil {
		return "", err
	}

	if ext := filepath.Ext(baseName); ext != "" && len(ext) < 6 {
		return baseName, nil
	}

	if extension := getExtensionFromSignature(fileHeader); extension != "" {
		if filepath.Ext(baseName) != "" {
			baseName = strings.TrimSuffix(baseName, filepath.Ext(baseName))
		}
		return baseName + extension, nil
	}

	extension := getExtensionFromContentType(contentType)
	if extension != "" {
		if filepath.Ext(baseName) != "" {
			baseName = strings.TrimSuffix(baseName, filepath.Ext(baseName))
		}
		return baseName + extension, nil
	}

	return baseName, nil
}

func getExtensionFromSignature(data []byte) string {
	if len(data) < 8 {
		return ""
	}

	// JPEG
	if len(data) >= 3 && data[0] == 0xFF && data[1] == 0xD8 && data[2] == 0xFF {
		return ".jpg"
	}
	// PNG
	if len(data) >= 8 && data[0] == 0x89 && data[1] == 0x50 && data[2] == 0x4E &&
		data[3] == 0x47 && data[4] == 0x0D && data[5] == 0x0A && data[6] == 0x1A && data[7] == 0x0A {
		return ".png"
	}
	// GIF
	if len(data) >= 6 && (string(data[:6]) == "GIF87a" || string(data[:6]) == "GIF89a") {
		return ".gif"
	}
	// WebP
	if len(data) >= 12 && string(data[0:4]) == "RIFF" && string(data[8:12]) == "WEBP" {
		return ".webp"
	}
	// PDF
	if len(data) >= 5 && string(data[0:5]) == "%PDF-" {
		return ".pdf"
	}
	// ZIP
	if len(data) >= 4 && data[0] == 0x50 && data[1] == 0x4B && data[2] == 0x03 && data[3] == 0x04 {
		return ".zip"
	}
	// MP3
	if len(data) >= 3 && (data[0] == 0x49 && data[1] == 0x44 && data[2] == 0x33) {
		return ".mp3"
	}
	// MP4
	if len(data) >= 12 && data[4] == 0x66 && data[5] == 0x74 && data[6] == 0x79 && data[7] == 0x70 {
		return ".mp4"
	}

	return ""
}

func getExtensionFromContentType(contentType string) string {
	mimeType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		mimeType = contentType
	}
	extensionMap := map[string]string{
		"image/jpeg":                   ".jpg",
		"image/jpg":                    ".jpg",
		"image/pjpeg":                  ".jpg",
		"image/png":                    ".png",
		"image/gif":                    ".gif",
		"image/webp":                   ".webp",
		"image/bmp":                    ".bmp",
		"image/svg+xml":                ".svg",
		"application/pdf":              ".pdf",
		"text/plain":                   ".txt",
		"text/html":                    ".html",
		"application/json":             ".json",
		"application/zip":              ".zip",
		"application/xml":              ".xml",
		"application/x-rar-compressed": ".rar",
		"application/x-7z-compressed":  ".7z",
		"application/gzip":             ".gz",
		"application/x-tar":            ".tar",
		"audio/mpeg":                   ".mp3",
		"audio/wav":                    ".wav",
		"video/mp4":                    ".mp4",
		"video/avi":                    ".avi",
		"text/csv":                     ".csv",
		"application/msword":           ".doc",
	}

	if ext, ok := extensionMap[mimeType]; ok {
		return ext
	}

	extensions, err := mime.ExtensionsByType(mimeType)
	if err == nil && len(extensions) > 0 {
		return extensions[0]
	}

	return ""
}

func sanitizeFilename(filename string) string {
	invalidChars := []string{"\\", "/", ":", "*", "?", "\"", "<", ">", "|", "&", "=", "%"}
	result := filename

	for _, char := range invalidChars {
		result = strings.ReplaceAll(result, char, "_")
	}

	result = strings.TrimSpace(result)

	if result == "" {
		return "file"
	}

	if len(result) > 20 {
		result = result[:20]
	}

	return result
}
