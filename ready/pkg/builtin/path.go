package builtin

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// resolveToCwd resolves path against cwd: absolute paths are kept as they
// are, relative ones are joined to cwd. Pi's resolveToCwd, ported.
func resolveToCwd(path, cwd string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(cwd, path)
}

// readCandidates yields the candidate paths for a read: the resolved path and,
// for relative paths, the cwd-joined variant — Pi's findFile walks candidates
// until one exists and is readable.
func readCandidates(path, cwd string) []string {
	abs := resolveToCwd(path, cwd)
	if abs == path || filepath.IsAbs(path) {
		return []string{abs}
	}
	return []string{abs, path}
}

// findFile returns the first candidate that exists and is a readable regular
// file, mirroring Pi's findFile.
func findFile(path, cwd string) (string, error) {
	for _, candidate := range readCandidates(path, cwd) {
		info, err := os.Stat(candidate)
		if err != nil {
			continue
		}
		if !info.Mode().IsRegular() {
			continue
		}
		f, err := os.Open(candidate)
		if err != nil {
			continue
		}
		_ = f.Close()
		return candidate, nil
	}
	return "", fmt.Errorf("file not found or not readable: %s", path)
}

// isImagePath reports whether the extension marks an image Pi reads as an
// attachment.
func isImagePath(path string) bool {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp":
		return true
	}
	return false
}

// imageMimeType maps the extension to the MIME type Pi attaches.
func imageMimeType(path string) string {
	switch strings.ToLower(filepath.Ext(path)) {
	case ".jpg", ".jpeg":
		return "image/jpeg"
	case ".png":
		return "image/png"
	case ".gif":
		return "image/gif"
	case ".webp":
		return "image/webp"
	case ".bmp":
		return "image/bmp"
	}
	return "application/octet-stream"
}
