package main

import (
	"bytes"
	"fmt"
	"strings"
	"sync"
	"testing"
)

func TestSyncWriterConcurrent(t *testing.T) {
	var buf bytes.Buffer
	w := &syncWriter{w: &buf}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for j := range 25 {
				fmt.Fprintf(w, "worker-%d-line-%d\n", id, j)
			}
		}(i)
	}
	wg.Wait()
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 16*25 {
		t.Fatalf("got %d lines, want %d", len(lines), 16*25)
	}
}
