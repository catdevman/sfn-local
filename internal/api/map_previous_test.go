package api

import (
	"runtime"
	"testing"

	"github.com/catdevman/sfn-local/internal/store"
)

// TestMapIterationStartedPrevious checks which event each MapIterationStarted
// follows, on one CPU, where an iteration's goroutine often starts after an
// earlier iteration has finished. Without MaxConcurrency every iteration
// follows MapStateStarted, as the map-concurrent recording shows. With it, an
// iteration that takes a freed slot follows the last event of the iteration
// that held it.
func TestMapIterationStartedPrevious(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	s := newService()
	for _, c := range []struct {
		name, maxc string
		fromStart  int
	}{
		{"map-unlimited", "", 8},
		{"map-two", `"MaxConcurrency":2,`, 2},
	} {
		def := `{"StartAt":"M","States":{"M":{"Type":"Map",` + c.maxc + `"ItemProcessor":{"StartAt":"P","States":{"P":{"Type":"Pass","End":true}}},"End":true}}}`
		ex := runMachine(t, s, c.name, def, "run", `[1,2,3,4,5,6,7,8]`)
		if ex.Status != store.ExecSucceeded {
			t.Fatalf("%s: %s %s %s", c.name, ex.Status, ex.Error, ex.Cause)
		}
		types := map[int64]string{}
		var mapStarted int64
		fromStart, fromPass := 0, 0
		for _, ev := range ex.History {
			types[ev.ID] = ev.Type
			switch ev.Type {
			case "MapStateStarted":
				mapStarted = ev.ID
			case "MapIterationStarted":
				switch {
				case ev.PreviousID == mapStarted:
					fromStart++
				case types[ev.PreviousID] == "PassStateExited":
					fromPass++
				default:
					t.Errorf("%s: iteration %d follows %s", c.name, ev.Index, types[ev.PreviousID])
				}
			}
		}
		if fromStart != c.fromStart || fromStart+fromPass != 8 {
			t.Errorf("%s: %d iterations follow MapStateStarted and %d a PassStateExited, want %d and %d", c.name, fromStart, fromPass, c.fromStart, 8-c.fromStart)
		}
	}
}
