package exec

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/catdevman/sfn-local/internal/store"
)

func TestForgetOnSweepAndExpressCleanup(t *testing.T) {
	st := store.New()
	r := &Runner{Store: st}
	st.OnDrop = r.Forget

	def := `{"QueryLanguage":"JSONata","StartAt":"Set","States":{"Set":{"Type":"Pass","Assign":{"k":"v"},"Next":"Boom"},"Boom":{"Type":"Fail","Error":"E","Cause":"c"}}}`
	smARN := "arn:aws:states:us-east-1:123456789012:stateMachine:m"
	if _, err := st.PutMachine(store.Machine{
		ARN: smARN, Name: "m", Definition: def, Type: store.TypeStandard,
		Status: store.StatusActive, Created: time.Now(),
	}, nil); err != nil {
		t.Fatal(err)
	}

	stdARN := "arn:aws:states:us-east-1:123456789012:execution:m:fail1"
	_, handle, existed := st.PutExecution(store.Execution{
		ARN: stdARN, Name: "fail1", StateMachineARN: smARN, Definition: def,
		Input: "{}", Status: store.ExecRunning, Type: store.TypeStandard,
		Started: time.Now(), Deadline: time.Now().Add(time.Minute),
	})
	if existed {
		t.Fatal("unexpected existing execution")
	}
	r.Start(handle, stdARN)
	<-handle.Done

	r.mu.Lock()
	_, hasScope := r.scopes[stdARN]
	r.mu.Unlock()
	if !hasScope {
		t.Fatal("expected failed standard execution to keep scope for redrive")
	}

	if !st.MarkDeleting(smARN) {
		t.Fatal("MarkDeleting failed")
	}
	st.Sweep()

	r.mu.Lock()
	_, hasScopeAfter := r.scopes[stdARN]
	_, hasAttemptsAfter := r.attempts[stdARN]
	r.mu.Unlock()
	if hasScopeAfter || hasAttemptsAfter {
		t.Fatalf("expected swept execution to be evicted: scope=%v attempts=%v", hasScopeAfter, hasAttemptsAfter)
	}

	// Failed EXPRESS executions cannot be redriven and must evict immediately.
	expMachineARN := "arn:aws:states:us-east-1:123456789012:stateMachine:exp"
	if _, err := st.PutMachine(store.Machine{
		ARN: expMachineARN, Name: "exp", Definition: def, Type: store.TypeExpress,
		Status: store.StatusActive, Created: time.Now(),
	}, nil); err != nil {
		t.Fatal(err)
	}
	expARN := "arn:aws:states:us-east-1:123456789012:express:exp:run1:1"
	_, expHandle, existed := st.PutExecution(store.Execution{
		ARN: expARN, Name: "run1", StateMachineARN: expMachineARN, Definition: def,
		Input: "{}", Status: store.ExecRunning, Type: store.TypeExpress, Express: true,
		Started: time.Now(), Deadline: time.Now().Add(time.Minute),
	})
	if existed {
		t.Fatal("unexpected existing express execution")
	}
	r.Start(expHandle, expARN)
	<-expHandle.Done

	r.mu.Lock()
	_, expScope := r.scopes[expARN]
	r.mu.Unlock()
	if expScope {
		t.Fatal("expected failed express execution to drop scope immediately")
	}
}

func TestCancelAllStopsRunningExecutions(t *testing.T) {
	st := store.New()
	r := &Runner{Store: st}
	def := `{"StartAt":"W","States":{"W":{"Type":"Wait","Seconds":60,"End":true}}}`
	smARN := "arn:aws:states:us-east-1:123456789012:stateMachine:waiter"
	if _, err := st.PutMachine(store.Machine{
		ARN: smARN, Name: "waiter", Definition: def, Type: store.TypeStandard,
		Status: store.StatusActive, Created: time.Now(),
	}, nil); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{}, 1)
	r.Boundary = func(string) {
		select {
		case entered <- struct{}{}:
		default:
		}
	}
	execARN := "arn:aws:states:us-east-1:123456789012:execution:waiter:r1"
	_, handle, _ := st.PutExecution(store.Execution{
		ARN: execARN, Name: "r1", StateMachineARN: smARN, Definition: def,
		Input: "{}", Status: store.ExecRunning, Type: store.TypeStandard,
		Started: time.Now(), Deadline: time.Now().Add(time.Minute),
	})
	r.Start(handle, execARN)
	<-entered

	doneChans := st.CancelAll()
	if len(doneChans) != 1 {
		t.Fatalf("got %d done channels, want 1", len(doneChans))
	}
	select {
	case <-doneChans[0]:
	case <-time.After(2 * time.Second):
		t.Fatal("running execution did not stop after CancelAll")
	}
}

func BenchmarkFailedExpressRetention(b *testing.B) {
	st := store.New()
	r := &Runner{Store: st}
	payload := strings.Repeat("x", 8192)
	def := fmt.Sprintf(`{"QueryLanguage":"JSONata","StartAt":"Set","States":{"Set":{"Type":"Pass","Assign":{"blob":%q},"Next":"Boom"},"Boom":{"Type":"Fail","Error":"E","Cause":"c"}}}`, payload)
	smARN := "arn:aws:states:us-east-1:123456789012:stateMachine:exp-bench"
	if _, err := st.PutMachine(store.Machine{
		ARN: smARN, Name: "exp-bench", Definition: def, Type: store.TypeExpress,
		Status: store.StatusActive, Created: time.Now(),
	}, nil); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		arn := fmt.Sprintf("arn:aws:states:us-east-1:123456789012:express:exp-bench:run-%d:1", i)
		_, handle, _ := st.PutExecution(store.Execution{
			ARN: arn, Name: fmt.Sprintf("run-%d", i), StateMachineARN: smARN, Definition: def,
			Input: "{}", Status: store.ExecRunning, Type: store.TypeExpress, Express: true,
			Started: time.Now(), Deadline: time.Now().Add(time.Minute),
		})
		r.Start(handle, arn)
		<-handle.Done
		st.Drop(arn)
	}
	b.StopTimer()
	r.mu.Lock()
	leaked := len(r.scopes)
	r.mu.Unlock()
	b.ReportMetric(float64(leaked), "leaked-scopes")
}
