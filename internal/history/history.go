package history

import (
	"fmt"
	"math"
	"os"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
)

type Input struct {
	Put   bool
	Key   string
	Value string
}

type Output struct {
	Value string
}

type Recorder struct {
	mu    sync.Mutex
	start time.Time
	ops   []porcupine.Operation
}

func NewRecorder() *Recorder {
	return &Recorder{start: time.Now()}
}

func (r *Recorder) Now() int64 {
	return time.Since(r.start).Nanoseconds()
}

func (r *Recorder) Get(client int, key string, call int64, value string) {
	r.add(porcupine.Operation{ClientId: client, Input: Input{Key: key}, Call: call, Output: Output{Value: value}, Return: r.Now()})
}

func (r *Recorder) Put(client int, key, value string, call int64, acknowledged bool) {
	ret := int64(math.MaxInt64)
	if acknowledged {
		ret = r.Now()
	}
	r.add(porcupine.Operation{ClientId: client, Input: Input{Put: true, Key: key, Value: value}, Call: call, Output: Output{}, Return: ret})
}

func (r *Recorder) add(op porcupine.Operation) {
	r.mu.Lock()
	r.ops = append(r.ops, op)
	r.mu.Unlock()
}

func (r *Recorder) Len() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.ops)
}

func (r *Recorder) Check(timeout time.Duration, visualization string) porcupine.CheckResult {
	r.mu.Lock()
	ops := append([]porcupine.Operation{}, r.ops...)
	r.mu.Unlock()
	result, info := porcupine.CheckOperationsVerbose(Model, ops, timeout)
	if result == porcupine.Illegal && visualization != "" {
		if f, err := os.Create(visualization); err == nil {
			_ = porcupine.Visualize(Model, info, f)
			_ = f.Close()
		}
	}
	return result
}

var Model = porcupine.Model{
	Partition: func(ops []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range ops {
			key := op.Input.(Input).Key
			byKey[key] = append(byKey[key], op)
		}
		parts := make([][]porcupine.Operation, 0, len(byKey))
		for _, part := range byKey {
			parts = append(parts, part)
		}
		return parts
	},
	Init: func() any { return "" },
	Step: func(state, input, output any) (bool, any) {
		in := input.(Input)
		if in.Put {
			return true, in.Value
		}
		return output.(Output).Value == state.(string), state
	},
	Equal: func(a, b any) bool { return a == b },
	DescribeOperation: func(input, output any) string {
		in := input.(Input)
		if in.Put {
			return fmt.Sprintf("put(%s, %q)", in.Key, in.Value)
		}
		return fmt.Sprintf("get(%s) -> %q", in.Key, output.(Output).Value)
	},
}
