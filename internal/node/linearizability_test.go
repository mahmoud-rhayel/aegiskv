package node_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/anishathalye/porcupine"

	"github.com/mahmoud-rhayel/aegiskv/internal/node"
	"github.com/mahmoud-rhayel/aegiskv/internal/transport"
)

const (
	opPut = iota
	opGet
)

type kvInput struct {
	Op    int
	Key   string
	Value string
}

type kvOutput struct {
	Value string
	Found bool
}

type kvState struct {
	Value string
	Found bool
}

// kvModel is the sequential specification of a register-per-key store.
var kvModel = porcupine.Model{
	Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
		byKey := map[string][]porcupine.Operation{}
		for _, op := range history {
			k := op.Input.(kvInput).Key
			byKey[k] = append(byKey[k], op)
		}
		out := make([][]porcupine.Operation, 0, len(byKey))
		for _, ops := range byKey {
			out = append(out, ops)
		}
		return out
	},
	Init: func() interface{} { return kvState{} },
	Step: func(state, input, output interface{}) (bool, interface{}) {
		st := state.(kvState)
		in := input.(kvInput)
		if in.Op == opPut {
			return true, kvState{Value: in.Value, Found: true}
		}
		out := output.(kvOutput)
		return out.Found == st.Found && out.Value == st.Value, st
	},
	Equal: func(a, b interface{}) bool { return a == b },
	DescribeOperation: func(input, output interface{}) string {
		in := input.(kvInput)
		if in.Op == opPut {
			return fmt.Sprintf("put(%s, %s)", in.Key, in.Value)
		}
		out := output.(kvOutput)
		return fmt.Sprintf("get(%s) -> %q found=%v", in.Key, out.Value, out.Found)
	},
}

type history struct {
	mu  sync.Mutex
	ops []porcupine.Operation
}

func (h *history) add(op porcupine.Operation) {
	h.mu.Lock()
	h.ops = append(h.ops, op)
	h.mu.Unlock()
}

// definitelyFailed reports errors that guarantee a write had no effect.
func definitelyFailed(err error) bool {
	return errors.Is(err, node.ErrNoLeader)
}

// TestLinearizableUnderChaos runs concurrent clients against a 5-node mTLS
// cluster while a nemesis kills leaders, restarts nodes and partitions the
// network, then verifies the recorded history with the Porcupine checker.
func TestLinearizableUnderChaos(t *testing.T) {
	duration := 6 * time.Second
	if testing.Short() {
		duration = 3 * time.Second
	}
	if v := os.Getenv("AEGIS_CHAOS_SECONDS"); v != "" {
		if s, err := strconv.Atoi(v); err == nil {
			duration = time.Duration(s) * time.Second
		}
	}
	c := newCluster(t, clusterOpts{size: 5, snapshotEntries: 300, snapshotTrailing: 50, noSync: true})
	c.waitLeader(10 * time.Second)

	var (
		h          history
		stop       atomic.Bool
		wg         sync.WaitGroup
		start      = time.Now()
		ok, failed atomic.Int64
		unknown    atomic.Int64
	)
	now := func() int64 { return int64(time.Since(start)) }
	keys := []string{"a", "b", "c", "d", "e", "f"}

	const clients = 10
	for cl := 0; cl < clients; cl++ {
		wg.Add(1)
		go func(cl int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(int64(cl) + time.Now().UnixNano())) // #nosec G404 -- test workload
			for seq := 0; !stop.Load(); seq++ {
				live := c.live()
				if len(live) == 0 {
					time.Sleep(5 * time.Millisecond)
					continue
				}
				via := live[rng.Intn(len(live))]
				key := keys[rng.Intn(len(keys))]
				ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
				call := now()
				if rng.Intn(2) == 0 {
					val := fmt.Sprintf("c%d-%d", cl, seq)
					err := c.put(ctx, via, key, val)
					ret := now()
					switch {
					case err == nil:
						ok.Add(1)
						h.add(porcupine.Operation{ClientId: cl, Input: kvInput{Op: opPut, Key: key, Value: val}, Call: call, Output: kvOutput{}, Return: ret})
					case definitelyFailed(err):
						failed.Add(1)
					default:
						// Outcome unknown: the write may take effect at any
						// point after the call, so it never "returns".
						unknown.Add(1)
						h.add(porcupine.Operation{ClientId: cl, Input: kvInput{Op: opPut, Key: key, Value: val}, Call: call, Output: kvOutput{}, Return: math.MaxInt64})
					}
				} else {
					v, found, err := c.read(ctx, via, key)
					ret := now()
					if err == nil {
						ok.Add(1)
						h.add(porcupine.Operation{ClientId: cl, Input: kvInput{Op: opGet, Key: key}, Call: call, Output: kvOutput{Value: v, Found: found}, Return: ret})
					} else {
						failed.Add(1) // failed reads have no effect
					}
				}
				cancel()
			}
		}(cl)
	}

	// Nemesis.
	rng := rand.New(rand.NewSource(time.Now().UnixNano())) // #nosec G404 -- test workload
	var actions []string
	deadline := time.Now().Add(duration)
	for time.Now().Before(deadline) {
		time.Sleep(time.Duration(300+rng.Intn(400)) * time.Millisecond)
		switch rng.Intn(4) {
		case 0: // kill the leader, restart it a little later
			lead := c.waitLeader(10 * time.Second)
			c.kill(lead)
			actions = append(actions, fmt.Sprintf("kill %d", lead))
			time.Sleep(time.Duration(200+rng.Intn(400)) * time.Millisecond)
			c.start(lead)
		case 1: // partition a random minority of two
			perm := rng.Perm(len(c.ids))
			minority := []uint64{c.ids[perm[0]], c.ids[perm[1]]}
			var majority []uint64
			for _, p := range perm[2:] {
				majority = append(majority, c.ids[p])
			}
			c.partition(minority, majority)
			actions = append(actions, fmt.Sprintf("partition %v|%v", minority, majority))
			time.Sleep(time.Duration(300+rng.Intn(500)) * time.Millisecond)
			c.heal()
		case 2: // isolate the leader alone
			lead := c.waitLeader(10 * time.Second)
			var rest []uint64
			for _, id := range c.ids {
				if id != lead {
					rest = append(rest, id)
				}
			}
			c.partition([]uint64{lead}, rest)
			actions = append(actions, fmt.Sprintf("isolate leader %d", lead))
			time.Sleep(time.Duration(300+rng.Intn(500)) * time.Millisecond)
			c.heal()
		case 3: // lossy, slow network
			for _, id := range c.ids {
				c.faults[id].Set(faultLossy())
			}
			actions = append(actions, "lossy network")
			time.Sleep(time.Duration(300+rng.Intn(500)) * time.Millisecond)
			c.heal()
		}
	}
	stop.Store(true)
	wg.Wait()
	c.heal()
	c.waitLeader(10 * time.Second)
	c.waitConverged(30 * time.Second)
	c.checkNoSplitBrain()

	t.Logf("nemesis: %v", actions)
	t.Logf("operations: ok=%d failed=%d unknown=%d", ok.Load(), failed.Load(), unknown.Load())
	if ok.Load() < 100 {
		t.Fatalf("too few successful operations (%d): cluster was not available enough", ok.Load())
	}
	res, info := porcupine.CheckOperationsVerbose(kvModel, h.ops, 2*time.Minute)
	switch res {
	case porcupine.Ok:
	case porcupine.Illegal:
		path := t.TempDir() + "/linearizability.html"
		if f, err := os.Create(path); err == nil { // #nosec G304 -- test temp dir
			_ = porcupine.Visualize(kvModel, info, f)
			_ = f.Close()
		}
		t.Fatalf("history is NOT linearizable (visualisation: %s)", path)
	default:
		t.Fatalf("linearizability check could not decide within the time limit (%d ops)", len(h.ops))
	}
}

func faultLossy() transport.FaultState {
	return transport.FaultState{LatencyMs: 5, JitterMs: 10, DropRate: 0.05}
}
