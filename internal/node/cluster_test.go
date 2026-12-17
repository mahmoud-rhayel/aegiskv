package node_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"

	"github.com/mahmoud-rhayel/aegiskv/internal/fsm"
	"github.com/mahmoud-rhayel/aegiskv/internal/node"
	"github.com/mahmoud-rhayel/aegiskv/internal/pki"
	"github.com/mahmoud-rhayel/aegiskv/internal/seal"
	"github.com/mahmoud-rhayel/aegiskv/internal/transport"
)

// cluster is an in-process AegisKV cluster whose replicas talk to each other
// over real gRPC connections secured with mutual TLS on 127.0.0.1.
type cluster struct {
	t    testing.TB
	dir  string
	ids  []uint64
	opts clusterOpts

	mu      sync.Mutex
	addrs   map[uint64]string
	members map[uint64]*member
	faults  map[uint64]*transport.Faults

	leaders sync.Map // term -> leader id, filled by the split-brain monitor
	stopMon chan struct{}
	monDone chan struct{}
	monErr  chan error
}

type clusterOpts struct {
	size             int
	snapshotEntries  uint64
	snapshotTrailing uint64
	noSync           bool
	encrypted        bool
}

type member struct {
	id   uint64
	srv  *grpc.Server
	tr   *transport.Transport
	node *node.Node
}

func testLogger() *slog.Logger {
	if os.Getenv("AEGIS_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return slog.New(slog.DiscardHandler)
}

func newCluster(t testing.TB, opts clusterOpts) *cluster {
	t.Helper()
	c := &cluster{
		t: t, dir: t.TempDir(), opts: opts,
		addrs: map[uint64]string{}, members: map[uint64]*member{}, faults: map[uint64]*transport.Faults{},
		stopMon: make(chan struct{}), monDone: make(chan struct{}), monErr: make(chan error, 1),
	}
	ca, err := pki.NewCA("aegiskv-test-ca", time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	var keyring *seal.Keyring
	if opts.encrypted {
		if keyring, err = seal.GenerateKeyring(); err != nil {
			t.Fatal(err)
		}
		raw, err := seal.MarshalKeyring(keyring)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(c.dir, "keys.json"), raw, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for i := 1; i <= opts.size; i++ {
		id := uint64(i)
		c.ids = append(c.ids, id)
		certPEM, keyPEM, err := ca.IssueNode(id, []string{"127.0.0.1", "localhost"}, time.Hour)
		if err != nil {
			t.Fatal(err)
		}
		d := filepath.Join(c.dir, fmt.Sprintf("node%d", id), "tls")
		if err := os.MkdirAll(d, 0o700); err != nil {
			t.Fatal(err)
		}
		for name, data := range map[string][]byte{"ca.crt": ca.CertPEM(), "node.crt": certPEM, "node.key": keyPEM} {
			if err := os.WriteFile(filepath.Join(d, name), data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		lis, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		c.addrs[id] = lis.Addr().String()
		_ = lis.Close()
		c.faults[id] = transport.NewFaults()
	}
	for _, id := range c.ids {
		c.start(id)
	}
	go c.monitor()
	t.Cleanup(c.close)
	return c
}

func (c *cluster) keyring() *seal.Keyring {
	if !c.opts.encrypted {
		return nil
	}
	k, err := seal.LoadKeyringFile(filepath.Join(c.dir, "keys.json"))
	if err != nil {
		c.t.Fatal(err)
	}
	return k
}

func (c *cluster) start(id uint64) {
	c.t.Helper()
	files := pki.Files{
		CA:   filepath.Join(c.dir, fmt.Sprintf("node%d", id), "tls", "ca.crt"),
		Cert: filepath.Join(c.dir, fmt.Sprintf("node%d", id), "tls", "node.crt"),
		Key:  filepath.Join(c.dir, fmt.Sprintf("node%d", id), "tls", "node.key"),
	}
	serverTLS, err := pki.ServerConfig(files)
	if err != nil {
		c.t.Fatal(err)
	}
	clientTLS, err := pki.ClientConfig(files)
	if err != nil {
		c.t.Fatal(err)
	}
	peers := map[uint64]string{}
	for _, p := range c.ids {
		if p != id {
			peers[p] = c.addrs[p]
		}
	}
	tr, err := transport.New(transport.Config{ID: id, Peers: peers, ClientTLS: clientTLS, Faults: c.faults[id], Logger: testLogger()})
	if err != nil {
		c.t.Fatal(err)
	}
	var lis net.Listener
	for attempt := 0; ; attempt++ {
		if lis, err = net.Listen("tcp", c.addrs[id]); err == nil {
			break
		}
		if attempt > 50 {
			c.t.Fatalf("rebind %s: %v", c.addrs[id], err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	srv := grpc.NewServer(transport.ServerOptions(serverTLS)...)
	tr.Register(srv)
	go func() { _ = srv.Serve(lis) }()
	n, err := node.Start(node.Config{
		ID: id, Voters: c.ids, DataDir: filepath.Join(c.dir, fmt.Sprintf("node%d", id), "data"),
		TickInterval: 20 * time.Millisecond, ElectionTicks: 10, HeartbeatTicks: 1,
		SnapshotEntries: c.opts.snapshotEntries, SnapshotTrailing: c.opts.snapshotTrailing,
		Keyring: c.keyring(), Transport: tr, Logger: testLogger(), NoSync: c.opts.noSync,
	})
	if err != nil {
		srv.Stop()
		c.t.Fatalf("start node %d: %v", id, err)
	}
	tr.Start()
	c.mu.Lock()
	c.members[id] = &member{id: id, srv: srv, tr: tr, node: n}
	c.mu.Unlock()
}

// kill stops a replica abruptly: no leadership hand-off, connections cut.
func (c *cluster) kill(id uint64) {
	c.mu.Lock()
	m := c.members[id]
	delete(c.members, id)
	c.mu.Unlock()
	if m == nil {
		return
	}
	m.srv.Stop()
	m.node.Stop(false)
	m.tr.Stop()
}

func (c *cluster) close() {
	select {
	case <-c.stopMon:
	default:
		close(c.stopMon)
		<-c.monDone
	}
	for _, id := range c.ids {
		c.kill(id)
	}
}

func (c *cluster) get(id uint64) *node.Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	if m := c.members[id]; m != nil {
		return m.node
	}
	return nil
}

func (c *cluster) live() []uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	var ids []uint64
	for id := range c.members {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids
}

// monitor samples every replica and fails if two nodes ever claim
// leadership of the same term (split brain).
func (c *cluster) monitor() {
	defer close(c.monDone)
	tk := time.NewTicker(2 * time.Millisecond)
	defer tk.Stop()
	for {
		select {
		case <-c.stopMon:
			return
		case <-tk.C:
		}
		for _, id := range c.live() {
			n := c.get(id)
			if n == nil {
				continue
			}
			s := n.Status()
			if s.Role != "leader" {
				continue
			}
			if prev, loaded := c.leaders.LoadOrStore(s.Term, s.ID); loaded && prev.(uint64) != s.ID {
				select {
				case c.monErr <- fmt.Errorf("split brain: term %d has leaders %d and %d", s.Term, prev, s.ID):
				default:
				}
			}
		}
	}
}

func (c *cluster) checkNoSplitBrain() {
	c.t.Helper()
	select {
	case err := <-c.monErr:
		c.t.Fatal(err)
	default:
	}
}

// partition splits the network into the given groups; traffic only flows
// within a group.
func (c *cluster) partition(groups ...[]uint64) {
	group := map[uint64]int{}
	for gi, g := range groups {
		for _, id := range g {
			group[id] = gi
		}
	}
	for _, id := range c.ids {
		var blocked []uint64
		for _, other := range c.ids {
			if other != id && group[other] != group[id] {
				blocked = append(blocked, other)
			}
		}
		c.faults[id].Set(transport.FaultState{BlockedPeers: blocked})
	}
}

func (c *cluster) heal() {
	for _, id := range c.ids {
		c.faults[id].Heal()
	}
}

// waitLeader waits until a single leader among ids is acknowledged by a
// majority of them.
func (c *cluster) waitLeader(timeout time.Duration, among ...uint64) uint64 {
	c.t.Helper()
	if len(among) == 0 {
		among = c.ids
	}
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		votes := map[[2]uint64]int{}
		for _, id := range among {
			if n := c.get(id); n != nil {
				s := n.Status()
				if s.Lead != 0 {
					votes[[2]uint64{s.Lead, s.Term}]++
				}
			}
		}
		for k, v := range votes {
			if v > len(c.ids)/2 {
				if n := c.get(k[0]); n != nil && n.Status().Role == "leader" {
					return k[0]
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	c.t.Fatalf("no leader elected among %v within %v", among, timeout)
	return 0
}

func (c *cluster) put(ctx context.Context, via uint64, key, value string) error {
	n := c.get(via)
	if n == nil {
		return node.ErrStopped
	}
	cmd, err := fsm.EncodePut([]byte(key), []byte(value), 0)
	if err != nil {
		return err
	}
	_, err = n.Propose(ctx, cmd)
	return err
}

func (c *cluster) read(ctx context.Context, via uint64, key string) (string, bool, error) {
	n := c.get(via)
	if n == nil {
		return "", false, node.ErrStopped
	}
	if _, err := n.LinearizableRead(ctx); err != nil {
		return "", false, err
	}
	v, _, found, err := n.FSM().Get([]byte(key))
	return string(v), found, err
}

// waitConverged waits until every live replica has applied the same index
// and holds identical data.
func (c *cluster) waitConverged(timeout time.Duration) {
	c.t.Helper()
	deadline := time.Now().Add(timeout)
	var last string
	for time.Now().Before(deadline) {
		ids := c.live()
		var commit uint64
		ok := true
		for _, id := range ids {
			s := c.get(id).Status()
			if commit == 0 {
				commit = s.Commit
			}
			if s.Commit != commit || s.Applied != commit {
				ok = false
				last = fmt.Sprintf("node %d commit=%d applied=%d (want %d)", id, s.Commit, s.Applied, commit)
				break
			}
		}
		if ok {
			ref := dump(c.t, c.get(ids[0]))
			for _, id := range ids[1:] {
				if got := dump(c.t, c.get(id)); got != ref {
					ok = false
					last = fmt.Sprintf("node %d data differs from node %d", id, ids[0])
					break
				}
			}
			if ok {
				return
			}
		}
		time.Sleep(25 * time.Millisecond)
	}
	c.t.Fatalf("cluster did not converge within %v: %s", timeout, last)
}

func dump(t testing.TB, n *node.Node) string {
	t.Helper()
	kvs, _, err := n.FSM().Scan(nil, nil, 0, false)
	if err != nil {
		t.Fatal(err)
	}
	h := ""
	for _, kv := range kvs {
		h += string(kv.Key) + "=" + string(kv.Value) + ";"
	}
	return h
}

// ---------------------------------------------------------------- tests

func TestClusterReplicatesOverMTLS(t *testing.T) {
	c := newCluster(t, clusterOpts{size: 3, encrypted: true})
	lead := c.waitLeader(10 * time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	// Write through every node: followers forward to the leader.
	for i := 0; i < 60; i++ {
		via := c.ids[i%len(c.ids)]
		if err := c.put(ctx, via, fmt.Sprintf("key-%03d", i), fmt.Sprintf("value-%d", i)); err != nil {
			t.Fatalf("put via %d: %v", via, err)
		}
	}
	// Linearizable reads from every node observe every acknowledged write.
	for _, id := range c.ids {
		for i := 0; i < 60; i += 7 {
			v, found, err := c.read(ctx, id, fmt.Sprintf("key-%03d", i))
			if err != nil || !found || v != fmt.Sprintf("value-%d", i) {
				t.Fatalf("read via %d key %d: %q %v %v", id, i, v, found, err)
			}
		}
	}
	c.waitConverged(10 * time.Second)
	c.checkNoSplitBrain()
	if s := c.get(lead).Status(); len(s.Progress) != 2 || len(s.LogWindow) == 0 {
		t.Fatalf("leader status incomplete: %+v", s)
	}
}

func TestClusterLeaderFailover(t *testing.T) {
	c := newCluster(t, clusterOpts{size: 5, noSync: true})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	for round := 0; round < 3; round++ {
		lead := c.waitLeader(10 * time.Second)
		term := c.get(lead).Status().Term
		for i := 0; i < 20; i++ {
			if err := c.put(ctx, lead, fmt.Sprintf("r%d-%d", round, i), "v"); err != nil {
				t.Fatalf("round %d put: %v", round, err)
			}
		}
		c.kill(lead)
		var survivors []uint64
		for _, id := range c.ids {
			if id != lead {
				survivors = append(survivors, id)
			}
		}
		newLead := c.waitLeader(10*time.Second, survivors...)
		if newLead == lead {
			t.Fatalf("killed node %d still leader", lead)
		}
		if nt := c.get(newLead).Status().Term; nt <= term {
			t.Fatalf("new leader term %d not greater than %d", nt, term)
		}
		// Writes keep flowing without the old leader.
		if err := c.put(ctx, survivors[0], fmt.Sprintf("after-kill-%d", round), "ok"); err != nil {
			t.Fatalf("put after failover: %v", err)
		}
		c.start(lead)
	}
	c.waitConverged(20 * time.Second)
	for round := 0; round < 3; round++ {
		for _, id := range c.ids {
			v, found, err := c.read(ctx, id, fmt.Sprintf("after-kill-%d", round))
			if err != nil || !found || v != "ok" {
				t.Fatalf("node %d lost acknowledged write of round %d: %q %v %v", id, round, v, found, err)
			}
		}
	}
	c.checkNoSplitBrain()
}

func TestClusterPartitionNoSplitBrain(t *testing.T) {
	c := newCluster(t, clusterOpts{size: 5, noSync: true})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	lead := c.waitLeader(10 * time.Second)
	if err := c.put(ctx, lead, "before", "1"); err != nil {
		t.Fatal(err)
	}
	// Isolate the leader with one follower: a minority.
	var minority, majority []uint64
	minority = append(minority, lead)
	for _, id := range c.ids {
		if id == lead {
			continue
		}
		if len(minority) < 2 {
			minority = append(minority, id)
		} else {
			majority = append(majority, id)
		}
	}
	c.partition(minority, majority)

	// The minority must not commit anything.
	shortCtx, cancelShort := context.WithTimeout(ctx, 1500*time.Millisecond)
	err := c.put(shortCtx, lead, "minority-write", "lost")
	cancelShort()
	if err == nil {
		t.Fatal("minority partition committed a write")
	}
	// The majority elects a new leader and makes progress.
	newLead := c.waitLeader(10*time.Second, majority...)
	if err := c.put(ctx, majority[0], "majority-write", "kept"); err != nil {
		t.Fatalf("majority put: %v", err)
	}
	// CheckQuorum: the old leader steps down once it loses its quorum.
	deadline := time.Now().Add(5 * time.Second)
	for c.get(lead).Status().Role == "leader" {
		if time.Now().After(deadline) {
			t.Fatal("isolated leader did not step down")
		}
		time.Sleep(20 * time.Millisecond)
	}
	// Reads in the minority cannot be served linearizably.
	shortCtx, cancelShort = context.WithTimeout(ctx, 500*time.Millisecond)
	_, _, err = c.read(shortCtx, minority[1], "majority-write")
	cancelShort()
	if err == nil {
		t.Fatal("minority served a linearizable read during a partition")
	}

	c.heal()
	c.waitConverged(20 * time.Second)
	for _, id := range c.ids {
		v, found, err := c.read(ctx, id, "majority-write")
		if err != nil || !found || v != "kept" {
			t.Fatalf("node %d: majority write missing after heal: %q %v %v", id, v, found, err)
		}
		_, found, err = c.read(ctx, id, "minority-write")
		if err != nil {
			t.Fatal(err)
		}
		// The minority write was never acknowledged; it may only survive if a
		// later leader committed it, which is impossible here because the
		// minority never reached a quorum and the majority moved on.
		if found {
			t.Fatalf("node %d: uncommitted minority write resurfaced", id)
		}
	}
	_ = newLead
	c.checkNoSplitBrain()
}

func TestClusterSnapshotCatchUp(t *testing.T) {
	c := newCluster(t, clusterOpts{size: 3, snapshotEntries: 100, snapshotTrailing: 20, encrypted: true, noSync: true})
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	lead := c.waitLeader(10 * time.Second)
	var lagging uint64
	for _, id := range c.ids {
		if id != lead {
			lagging = id
			break
		}
	}
	c.kill(lagging)
	for i := 0; i < 600; i++ {
		if err := c.put(ctx, lead, fmt.Sprintf("snap-%04d", i%250), fmt.Sprintf("v%d", i)); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
	// The leader must have compacted past what the lagging node holds.
	deadline := time.Now().Add(10 * time.Second)
	for c.get(lead).Status().FirstIndex < 200 {
		if time.Now().After(deadline) {
			t.Fatalf("leader did not compact its log: %+v", c.get(lead).Status())
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.start(lagging)
	c.waitConverged(30 * time.Second)
	if s := c.get(lagging).Status(); s.SnapshotIndex == 0 {
		t.Fatalf("lagging node caught up without installing a snapshot: %+v", s)
	}
	v, found, err := c.read(ctx, lagging, "snap-0099")
	if err != nil || !found || v != "v599" {
		t.Fatalf("lagging node read: %q %v %v", v, found, err)
	}
	// Restart the whole cluster: everything must come back from disk.
	for _, id := range c.ids {
		c.kill(id)
	}
	for _, id := range c.ids {
		c.start(id)
	}
	c.waitLeader(10 * time.Second)
	c.waitConverged(30 * time.Second)
	if st := c.get(lagging).FSM().Stats(); st.Keys != 250 {
		t.Fatalf("keys after full restart = %d, want 250", st.Keys)
	}
	c.checkNoSplitBrain()
}

func TestProposeRejectsInvalidCommand(t *testing.T) {
	c := newCluster(t, clusterOpts{size: 3, noSync: true})
	lead := c.waitLeader(10 * time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var follower uint64
	for _, id := range c.ids {
		if id != lead {
			follower = id
		}
	}
	for _, via := range []uint64{lead, follower} {
		_, err := c.get(via).Propose(ctx, []byte{0xff, 0x01, 0x02})
		if !errors.Is(err, fsm.ErrInvalidCommand) {
			t.Fatalf("via %d: err = %v, want ErrInvalidCommand", via, err)
		}
	}
	// The cluster stays healthy and consistent afterwards.
	if err := c.put(ctx, follower, "k", "v"); err != nil {
		t.Fatal(err)
	}
	c.waitConverged(10 * time.Second)
}
