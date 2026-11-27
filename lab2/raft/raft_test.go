package raft

import (
	"fmt"
	"io"
	"math/rand"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"lab1/rpc"
)

type linkProxy struct {
	listener   net.Listener
	mu         sync.RWMutex
	target     string
	enabled    bool
	unreliable bool
	rpcCount   int64
	rng        *rand.Rand
}

func newLinkProxy(seed int64) (*linkProxy, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	lp := &linkProxy{
		listener: ln,
		enabled:  true,
		rng:      rand.New(rand.NewSource(seed)),
	}
	go lp.serve()
	return lp, nil
}

func (lp *linkProxy) address() string {
	return lp.listener.Addr().String()
}

func (lp *linkProxy) setTarget(addr string) {
	lp.mu.Lock()
	lp.target = addr
	lp.mu.Unlock()
}

func (lp *linkProxy) setEnabled(v bool) {
	lp.mu.Lock()
	lp.enabled = v
	lp.mu.Unlock()
}

func (lp *linkProxy) setUnreliable(v bool) {
	lp.mu.Lock()
	lp.unreliable = v
	lp.mu.Unlock()
}

func (lp *linkProxy) count() int64 {
	return atomic.LoadInt64(&lp.rpcCount)
}

func (lp *linkProxy) close() {
	_ = lp.listener.Close()
}

func (lp *linkProxy) serve() {
	for {
		src, err := lp.listener.Accept()
		if err != nil {
			return
		}
		go lp.handle(src)
	}
}

func (lp *linkProxy) handle(src net.Conn) {
	defer src.Close()

	lp.mu.Lock()
	target := lp.target
	enabled := lp.enabled
	unreliable := lp.unreliable
	var drop bool
	var delay time.Duration
	if unreliable && enabled {
		if lp.rng.Intn(10) < 2 {
			drop = true
		} else {
			delay = time.Duration(lp.rng.Intn(25)) * time.Millisecond
		}
	}
	lp.mu.Unlock()

	if !enabled || target == "" || drop {
		return
	}
	if delay > 0 {
		time.Sleep(delay)
	}

	atomic.AddInt64(&lp.rpcCount, 1)

	dst, err := net.DialTimeout("tcp", target, 250*time.Millisecond)
	if err != nil {
		return
	}
	defer dst.Close()

	done := make(chan struct{}, 2)
	go func() {
		_, _ = io.Copy(dst, src)
		if tcp, ok := dst.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
		done <- struct{}{}
	}()
	go func() {
		_, _ = io.Copy(src, dst)
		if tcp, ok := src.(*net.TCPConn); ok {
			_ = tcp.CloseWrite()
		}
		done <- struct{}{}
	}()
	<-done
	<-done
}

type testCluster struct {
	t         *testing.T
	n         int
	rafts     []*Raft
	connected []bool
	proxies   [][]*linkProxy
	applyChs  []chan ApplyMsg
	mu        sync.Mutex
	logs      []map[int]any
}

func makeCluster(t *testing.T, n int, unreliable bool) *testCluster {
	t.Helper()
	tc := &testCluster{
		t:         t,
		n:         n,
		rafts:     make([]*Raft, n),
		connected: make([]bool, n),
		proxies:   make([][]*linkProxy, n),
		applyChs:  make([]chan ApplyMsg, n),
		logs:      make([]map[int]any, n),
	}

	for i := 0; i < n; i++ {
		tc.connected[i] = true
		tc.proxies[i] = make([]*linkProxy, n)
		tc.applyChs[i] = make(chan ApplyMsg, 128)
		tc.logs[i] = make(map[int]any)

		peers := make([]*rpc.Client, n)
		for j := 0; j < n; j++ {
			if i == j {
				c, err := rpc.NewClient("127.0.0.1:0")
				if err != nil {
					t.Fatal(err)
				}
				c.Timeout = 250 * time.Millisecond
				peers[j] = c
				continue
			}
			lp, err := newLinkProxy(time.Now().UnixNano() + int64(i*100+j))
			if err != nil {
				t.Fatal(err)
			}
			lp.setUnreliable(unreliable)
			tc.proxies[i][j] = lp
			c, err := rpc.NewClient(lp.address())
			if err != nil {
				t.Fatal(err)
			}
			c.Timeout = 250 * time.Millisecond
			peers[j] = c
		}

		tc.rafts[i] = Make(peers, i, tc.applyChs[i])
		go tc.consumeApplies(i)
	}

	for j := 0; j < n; j++ {
		addr := tc.rafts[j].Address()
		for i := 0; i < n; i++ {
			if i != j {
				tc.proxies[i][j].setTarget(addr)
			}
		}
	}

	t.Cleanup(tc.cleanup)
	return tc
}

func (tc *testCluster) consumeApplies(peer int) {
	for msg := range tc.applyChs[peer] {
		tc.mu.Lock()
		for other := 0; other < tc.n; other++ {
			if prev, ok := tc.logs[other][msg.Index]; ok && !reflect.DeepEqual(prev, msg.Command) {
				tc.mu.Unlock()
				tc.t.Errorf("apply mismatch at index %d: peer %d got %v (%T), peer %d had %v (%T)",
					msg.Index, peer, msg.Command, msg.Command, other, prev, prev)
				return
			}
		}
		tc.logs[peer][msg.Index] = msg.Command
		tc.mu.Unlock()
	}
}

func (tc *testCluster) cleanup() {
	for i := 0; i < tc.n; i++ {
		if tc.rafts[i] != nil {
			tc.rafts[i].Kill()
		}
		for j := 0; j < tc.n; j++ {
			if tc.proxies[i][j] != nil {
				tc.proxies[i][j].close()
			}
		}
		close(tc.applyChs[i])
	}
}

func (tc *testCluster) disconnect(peer int) {
	tc.mu.Lock()
	tc.connected[peer] = false
	tc.mu.Unlock()
	for i := 0; i < tc.n; i++ {
		if tc.proxies[peer][i] != nil {
			tc.proxies[peer][i].setEnabled(false)
		}
		if tc.proxies[i][peer] != nil {
			tc.proxies[i][peer].setEnabled(false)
		}
	}
}

func (tc *testCluster) connect(peer int) {
	tc.mu.Lock()
	tc.connected[peer] = true
	connCopy := make([]bool, tc.n)
	copy(connCopy, tc.connected)
	tc.mu.Unlock()

	for i := 0; i < tc.n; i++ {
		if i == peer {
			continue
		}
		enabled := connCopy[i]
		if tc.proxies[peer][i] != nil {
			tc.proxies[peer][i].setEnabled(enabled)
		}
		if tc.proxies[i][peer] != nil {
			tc.proxies[i][peer].setEnabled(enabled)
		}
	}
}

func (tc *testCluster) checkOneLeader() int {
	for iters := 0; iters < 20; iters++ {
		time.Sleep(200 * time.Millisecond)
		leaders := make(map[int][]int)
		for i := 0; i < tc.n; i++ {
			tc.mu.Lock()
			up := tc.connected[i]
			tc.mu.Unlock()
			if up {
				term, isLeader := tc.rafts[i].GetState()
				if isLeader {
					leaders[term] = append(leaders[term], i)
				}
			}
		}
		lastTerm := -1
		for term, ls := range leaders {
			if len(ls) > 1 {
				tc.t.Fatalf("term %d has multiple leaders: %v", term, ls)
			}
			if term > lastTerm {
				lastTerm = term
			}
		}
		if lastTerm != -1 {
			return leaders[lastTerm][0]
		}
	}
	tc.t.Fatalf("expected one leader, got none")
	return -1
}

func (tc *testCluster) checkNoLeader() {
	for i := 0; i < tc.n; i++ {
		tc.mu.Lock()
		up := tc.connected[i]
		tc.mu.Unlock()
		if up {
			_, isLeader := tc.rafts[i].GetState()
			if isLeader {
				tc.t.Fatalf("expected no leader, but peer %d is leader", i)
			}
		}
	}
}

func (tc *testCluster) checkTerms() int {
	term := -1
	for i := 0; i < tc.n; i++ {
		tc.mu.Lock()
		up := tc.connected[i]
		tc.mu.Unlock()
		if up {
			cur, _ := tc.rafts[i].GetState()
			if term == -1 {
				term = cur
			} else if cur != term {
				tc.t.Fatalf("servers disagree on term: %d vs %d", term, cur)
			}
		}
	}
	return term
}

func (tc *testCluster) rpcTotal() int64 {
	var total int64
	for i := 0; i < tc.n; i++ {
		for j := 0; j < tc.n; j++ {
			if tc.proxies[i][j] != nil {
				total += tc.proxies[i][j].count()
			}
		}
	}
	return total
}

func (tc *testCluster) nCommitted(index int) (int, any) {
	tc.mu.Lock()
	defer tc.mu.Unlock()
	count := 0
	var cmd any
	for i := 0; i < tc.n; i++ {
		if c, ok := tc.logs[i][index]; ok {
			if count > 0 && !reflect.DeepEqual(c, cmd) {
				tc.t.Fatalf("committed values differ at index %d: %v vs %v", index, cmd, c)
			}
			cmd = c
			count++
		}
	}
	return count, cmd
}

func (tc *testCluster) one(cmd any, expectedServers int) int {
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		index := -1
		for i := 0; i < tc.n; i++ {
			tc.mu.Lock()
			up := tc.connected[i]
			tc.mu.Unlock()
			if !up {
				continue
			}
			idx, _, ok := tc.rafts[i].Start(cmd)
			if ok {
				index = idx
				break
			}
		}
		if index != -1 {
			waitDeadline := time.Now().Add(2 * time.Second)
			for time.Now().Before(waitDeadline) {
				nd, gotCmd := tc.nCommitted(index)
				if nd > 0 && nd >= expectedServers && reflect.DeepEqual(gotCmd, cmd) {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
	tc.t.Fatalf("one(%v) failed to reach agreement", cmd)
	return -1
}

// --- Checkpoint 3A Tests ---

func TestInitialElection3A(t *testing.T) {
	tc := makeCluster(t, 3, false)
	tc.checkOneLeader()
	time.Sleep(50 * time.Millisecond)
	term1 := tc.checkTerms()
	if term1 < 1 {
		t.Fatalf("term is %d, want >= 1", term1)
	}
	time.Sleep(1500 * time.Millisecond)
	term2 := tc.checkTerms()
	if term1 != term2 {
		t.Fatalf("term changed during stable operation: %d -> %d", term1, term2)
	}
	tc.checkOneLeader()
}

func TestReElection3A(t *testing.T) {
	tc := makeCluster(t, 3, false)
	leader1 := tc.checkOneLeader()

	tc.disconnect(leader1)
	leader2 := tc.checkOneLeader()
	if leader2 == leader1 {
		t.Fatalf("disconnected peer remained leader")
	}

	tc.connect(leader1)
	leader3 := tc.checkOneLeader()

	// Disconnect two out of three -> no majority, no leader.
	tc.disconnect(leader3)
	tc.disconnect((leader3 + 1) % 3)
	time.Sleep(700 * time.Millisecond)
	tc.checkNoLeader()

	// Reconnect one -> majority restored, leader elected.
	tc.connect((leader3 + 1) % 3)
	tc.checkOneLeader()
}

func TestHeartbeatRate3A(t *testing.T) {
	tc := makeCluster(t, 3, false)
	tc.checkOneLeader()
	start := tc.rpcTotal()
	time.Sleep(1 * time.Second)
	diff := tc.rpcTotal() - start
	// With 2 followers and <=10 heartbeats/sec each, total should be <= 25 (allowing minor jitter).
	if diff > 25 {
		t.Fatalf("too many heartbeat RPCs in 1 second: %d (must be <= 10/sec per peer)", diff)
	}
}

// --- Final Milestone 3B Tests ---

func TestBasicAgree3B(t *testing.T) {
	tc := makeCluster(t, 3, false)
	for index := 1; index <= 4; index++ {
		if nd, _ := tc.nCommitted(index); nd > 0 {
			t.Fatalf("some peer committed index %d before Start", index)
		}
		gotIdx := tc.one(index*100, 3)
		if gotIdx != index {
			t.Fatalf("got index %d, want %d", gotIdx, index)
		}
	}
}

func TestNonIntCommands3B(t *testing.T) {
	tc := makeCluster(t, 3, false)
	for i := 1; i <= 3; i++ {
		cmd := fmt.Sprintf("cmd-%d", i)
		gotIdx := tc.one(cmd, 3)
		if gotIdx != i {
			t.Fatalf("got index %d, want %d", gotIdx, i)
		}
	}
}

func TestFailAgree3B(t *testing.T) {
	tc := makeCluster(t, 3, false)
	tc.one(101, 3)

	leader := tc.checkOneLeader()
	tc.disconnect((leader + 1) % 3)

	tc.one(102, 2)
	tc.one(103, 2)
	time.Sleep(200 * time.Millisecond)
	tc.one(104, 2)

	tc.connect((leader + 1) % 3)
	tc.one(105, 3)
}

func TestFailNoAgree3B(t *testing.T) {
	tc := makeCluster(t, 5, false)
	tc.one(10, 5)

	leader := tc.checkOneLeader()
	tc.disconnect((leader + 1) % 5)
	tc.disconnect((leader + 2) % 5)
	tc.disconnect((leader + 3) % 5)

	index, _, ok := tc.rafts[leader].Start(20)
	if !ok {
		t.Fatalf("leader rejected Start")
	}
	if index != 2 {
		t.Fatalf("expected index 2, got %d", index)
	}

	time.Sleep(600 * time.Millisecond)
	if nd, _ := tc.nCommitted(index); nd > 0 {
		t.Fatalf("committed entry %d without a majority", index)
	}

	tc.connect((leader + 1) % 5)
	tc.connect((leader + 2) % 5)
	tc.connect((leader + 3) % 5)

	tc.one(30, 5)
}

func TestRejoin3B(t *testing.T) {
	tc := makeCluster(t, 3, false)
	tc.one(101, 3)

	leader1 := tc.checkOneLeader()
	tc.disconnect(leader1)

	// Old leader receives uncommitted entries while isolated.
	tc.rafts[leader1].Start(102)
	tc.rafts[leader1].Start(103)
	tc.rafts[leader1].Start(104)

	// Remaining majority commits entry at index 2.
	tc.one(105, 2)

	leader2 := tc.checkOneLeader()
	tc.disconnect(leader2)
	tc.connect(leader1)

	tc.one(106, 2)

	tc.connect(leader2)
	tc.one(107, 3)
}

func TestConcurrentStarts3B(t *testing.T) {
	tc := makeCluster(t, 3, false)
	leader := tc.checkOneLeader()

	var wg sync.WaitGroup
	indices := make(chan int, 5)
	for i := 0; i < 5; i++ {
		wg.Add(1)
		go func(val int) {
			defer wg.Done()
			idx, _, ok := tc.rafts[leader].Start(100 + val)
			if ok {
				indices <- idx
			}
		}(i)
	}
	wg.Wait()
	close(indices)

	for idx := range indices {
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			if nd, _ := tc.nCommitted(idx); nd == 3 {
				break
			}
			time.Sleep(20 * time.Millisecond)
		}
		if nd, _ := tc.nCommitted(idx); nd != 3 {
			t.Fatalf("concurrent entry %d committed on %d/3 servers", idx, nd)
		}
	}
}

func TestUnreliableAgree3B(t *testing.T) {
	tc := makeCluster(t, 5, true)
	for i := 1; i <= 5; i++ {
		tc.one(i*10, 5)
	}
}

func TestCount3B(t *testing.T) {
	tc := makeCluster(t, 3, false)
	tc.checkOneLeader()

	start := tc.rpcTotal()
	tc.one(100, 3)
	tc.one(200, 3)
	tc.one(300, 3)
	diff := tc.rpcTotal() - start

	if diff > 60 {
		t.Fatalf("too many RPCs (%d) for 3 simple agreements", diff)
	}
}