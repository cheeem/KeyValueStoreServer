package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

type Node struct {
	ID              string `json:"id"`
	AdminAddr       string `json:"admin_addr"`
	NginxAddr       string `json:"nginx_addr"`
	ReplicationAddr string `json:"replication_addr"`
	ReplicationPort uint16 `json:"replication_port"`
}

type Cluster struct {
	Nodes []Node `json:"nodes"`
}

type Config struct {
	Shards                 int    `json:"shards"`
	PollIntervalMS         int    `json:"poll_interval_ms"`
	HTTPTimeoutMS          int    `json:"http_timeout_ms"`
	FailureThreshold       int    `json:"failure_threshold"`
	RecoveryThreshold      int    `json:"recovery_threshold"`
	NginxDir               string `json:"nginx_dir"`
	NginxBinary            string `json:"nginx_binary"`
	StateFile              string `json:"state_file"`
	ReloadGraceMS          int    `json:"reload_grace_ms"`
	MaxPrimarySkew         int    `json:"max_primary_skew"`
	MaxReplicaSkew         int    `json:"max_replica_skew"`
	MaxMovesPerCycle       int    `json:"max_moves_per_cycle"`
	RebalanceCooldownSec   int    `json:"rebalance_cooldown_sec"`
	ReplaceReplicaAfterSec int    `json:"replace_replica_after_sec"`
	ReadyLagBytes          int64  `json:"ready_lag_bytes"`
	RequireSyncedFailover  bool   `json:"require_synced_failover"`
}

type Shard struct {
	Primary string `json:"primary"`
	Replica string `json:"replica"`
}

type Placement struct {
	Generation uint32  `json:"generation"`
	Shards     []Shard `json:"shards"`
}

type Runtime struct {
	Up        bool
	Healthy   bool
	Successes int
	Failures  int
	DownSince time.Time
	Gen       uint32
	Lag       map[int]int64
}

type Coordinator struct {
	cfg         Config
	nodes       []Node
	byID        map[string]Node
	placement   Placement
	hasPlace    bool
	published   *Placement
	rt          map[string]*Runtime
	ready       map[int]bool
	lastBalance time.Time
	client      *http.Client
}

func readJSON(path string, v interface{}) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	return dec.Decode(v)
}

func loadConfig(path string) (Config, error) {
	var c Config
	if err := readJSON(path, &c); err != nil {
		return c, fmt.Errorf("%s: %w", path, err)
	}
	checks := []struct {
		ok   bool
		name string
	}{
		{c.Shards == 100, "shards (must be 100, matching shards.conf)"},
		{c.PollIntervalMS > 0, "poll_interval_ms"},
		{c.HTTPTimeoutMS > 0, "http_timeout_ms"},
		{c.FailureThreshold > 0, "failure_threshold"},
		{c.RecoveryThreshold > 0, "recovery_threshold"},
		{c.NginxDir != "", "nginx_dir"},
		{c.NginxBinary != "", "nginx_binary"},
		{c.StateFile != "", "state_file"},
		{c.ReloadGraceMS >= 0, "reload_grace_ms"},
		{c.MaxPrimarySkew >= 1, "max_primary_skew"},
		{c.MaxReplicaSkew >= 1, "max_replica_skew"},
		{c.MaxMovesPerCycle >= 1, "max_moves_per_cycle"},
		{c.RebalanceCooldownSec >= 0, "rebalance_cooldown_sec"},
		{c.ReplaceReplicaAfterSec >= 0, "replace_replica_after_sec (0 = never)"},
		{c.ReadyLagBytes >= 0, "ready_lag_bytes"},
	}
	for _, k := range checks {
		if !k.ok {
			return c, fmt.Errorf("%s: invalid or missing %s", path, k.name)
		}
	}
	var err error
	if c.NginxDir, err = filepath.Abs(c.NginxDir); err != nil {
		return c, err
	}
	if c.StateFile, err = filepath.Abs(c.StateFile); err != nil {
		return c, err
	}
	return c, nil
}

func loadCluster(path string) ([]Node, error) {
	var cl Cluster
	if err := readJSON(path, &cl); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if len(cl.Nodes) < 1 {
		return nil, errors.New("cluster.json: at least one node required")
	}
	seen := map[string]bool{}
	for _, n := range cl.Nodes {
		if n.ID == "" || seen[n.ID] {
			return nil, fmt.Errorf("empty or duplicate node id %q", n.ID)
		}
		seen[n.ID] = true
		for _, r := range n.ID {
			if !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_') {
				return nil, fmt.Errorf("invalid node id %q", n.ID)
			}
		}
		if _, _, err := net.SplitHostPort(n.AdminAddr); err != nil {
			return nil, fmt.Errorf("%s: admin_addr: %w", n.ID, err)
		}
		if _, _, err := net.SplitHostPort(n.NginxAddr); err != nil {
			return nil, fmt.Errorf("%s: nginx_addr: %w", n.ID, err)
		}
		if ip := net.ParseIP(n.ReplicationAddr); ip == nil || ip.To4() == nil {
			return nil, fmt.Errorf("%s: replication_addr must be IPv4", n.ID)
		}
		if n.ReplicationPort == 0 {
			return nil, fmt.Errorf("%s: replication_port", n.ID)
		}
	}
	return cl.Nodes, nil
}

func writeAtomic(path string, data []byte) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (co *Coordinator) validatePlacement(p Placement) error {
	if len(p.Shards) != co.cfg.Shards {
		return errors.New("placement shard count differs from config")
	}
	for i, s := range p.Shards {
		if _, ok := co.byID[s.Primary]; !ok {
			return fmt.Errorf("shard %d: unknown primary %q (node removed from cluster.json?)", i, s.Primary)
		}
		if s.Replica != "" {
			if _, ok := co.byID[s.Replica]; !ok {
				return fmt.Errorf("shard %d: unknown replica %q", i, s.Replica)
			}
			if s.Replica == s.Primary {
				return fmt.Errorf("shard %d: primary equals replica", i)
			}
		}
	}
	return nil
}

func newCoordinator(cfg Config, nodes []Node) (*Coordinator, error) {
	co := &Coordinator{
		cfg:    cfg,
		nodes:  nodes,
		byID:   map[string]Node{},
		rt:     map[string]*Runtime{},
		ready:  map[int]bool{},
		client: &http.Client{Timeout: time.Duration(cfg.HTTPTimeoutMS) * time.Millisecond},
	}
	for _, n := range nodes {
		co.byID[n.ID] = n
		co.rt[n.ID] = &Runtime{}
	}
	var p Placement
	err := readJSON(cfg.StateFile, &p)
	if err == nil {
		if p.Generation == 0 {
			return nil, errors.New("state file: invalid generation")
		}
		if err := co.validatePlacement(p); err != nil {
			return nil, err
		}
		co.placement, co.hasPlace = p, true
	} else if !os.IsNotExist(err) {
		return nil, fmt.Errorf("state file: %w", err)
	}
	return co, nil
}

func (co *Coordinator) pollNode(n Node) (bool, uint32, map[int]int64) {
	resp, err := co.client.Get("http://" + n.AdminAddr + "/__admin/status")
	if err != nil {
		return false, 0, nil
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return false, 0, nil
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<16))
	lag := map[int]int64{}
	var gen uint32
	for _, line := range strings.Split(string(body), "\n") {
		f := strings.Fields(line)
		switch {
		case len(f) == 1 && strings.HasPrefix(f[0], "gen="):
			v, _ := strconv.ParseUint(f[0][4:], 10, 32)
			gen = uint32(v)
		case len(f) == 2:
			i, e1 := strconv.Atoi(f[0])
			l, e2 := strconv.ParseInt(f[1], 10, 64)
			if e1 == nil && e2 == nil {
				lag[i] = l
			}
		}
	}
	return true, gen, lag
}

func (co *Coordinator) pollAll(initial bool) bool {
	type result struct {
		up  bool
		gen uint32
		lag map[int]int64
	}
	res := make([]result, len(co.nodes))
	var wg sync.WaitGroup
	for i, n := range co.nodes {
		wg.Add(1)
		go func(i int, n Node) {
			defer wg.Done()
			up, gen, lag := co.pollNode(n)
			res[i] = result{up, gen, lag}
		}(i, n)
	}
	wg.Wait()

	changed := false
	for i, n := range co.nodes {
		r, x := co.rt[n.ID], res[i]
		was := r.Healthy
		r.Up = x.up
		if x.up {
			r.Gen, r.Lag = x.gen, x.lag
			r.Successes++
			r.Failures = 0
			if initial || r.Successes >= co.cfg.RecoveryThreshold {
				r.Healthy = true
			}
		} else {
			r.Lag = nil
			r.Failures++
			r.Successes = 0
			if initial || r.Failures >= co.cfg.FailureThreshold {
				r.Healthy = false
			}
		}
		if !r.Healthy && (was || initial) {
			r.DownSince = time.Now()
		}
		if was != r.Healthy {
			changed = true
			fmt.Printf("node=%s healthy=%t\n", n.ID, r.Healthy)
		}
	}
	return changed
}

func (co *Coordinator) healthyIDs() []string {
	var ids []string
	for _, n := range co.nodes {
		if co.rt[n.ID].Healthy {
			ids = append(ids, n.ID)
		}
	}
	return ids
}

func (co *Coordinator) updateReady() {
	for i, s := range co.placement.Shards {
		if s.Replica == "" {
			co.ready[i] = false
			continue
		}
		p := co.rt[s.Primary]
		if !p.Up {
			continue
		}
		lag, ok := p.Lag[i]
		co.ready[i] = ok && lag >= 0 && lag <= co.cfg.ReadyLagBytes
	}
}

func (co *Coordinator) counts() (prim, repl map[string]int) {
	prim, repl = map[string]int{}, map[string]int{}
	for _, id := range co.healthyIDs() {
		prim[id], repl[id] = 0, 0
	}
	for _, s := range co.placement.Shards {
		if _, ok := prim[s.Primary]; ok {
			prim[s.Primary]++
		}
		if _, ok := repl[s.Replica]; ok {
			repl[s.Replica]++
		}
	}
	return
}

func (co *Coordinator) extremes(m map[string]int) (maxID, minID string) {
	for _, n := range co.nodes {
		c, ok := m[n.ID]
		if !ok {
			continue
		}
		if maxID == "" {
			maxID, minID = n.ID, n.ID
			continue
		}
		if c > m[maxID] {
			maxID = n.ID
		}
		if c < m[minID] {
			minID = n.ID
		}
	}
	return
}

func (co *Coordinator) failover() bool {
	changed := false
	for i := range co.placement.Shards {
		s := &co.placement.Shards[i]
		if s.Replica == "" || co.rt[s.Primary].Healthy || !co.rt[s.Replica].Healthy {
			continue
		}
		if !co.ready[i] {
			if co.cfg.RequireSyncedFailover {
				fmt.Printf("shard=%d primary down, replica not synced: waiting\n", i)
				continue
			}
			fmt.Printf("WARNING shard=%d promoting a replica that was not caught up\n", i)
		}
		s.Primary, s.Replica = s.Replica, s.Primary
		co.ready[i] = false
		changed = true
		fmt.Printf("failover shard=%d primary=%s replica=%s\n", i, s.Primary, s.Replica)
	}
	return changed
}

func (co *Coordinator) replaceReplicas() bool {
	if co.cfg.ReplaceReplicaAfterSec == 0 {
		return false
	}
	after := time.Duration(co.cfg.ReplaceReplicaAfterSec) * time.Second
	changed := false
	for i := range co.placement.Shards {
		s := &co.placement.Shards[i]
		if s.Replica == "" || !co.rt[s.Primary].Healthy {
			continue
		}
		r := co.rt[s.Replica]
		if r.Healthy || time.Since(r.DownSince) < after {
			continue
		}
		// TODO: consider a multi-replica system that has book-keeping of offsets to
		// avoid re-building of replicas after dropping. 
		// Same with old primaries on recovered nodes. Full copies get more 
		// expensive the longer the server runs.
		fmt.Printf("shard=%d replica %s down too long, dropping it\n", i, s.Replica)
		s.Replica = ""
		co.ready[i] = false
		changed = true
	}
	return changed
}

func (co *Coordinator) assignReplicas() bool {
	changed := false
	for i := range co.placement.Shards {
		s := &co.placement.Shards[i]
		if s.Replica != "" || !co.rt[s.Primary].Healthy {
			continue
		}
		_, repl := co.counts()
		best := ""
		for _, n := range co.nodes {
			c, ok := repl[n.ID]
			if !ok || n.ID == s.Primary {
				continue
			}
			if best == "" || c < repl[best] {
				best = n.ID
			}
		}
		if best == "" {
			continue
		}
		s.Replica = best
		co.ready[i] = false
		changed = true
		fmt.Printf("assign replica shard=%d replica=%s (full copy)\n", i, best)
	}
	return changed
}

func (co *Coordinator) balanceOnce() bool {
	prim, repl := co.counts()
	maxP, minP := co.extremes(prim)
	if maxP == "" {
		return false
	}
	if prim[maxP]-prim[minP] > co.cfg.MaxPrimarySkew {
		for i := range co.placement.Shards {
			s := &co.placement.Shards[i]
			n, ok := prim[s.Replica]
			if s.Primary == maxP && ok && n+1 < prim[maxP] && co.ready[i] {
				fmt.Printf("balance flip shard=%d %s <-> %s\n", i, s.Primary, s.Replica)
				s.Primary, s.Replica = s.Replica, s.Primary
				co.ready[i] = false
				return true
			}
		}
	}
	maxR, minR := co.extremes(repl)
	if maxR != "" && maxR != minR && repl[maxR]-repl[minR] > co.cfg.MaxReplicaSkew {
		for i := range co.placement.Shards {
			s := &co.placement.Shards[i]
			if s.Replica == maxR && s.Primary != minR && co.rt[s.Primary].Healthy {
				fmt.Printf("balance replica shard=%d %s -> %s (full copy)\n", i, s.Replica, minR)
				s.Replica = minR
				co.ready[i] = false
				return true
			}
		}
	}
	return false
}

func (co *Coordinator) balance() bool {
	if time.Since(co.lastBalance) < time.Duration(co.cfg.RebalanceCooldownSec)*time.Second {
		return false
	}
	moves := 0
	for moves < co.cfg.MaxMovesPerCycle && co.balanceOnce() {
		moves++
	}
	if moves > 0 {
		co.lastBalance = time.Now()
	}
	return moves > 0
}

func encodeMapping(gen uint32, id string, p Placement, byID map[string]Node) ([]byte, error) {
	var primaries []uint16
	type rep struct {
		shard, port uint16
		addr        []byte
	}
	var reps []rep
	for i, s := range p.Shards {
		if s.Primary == id {
			primaries = append(primaries, uint16(i))
		}
		if s.Replica == id {
			src := byID[s.Primary]
			ip := net.ParseIP(src.ReplicationAddr).To4()
			if ip == nil {
				return nil, fmt.Errorf("bad replication addr for %s", src.ID)
			}
			reps = append(reps, rep{uint16(i), src.ReplicationPort, ip})
		}
	}
	var b bytes.Buffer
	put16 := func(v uint16) { _ = binary.Write(&b, binary.LittleEndian, v) }
	_ = binary.Write(&b, binary.LittleEndian, gen)
	put16(uint16(len(primaries)))
	put16(uint16(len(reps)))
	for _, s := range primaries {
		put16(s)
	}
	for _, r := range reps {
		put16(r.shard)
		put16(r.port)
		b.WriteByte(4)
		b.Write(r.addr)
	}
	return b.Bytes(), nil
}

func (co *Coordinator) sendTo(ctx context.Context, ids map[string]bool) {
	for _, n := range co.nodes {
		if !ids[n.ID] || !co.rt[n.ID].Up {
			continue
		}
		body, err := encodeMapping(co.placement.Generation, n.ID, co.placement, co.byID)
		if err != nil {
			fmt.Printf("encode %s: %v\n", n.ID, err)
			continue
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+n.AdminAddr+"/__admin/map", bytes.NewReader(body))
		if err != nil {
			continue
		}
		resp, err := co.client.Do(req)
		if err != nil {
			fmt.Printf("map %s: %v\n", n.ID, err)
			continue
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			fmt.Printf("map %s: HTTP %d\n", n.ID, resp.StatusCode)
		}
	}
}

func (co *Coordinator) renderNginx() map[string][]byte {
	var mapping, upstreams, locations strings.Builder
	fmt.Fprintln(&mapping, "map $shard_idx $node {")
	fmt.Fprintf(&mapping, "    default %s;\n", co.placement.Shards[0].Primary)
	for i, s := range co.placement.Shards {
		fmt.Fprintf(&mapping, "    %d %s;\n", i, s.Primary)
	}
	fmt.Fprintln(&mapping, "}")

	nodes := append([]Node(nil), co.nodes...)
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	for _, n := range nodes {
		fmt.Fprintf(&upstreams, "upstream %s {\n    server %s;\n    keepalive 256;\n}\n\n", n.ID, n.NginxAddr)
		fmt.Fprintf(&locations, "location /_node/%s/ {\n    internal;\n    proxy_http_version 1.1;\n    proxy_set_header Connection \"\";\n    proxy_set_header Host $host;\n    proxy_set_header X-Shard $shard_idx;\n    proxy_buffering off;\n    proxy_pass http://%s/;\n}\n\n", n.ID, n.ID)
	}
	return map[string][]byte{
		"map.conf":            []byte(mapping.String()),
		"node_upstreams.conf": []byte(upstreams.String()),
		"node_locations.conf": []byte(locations.String()),
	}
}

func (co *Coordinator) nginxRun(ctx context.Context, extra ...string) ([]byte, error) {
	conf := filepath.Join(co.cfg.NginxDir, "nginx.conf")
	args := append([]string{"-p", co.cfg.NginxDir, "-c", conf}, extra...)
	return exec.CommandContext(ctx, co.cfg.NginxBinary, args...).CombinedOutput()
}

func (co *Coordinator) nginxRunning() bool {
	data, err := os.ReadFile(filepath.Join(co.cfg.NginxDir, "nginx.pid"))
	if err != nil {
		return false
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	return err == nil && syscall.Kill(pid, 0) == nil
}

func (co *Coordinator) publishNginx(ctx context.Context) error {
	files := co.renderNginx()
	old := map[string][]byte{}
	var changed []string
	for name, content := range files {
		cur, err := os.ReadFile(filepath.Join(co.cfg.NginxDir, name))
		if err == nil {
			old[name] = cur
			if bytes.Equal(cur, content) {
				continue
			}
		} else if !os.IsNotExist(err) {
			return err
		}
		changed = append(changed, name)
	}
	running := co.nginxRunning()
	if len(changed) == 0 && running {
		return nil
	}

	rollback := func() {
		for _, name := range changed {
			path := filepath.Join(co.cfg.NginxDir, name)
			if o, ok := old[name]; ok {
				_ = writeAtomic(path, o)
			} else {
				_ = os.Remove(path)
			}
		}
	}
	for _, name := range changed {
		if err := writeAtomic(filepath.Join(co.cfg.NginxDir, name), files[name]); err != nil {
			rollback()
			return err
		}
	}
	if out, err := co.nginxRun(ctx, "-t"); err != nil {
		rollback()
		return fmt.Errorf("nginx -t: %w: %s", err, out)
	}
	if running {
		out, err := co.nginxRun(ctx, "-s", "reload")
		if err == nil {
			return nil
		}
		fmt.Printf("reload failed (%v: %s), trying a fresh start\n", err, out)
	}
	if out, err := co.nginxRun(ctx); err != nil {
		rollback()
		return fmt.Errorf("nginx start: %w: %s", err, out)
	}
	return nil
}

func (co *Coordinator) publish(ctx context.Context) error {
	if err := co.validatePlacement(co.placement); err != nil {
		return err
	}
	data, err := json.MarshalIndent(co.placement, "", "  ")
	if err != nil {
		return err
	}
	if err := writeAtomic(co.cfg.StateFile, data); err != nil {
		return fmt.Errorf("persist placement: %w", err)
	}

	first := map[string]bool{}
	for i, s := range co.placement.Shards {
		if co.published == nil || co.published.Shards[i].Primary != s.Primary {
			first[s.Primary] = true
		}
	}
	co.sendTo(ctx, first)

	if err := co.publishNginx(ctx); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(time.Duration(co.cfg.ReloadGraceMS) * time.Millisecond):
	}

	all := map[string]bool{}
	for _, n := range co.nodes {
		all[n.ID] = true
	}
	co.sendTo(ctx, all)

	cp := Placement{Generation: co.placement.Generation, Shards: append([]Shard(nil), co.placement.Shards...)}
	co.published = &cp
	fmt.Printf("published generation=%d\n", cp.Generation)
	return nil
}

func (co *Coordinator) syncLaggards(ctx context.Context) {
	ids := map[string]bool{}
	for _, n := range co.nodes {
		r := co.rt[n.ID]
		if r.Up && r.Gen != co.placement.Generation {
			ids[n.ID] = true
		}
	}
	if len(ids) > 0 {
		co.sendTo(ctx, ids)
	}
}

func (co *Coordinator) step(ctx context.Context, poll bool, dirty *bool) error {
	if poll && co.pollAll(false) {
		*dirty = true
	}
	co.updateReady()

	changed := co.failover()
	if co.replaceReplicas() {
		changed = true
	}
	if co.assignReplicas() {
		changed = true
	}
	if co.balance() {
		changed = true
	}
	if changed {
		if co.placement.Generation == ^uint32(0) {
			return errors.New("generation exhausted")
		}
		co.placement.Generation++
		*dirty = true
	}

	if *dirty || co.published == nil {
		if err := co.publish(ctx); err != nil {
			fmt.Printf("publish error: %v\n", err)
		} else {
			*dirty = false
		}
		return nil
	}
	co.syncLaggards(ctx)
	return nil
}

func (co *Coordinator) run(ctx context.Context) error {
	tick := time.Duration(co.cfg.PollIntervalMS) * time.Millisecond
	for {
		co.pollAll(true)
		if len(co.healthyIDs()) > 0 {
			break
		}
		fmt.Println("waiting for a healthy node")
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(tick):
		}
	}

	if !co.hasPlace {
		ids := co.healthyIDs()
		p := Placement{Generation: 1, Shards: make([]Shard, co.cfg.Shards)}
		for i := range p.Shards {
			p.Shards[i].Primary = ids[i%len(ids)]
		}
		co.placement, co.hasPlace = p, true
		fmt.Printf("initial placement over %v\n", ids)
	}
	for _, r := range co.rt {
		if r.Up && r.Gen >= co.placement.Generation {
			co.placement.Generation = r.Gen + 1
		}
	}

	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	dirty, poll := true, false
	for {
		if err := co.step(ctx, poll, &dirty); err != nil {
			return err
		}
		poll = true
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// TODO: split this up into multiple files for readability
func main() {
	clusterPath := flag.String("cluster", "./cluster.json", "nodes")
	configPath := flag.String("config", "./config.json", "settings")
	flag.Parse()

	cfg, err := loadConfig(*configPath)
	if err == nil {
		var nodes []Node
		if nodes, err = loadCluster(*clusterPath); err == nil {
			var co *Coordinator
			if co, err = newCoordinator(cfg, nodes); err == nil {
				ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
				defer stop()
				err = co.run(ctx)
			}
		}
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
