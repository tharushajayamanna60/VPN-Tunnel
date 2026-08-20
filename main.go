package main

import (
	"bufio"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"net"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fyne.io/fyne/v2"
	"fyne.io/fyne/v2/app"
	"fyne.io/fyne/v2/canvas"
	"fyne.io/fyne/v2/container"
	"fyne.io/fyne/v2/theme"
	"fyne.io/fyne/v2/widget"
)

const protocolVersion = 1

type Frame struct {
	Version int        `json:"v"`
	Type    string     `json:"type"` // hello, welcome, ping, pong, topology, data
	From    string     `json:"from,omitempty"`
	To      string     `json:"to,omitempty"`
	Origin  string     `json:"origin,omitempty"`
	Target  string     `json:"target,omitempty"`
	Path    []string   `json:"path,omitempty"`
	Payload string     `json:"payload,omitempty"`
	Time    int64      `json:"time,omitempty"`
	Node    *NodeInfo  `json:"node,omitempty"`
	Nodes   []NodeInfo `json:"nodes,omitempty"`
	Edges   []EdgeInfo `json:"edges,omitempty"`
}

type EdgeInfo struct {
	A       string `json:"a"`
	B       string `json:"b"`
	Latency int64  `json:"latency"`
}

type NodeInfo struct {
	ID       string `json:"id"`
	Hostname string `json:"hostname"`
	IP       string `json:"ip"`
	Port     int    `json:"port"`
}

type Peer struct {
	Node        NodeInfo
	Conn        net.Conn
	Reader      *bufio.Reader
	Latency     atomic.Int64
	TxBytes     atomic.Uint64
	RxBytes     atomic.Uint64
	TxPackets   atomic.Uint64
	RxPackets   atomic.Uint64
	ConnectedAt time.Time
	Direct      bool
	WriteMu     sync.Mutex
}

type AppState struct {
	mu       sync.RWMutex
	self     NodeInfo
	port     int
	publicIP string
	listener net.Listener
	online   bool

	peers  map[string]*Peer
	known  map[string]NodeInfo
	edges  map[string]map[string]int64
	routes map[string][]string

	refresh chan struct{}
	stop    chan struct{}
}

func newState(port int) *AppState {
	host, _ := os.Hostname()
	ip := firstIP()
	self := NodeInfo{
		ID:       host + "-" + strings.ReplaceAll(ip, ".", "-"),
		Hostname: host,
		IP:       ip,
		Port:     port,
	}
	return &AppState{
		self:    self,
		port:    port,
		peers:   map[string]*Peer{},
		known:   map[string]NodeInfo{self.ID: self},
		edges:   map[string]map[string]int64{self.ID: {}},
		routes:  map[string][]string{self.ID: {self.ID}},
		refresh: make(chan struct{}, 1),
		stop:    make(chan struct{}),
	}
}

func firstIP() string {
	ifaces, _ := net.Interfaces()
	var ips []string
	for _, in := range ifaces {
		if in.Flags&net.FlagUp == 0 || in.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, _ := in.Addrs()
		for _, a := range addrs {
			var ip net.IP
			switch x := a.(type) {
			case *net.IPNet:
				ip = x.IP
			case *net.IPAddr:
				ip = x.IP
			}
			if ip != nil && ip.To4() != nil {
				ips = append(ips, ip.String())
			}
		}
	}
	sort.Strings(ips)
	if len(ips) == 0 {
		return "127.0.0.1"
	}
	return ips[0]
}

func (s *AppState) hello() Frame {
	s.mu.RLock()
	defer s.mu.RUnlock()
	n := s.self
	return Frame{Version: protocolVersion, Type: "hello", From: n.ID, Node: &n, Time: time.Now().UnixMilli()}
}

func (s *AppState) Start() error {
	s.mu.Lock()
	if s.listener != nil {
		s.mu.Unlock()
		return nil
	}
	port := s.port
	s.mu.Unlock()

	ln, err := net.Listen("tcp", ":"+strconv.Itoa(port))
	if err != nil {
		return err
	}

	s.mu.Lock()
	s.listener = ln
	s.online = true
	if s.stop == nil {
		s.stop = make(chan struct{})
		go s.pingLoop()
	}
	if s.publicIP != "" {
		s.self.IP = s.publicIP
	} else {
		s.self.IP = firstIP()
	}
	s.known[s.self.ID] = s.self
	s.mu.Unlock()

	go s.acceptLoop(ln)
	s.signal()
	return nil
}

func (s *AppState) Stop() {
	s.mu.Lock()
	ln := s.listener
	s.listener = nil
	s.online = false
	stop := s.stop
	s.stop = nil
	peers := make([]*Peer, 0, len(s.peers))
	for _, p := range s.peers {
		peers = append(peers, p)
	}
	s.peers = map[string]*Peer{}
	s.mu.Unlock()

	if ln != nil {
		_ = ln.Close()
	}
	if stop != nil {
		close(stop)
	}
	for _, p := range peers {
		_ = p.Conn.Close()
	}
	s.signal()
}

func (s *AppState) acceptLoop(ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		go s.incoming(conn)
	}
}

func (s *AppState) incoming(conn net.Conn) {
	r := bufio.NewReader(conn)
	_ = conn.SetReadDeadline(time.Now().Add(8 * time.Second))
	line, err := r.ReadBytes('\n')
	if err != nil {
		conn.Close()
		return
	}

	var f Frame
	if json.Unmarshal(line, &f) != nil || f.Type != "hello" || f.Node == nil {
		conn.Close()
		return
	}
	_ = conn.SetReadDeadline(time.Time{})

	p := &Peer{Node: *f.Node, Conn: conn, Reader: r, ConnectedAt: time.Now(), Direct: true}
	s.addPeer(p)
	_ = s.send(p, Frame{Version: protocolVersion, Type: "welcome", From: s.self.ID, Node: &s.self, Time: time.Now().UnixMilli()})
	s.sendTopologyTo(p)
	go s.readLoop(p)
}

func (s *AppState) Connect(addr string) error {
	addr = strings.TrimSpace(addr)
	if _, _, err := net.SplitHostPort(addr); err != nil {
		return fmt.Errorf("use IP:PORT, e.g. 192.168.1.20:5050")
	}
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return err
	}
	if err := writeFrame(conn, s.hello()); err != nil {
		conn.Close()
		return err
	}

	r := bufio.NewReader(conn)
	_ = conn.SetReadDeadline(time.Now().Add(8 * time.Second))
	line, err := r.ReadBytes('\n')
	if err != nil {
		conn.Close()
		return err
	}
	_ = conn.SetReadDeadline(time.Time{})

	var f Frame
	if json.Unmarshal(line, &f) != nil || f.Node == nil {
		conn.Close()
		return fmt.Errorf("invalid handshake")
	}

	p := &Peer{Node: *f.Node, Conn: conn, Reader: r, ConnectedAt: time.Now(), Direct: true}
	s.addPeer(p)
	go s.readLoop(p)
	s.sendTopologyTo(p)
	return nil
}

func (s *AppState) addPeer(p *Peer) {
	s.mu.Lock()
	if old := s.peers[p.Node.ID]; old != nil {
		_ = old.Conn.Close()
	}
	s.peers[p.Node.ID] = p
	s.known[p.Node.ID] = p.Node
	if s.edges[s.self.ID] == nil {
		s.edges[s.self.ID] = map[string]int64{}
	}
	if s.edges[p.Node.ID] == nil {
		s.edges[p.Node.ID] = map[string]int64{}
	}
	s.edges[s.self.ID][p.Node.ID] = 1
	s.edges[p.Node.ID][s.self.ID] = 1
	s.recomputeRoutesLocked()
	s.mu.Unlock()
	s.signal()
	s.broadcastTopology()
}

func (s *AppState) removePeer(id string, p *Peer) {
	s.mu.Lock()
	if cur := s.peers[id]; cur == p {
		delete(s.peers, id)
		delete(s.known, id)
		delete(s.edges, id)
		delete(s.edges[s.self.ID], id)
		s.recomputeRoutesLocked()
	}
	s.mu.Unlock()
	s.signal()
	s.broadcastTopology()
}

func (s *AppState) readLoop(p *Peer) {
	defer func() { _ = p.Conn.Close(); s.removePeer(p.Node.ID, p) }()
	for {
		line, err := p.Reader.ReadBytes('\n')
		if err != nil {
			if !errors.Is(err, io.EOF) {
				log.Printf("peer %s: %v", p.Node.ID, err)
			}
			return
		}
		var f Frame
		if json.Unmarshal(line, &f) != nil {
			continue
		}
		switch f.Type {
		case "ping":
			_ = s.send(p, Frame{Version: protocolVersion, Type: "pong", From: s.self.ID, Time: f.Time})
		case "pong":
			if f.Time > 0 {
				p.Latency.Store(time.Now().UnixMilli() - f.Time)
				s.signal()
			}
		case "topology":
			s.mergeTopology(f.Nodes)
			s.mergeEdges(f.Edges)
		case "data":
			p.RxPackets.Add(1)
			p.RxBytes.Add(uint64(len(f.Payload)))
			s.forwardData(f)
		}
	}
}

func (s *AppState) pingLoop() {
	s.mu.RLock()
	stop := s.stop
	s.mu.RUnlock()
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-t.C:
			s.mu.RLock()
			peers := make([]*Peer, 0, len(s.peers))
			for _, p := range s.peers {
				peers = append(peers, p)
			}
			s.mu.RUnlock()
			for _, p := range peers {
				_ = s.send(p, Frame{Version: protocolVersion, Type: "ping", From: s.self.ID, Time: time.Now().UnixMilli()})
			}
		case <-stop:
			return
		}
	}
}

func (s *AppState) mergeTopology(nodes []NodeInfo) {
	s.mu.Lock()
	changed := false
	for _, n := range nodes {
		if n.ID == "" || n.ID == s.self.ID {
			continue
		}
		if _, ok := s.known[n.ID]; !ok {
			s.known[n.ID] = n
			changed = true
		}
	}
	if changed {
		s.recomputeRoutesLocked()
	}
	s.mu.Unlock()
	if changed {
		s.broadcastTopology()
	}
	s.signal()
}

func (s *AppState) topologyNodesLocked() []NodeInfo {
	out := make([]NodeInfo, 0, len(s.known))
	for _, n := range s.known {
		out = append(out, n)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

func (s *AppState) sendTopologyTo(p *Peer) {
	s.mu.RLock()
	nodes := s.topologyNodesLocked()
	edges := s.graphEdgesLocked()
	s.mu.RUnlock()
	_ = s.send(p, Frame{Version: protocolVersion, Type: "topology", From: s.self.ID, Nodes: nodes, Edges: edges})
}

func (s *AppState) broadcastTopology() {
	s.mu.RLock()
	peers := make([]*Peer, 0, len(s.peers))
	nodes := s.topologyNodesLocked()
	edges := s.graphEdgesLocked()
	for _, p := range s.peers {
		peers = append(peers, p)
	}
	s.mu.RUnlock()
	f := Frame{Version: protocolVersion, Type: "topology", From: s.self.ID, Nodes: nodes, Edges: edges}
	for _, p := range peers {
		_ = s.send(p, f)
	}
}

func (s *AppState) mergeEdges(edges []EdgeInfo) {
	s.mu.Lock()
	changed := false
	for _, e := range edges {
		if e.A == "" || e.B == "" || e.A == e.B {
			continue
		}
		if s.edges[e.A] == nil {
			s.edges[e.A] = map[string]int64{}
		}
		if s.edges[e.B] == nil {
			s.edges[e.B] = map[string]int64{}
		}
		old, ok := s.edges[e.A][e.B]
		if !ok || old != e.Latency {
			s.edges[e.A][e.B] = e.Latency
			s.edges[e.B][e.A] = e.Latency
			changed = true
		}
	}
	if changed {
		s.recomputeRoutesLocked()
	}
	s.mu.Unlock()
	if changed {
		s.signal()
	}
}

func (s *AppState) graphEdgesLocked() []EdgeInfo {
	seen := map[string]bool{}
	out := []EdgeInfo{}
	for a, nbrs := range s.edges {
		for b, lat := range nbrs {
			key := a + "|" + b
			rev := b + "|" + a
			if seen[key] || seen[rev] {
				continue
			}
			seen[key] = true
			out = append(out, EdgeInfo{A: a, B: b, Latency: lat})
		}
	}
	return out
}

func (s *AppState) recomputeRoutesLocked() {
	// Dijkstra-like shortest path over the distributed topology graph.
	const inf int64 = 1 << 60
	dist := map[string]int64{}
	prev := map[string]string{}
	used := map[string]bool{}
	for id := range s.known {
		dist[id] = inf
	}
	dist[s.self.ID] = 0

	for {
		u := ""
		best := inf
		for id, d := range dist {
			if !used[id] && d < best {
				best, u = d, id
			}
		}
		if u == "" {
			break
		}
		used[u] = true
		for v, w := range s.edges[u] {
			if _, ok := dist[v]; !ok {
				dist[v] = inf
			}
			if dist[u]+w < dist[v] {
				dist[v] = dist[u] + w
				prev[v] = u
			}
		}
	}

	s.routes = map[string][]string{s.self.ID: {s.self.ID}}
	for target, d := range dist {
		if target == s.self.ID || d >= inf {
			continue
		}
		path := []string{}
		for cur := target; cur != ""; cur = prev[cur] {
			path = append(path, cur)
			if cur == s.self.ID {
				break
			}
		}
		if len(path) == 0 || path[len(path)-1] != s.self.ID {
			continue
		}
		for i, j := 0, len(path)-1; i < j; i, j = i+1, j-1 {
			path[i], path[j] = path[j], path[i]
		}
		s.routes[target] = path
	}
}

func (s *AppState) send(p *Peer, f Frame) error {
	p.WriteMu.Lock()
	defer p.WriteMu.Unlock()
	err := writeFrame(p.Conn, f)
	if err == nil {
		p.TxPackets.Add(1)
		p.TxBytes.Add(uint64(len(f.Payload)))
	}
	return err
}

func (s *AppState) SendData(target, payload string) error {
	s.mu.RLock()
	path, ok := s.routes[target]
	if !ok || len(path) < 2 {
		s.mu.RUnlock()
		return fmt.Errorf("no route to %s", target)
	}
	next := s.peers[path[1]]
	origin := s.self.ID
	s.mu.RUnlock()
	if next == nil {
		return fmt.Errorf("next hop %s is not connected", path[1])
	}
	return s.send(next, Frame{Version: protocolVersion, Type: "data", From: origin, Origin: origin, Target: target, Path: path, Payload: payload, Time: time.Now().UnixMilli()})
}

func (s *AppState) forwardData(f Frame) {
	if f.Target == s.self.ID {
		log.Printf("received %d-byte payload from %s", len(f.Payload), f.Origin)
		return
	}
	s.mu.RLock()
	path, ok := s.routes[f.Target]
	var next *Peer
	for i, id := range path {
		if id == s.self.ID && i+1 < len(path) {
			next = s.peers[path[i+1]]
			break
		}
	}
	s.mu.RUnlock()
	if ok && next != nil {
		_ = s.send(next, f)
	}
}

func writeFrame(w io.Writer, f Frame) error {
	b, err := json.Marshal(f)
	if err != nil {
		return err
	}
	b = append(b, '\n')
	_, err = w.Write(b)
	return err
}

func (s *AppState) signal() {
	select {
	case s.refresh <- struct{}{}:
	default:
	}
}

type GraphWidget struct {
	widget.BaseWidget
	state *AppState
}

func NewGraphWidget(s *AppState) *GraphWidget {
	g := &GraphWidget{state: s}
	g.ExtendBaseWidget(g)
	return g
}

func (g *GraphWidget) CreateRenderer() fyne.WidgetRenderer {
	return &graphRenderer{g: g}
}

type graphRenderer struct {
	g       *GraphWidget
	objects []fyne.CanvasObject
}

func (r *graphRenderer) Layout(size fyne.Size)        { r.build(size) }
func (r *graphRenderer) MinSize() fyne.Size           { return fyne.NewSize(600, 400) }
func (r *graphRenderer) Objects() []fyne.CanvasObject { return r.objects }
func (r *graphRenderer) Destroy()                     {}
func (r *graphRenderer) Refresh()                     { r.build(r.g.Size()); canvas.Refresh(r.g) }

func (r *graphRenderer) build(size fyne.Size) {
	r.objects = nil
	bg := canvas.NewRectangle(theme.BackgroundColor())
	r.objects = append(r.objects, bg)

	s.mu.RLock()
	self := s.self
	peers := make([]*Peer, 0, len(s.peers))
	for _, p := range s.peers {
		peers = append(peers, p)
	}
	known := make([]NodeInfo, 0, len(s.known))
	for _, n := range s.known {
		known = append(known, n)
	}
	s.mu.RUnlock()

	sort.Slice(peers, func(i, j int) bool { return peers[i].Node.ID < peers[j].Node.ID })
	sort.Slice(known, func(i, j int) bool { return known[i].ID < known[j].ID })

	// Perspective-style topology graph. Direct peers are large; remote
	// nodes become smaller with depth. Edges come from the distributed graph.
	nodes := make([]NodeInfo, 0, len(known))
	nodes = append(nodes, self)
	for _, n := range known {
		if n.ID != self.ID {
			nodes = append(nodes, n)
		}
	}

	centerX := size.Width / 2
	centerY := size.Height / 2
	pos := map[string]fyne.Position{}
	rad := map[string]float32{}
	for i, n := range nodes {
		depth := float32(i)
		scale := 1.0 - depth/(float32(len(nodes))+2)
		if scale < 0.32 {
			scale = .32
		}
		x := centerX + (float32(i)-float32(len(nodes)-1)/2)*145*scale
		y := centerY + float32((i%3)-1)*55*scale
		pos[n.ID] = fyne.NewPos(x, y)
		rad[n.ID] = 52 * scale
	}

	// Draw every known topology edge. This makes A-B-C-D chains visible.
	s.mu.RLock()
	edges := s.graphEdgesLocked()
	s.mu.RUnlock()
	for _, e := range edges {
		a, oka := pos[e.A]
		b, okb := pos[e.B]
		if !oka || !okb {
			continue
		}
		dx := b.X - a.X
		dy := b.Y - a.Y
		length := float32(math.Hypot(float64(dx), float64(dy)))
		if length == 0 {
			continue
		}
		ux, uy := dx/length, dy/length
		line := canvas.NewLine(theme.PrimaryColor())
		line.Position1 = fyne.NewPos(a.X+ux*rad[e.A], a.Y+uy*rad[e.A])
		line.Position2 = fyne.NewPos(b.X-ux*rad[e.B], b.Y-uy*rad[e.B])
		line.StrokeWidth = 6
		r.objects = append(r.objects, line)

		for k := 0; k < 5; k++ {
			p := canvas.NewCircle(theme.PrimaryColor())
			p.Resize(fyne.NewSize(6, 6))
			x := line.Position1.X + (line.Position2.X-line.Position1.X)*float32(k+1)/6
			y := line.Position1.Y + (line.Position2.Y-line.Position1.Y)*float32(k+1)/6
			p.Move(fyne.NewPos(x-3, y-3))
			r.objects = append(r.objects, p)
		}
	}

	for i, n := range nodes {
		col := theme.PrimaryColor()
		if i == 0 {
			col = theme.SuccessColor()
		}
		outer := canvas.NewCircle(col)
		outer.Resize(fyne.NewSize(rad[n.ID]*2, rad[n.ID]*2))
		outer.Move(fyne.NewPos(pos[n.ID].X-rad[n.ID], pos[n.ID].Y-rad[n.ID]))
		r.objects = append(r.objects, outer)

		inner := canvas.NewCircle(theme.BackgroundColor())
		inner.Resize(fyne.NewSize(rad[n.ID]*2-8, rad[n.ID]*2-8))
		inner.Move(fyne.NewPos(pos[n.ID].X-rad[n.ID]+4, pos[n.ID].Y-rad[n.ID]+4))
		r.objects = append(r.objects, inner)

		txt := canvas.NewText(n.Hostname, theme.ForegroundColor())
		txt.Alignment = fyne.TextAlignCenter
		txt.TextStyle = fyne.TextStyle{Bold: true}
		txt.TextSize = 12
		txt.Move(fyne.NewPos(pos[n.ID].X-80, pos[n.ID].Y-7))
		txt.Resize(fyne.NewSize(160, 20))
		r.objects = append(r.objects, txt)

		ip := canvas.NewText(n.IP+":"+strconv.Itoa(n.Port), theme.ForegroundColor())
		ip.Alignment = fyne.TextAlignCenter
		ip.TextSize = 9
		ip.Move(fyne.NewPos(pos[n.ID].X-90, pos[n.ID].Y+rad[n.ID]+8))
		ip.Resize(fyne.NewSize(180, 18))
		r.objects = append(r.objects, ip)
	}

	// Remote nodes known through topology are shown as ghost nodes below the main route.
	y := size.Height - 70
	x := float32(30)
	for _, n := range known {
		if n.ID == self.ID {
			continue
		}
		found := false
		for _, p := range peers {
			if p.Node.ID == n.ID {
				found = true
				break
			}
		}
		if found {
			continue
		}
		ghost := canvas.NewCircle(theme.DisabledColor())
		ghost.Resize(fyne.NewSize(34, 34))
		ghost.Move(fyne.NewPos(x, y))
		r.objects = append(r.objects, ghost)
		l := canvas.NewText(n.Hostname, theme.ForegroundColor())
		l.TextSize = 9
		l.Move(fyne.NewPos(x-10, y+36))
		l.Resize(fyne.NewSize(100, 18))
		r.objects = append(r.objects, l)
		x += 115
	}
}

var s *AppState

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	s = newState(5050)

	a := app.NewWithID("com.nova.tunnel")
	a.Settings().SetTheme(theme.DarkTheme())
	w := a.NewWindow("NOVA Tunnel — Final")
	w.Resize(fyne.NewSize(1280, 800))

	title := widget.NewLabelWithStyle("NOVA TUNNEL", fyne.TextAlignLeading, fyne.TextStyle{Bold: true})
	status := widget.NewLabel("● OFFLINE")
	nodeLabel := widget.NewLabel("")
	ipLabel := widget.NewLabel("")
	portLabel := widget.NewLabel("")

	updateInfo := func() {
		s.mu.RLock()
		n := s.self
		online := s.online
		count := len(s.peers)
		s.mu.RUnlock()
		if online {
			status.SetText("● ONLINE  •  " + strconv.Itoa(count) + " PEERS")
		} else {
			status.SetText("● OFFLINE")
		}
		nodeLabel.SetText("Node: " + n.ID)
		ipLabel.SetText("IP: " + n.IP)
		portLabel.SetText("Port: " + strconv.Itoa(n.Port))
	}
	updateInfo()

	portEntry := widget.NewEntry()
	portEntry.SetText("5050")
	publicIPEntry := widget.NewEntry()
	publicIPEntry.SetPlaceHolder("Public IPv4, e.g. 203.0.113.10")
	detectPublicIP := func() {
		go func() {
			publicIP, err := detectPublicIPv4()
			if err != nil {
				fyne.Do(func() { status.SetText("● PUBLIC IP: " + err.Error()) })
				return
			}
			fyne.Do(func() {
				publicIPEntry.SetText(publicIP)
				s.mu.Lock()
				s.publicIP = publicIP
				if s.listener == nil {
					s.self.IP = publicIP
					s.known[s.self.ID] = s.self
				}
				s.mu.Unlock()
				s.signal()
				status.SetText("● PUBLIC IP DETECTED: " + publicIP)
			})
		}()
	}
	autoPublicIP := widget.NewButton("AUTO DETECT PUBLIC IP", detectPublicIP)
	detectPublicIP()
	start := widget.NewButton("START SERVER", func() {
		p, err := strconv.Atoi(strings.TrimSpace(portEntry.Text))
		if err != nil || p < 1 || p > 65535 {
			status.SetText("● INVALID PORT")
			return
		}
		publicIP := strings.TrimSpace(publicIPEntry.Text)
		if publicIP == "" {
			publicIP, err = detectPublicIPv4()
			if err != nil {
				status.SetText("● PUBLIC IP NOT DETECTED: enter it manually or use AUTO DETECT")
				return
			}
			publicIPEntry.SetText(publicIP)
		}
		if publicIP != "" {
			parsed := net.ParseIP(publicIP)
			if parsed == nil || parsed.To4() == nil {
				status.SetText("● INVALID PUBLIC IPv4")
				return
			}
			publicIP = parsed.To4().String()
		}
		s.mu.Lock()
		s.port = p
		s.publicIP = publicIP
		s.self.Port = p
		s.mu.Unlock()
		if err := s.Start(); err != nil {
			status.SetText("● ERROR: " + err.Error())
			return
		}
		updateInfo()
	})
	stop := widget.NewButton("STOP SERVER", func() { s.Stop(); updateInfo() })

	address := widget.NewEntry()
	address.SetPlaceHolder("203.0.113.10:5050")

	targetEntry := widget.NewEntry()
	targetEntry.SetPlaceHolder("Target Node ID")
	payloadEntry := widget.NewEntry()
	payloadEntry.SetPlaceHolder("Test payload")
	sendData := widget.NewButton("SEND THROUGH ROUTE", func() {
		target := strings.TrimSpace(targetEntry.Text)
		payload := payloadEntry.Text
		if target == "" {
			return
		}
		go func() {
			err := s.SendData(target, payload)
			if err != nil {
				fyne.Do(func() { status.SetText("● ROUTE ERROR: " + err.Error()) })
			}
		}()
	})

	connect := widget.NewButtonWithIcon("CONNECT", theme.LoginIcon(), func() {
		go func() {
			if err := s.Connect(address.Text); err != nil {
				fyne.Do(func() { status.SetText("● CONNECT ERROR: " + err.Error()) })
				return
			}
			fyne.Do(updateInfo)
		}()
	})
	osTunnel := widget.NewButton("CREATE OS PACKET TUNNEL", func() {
		if err := CreateOSTunnel(); err != nil {
			status.SetText("● OS TUNNEL: " + err.Error())
			return
		}
		status.SetText("● OS TUNNEL READY")
	})

	clients := container.NewVBox()
	telemetry := widget.NewLabel("TX 0 B/s  •  RX 0 B/s  •  LATENCY --")
	var lastTx, lastRx uint64
	refreshClients := func() {
		s.mu.RLock()
		peers := make([]*Peer, 0, len(s.peers))
		for _, p := range s.peers {
			peers = append(peers, p)
		}
		s.mu.RUnlock()
		sort.Slice(peers, func(i, j int) bool { return peers[i].Node.ID < peers[j].Node.ID })
		clients.Objects = nil
		if len(peers) == 0 {
			clients.Add(widget.NewLabel("No connected clients."))
		}
		for _, p := range peers {
			lat := p.Latency.Load()
			clients.Add(widget.NewCard(p.Node.Hostname, p.Node.IP+":"+strconv.Itoa(p.Node.Port),
				widget.NewLabel(fmt.Sprintf("● CONNECTED   %d ms", lat))))
		}
		clients.Refresh()
		var tx, rx uint64
		var latency int64
		for _, p := range peers {
			tx += p.TxBytes.Load()
			rx += p.RxBytes.Load()
			if value := p.Latency.Load(); value > 0 && (latency == 0 || value < latency) {
				latency = value
			}
		}
		telemetry.SetText(fmt.Sprintf("TX %s/s  •  RX %s/s  •  LATENCY %s", formatBytes(tx-lastTx), formatBytes(rx-lastRx), formatLatency(latency)))
		lastTx, lastRx = tx, rx
	}
	refreshClients()

	graph := NewGraphWidget(s)

	go func() {
		t := time.NewTicker(1 * time.Second)
		defer t.Stop()
		for {
			select {
			case <-t.C:
				fyne.Do(func() { updateInfo(); refreshClients(); graph.Refresh() })
			case <-s.refresh:
				fyne.Do(func() { updateInfo(); refreshClients(); graph.Refresh() })
			}
		}
	}()

	side := container.NewVScroll(container.NewVBox(
		title, status, nodeLabel, ipLabel, portLabel,
		widget.NewSeparator(),
		widget.NewLabelWithStyle("SERVER", fyne.TextAlignLeading, fyne.TextStyle{Bold: true}),
		widget.NewLabel("Listen port (forward this TCP port)"), portEntry,
		widget.NewLabel("Advertised public IPv4"), publicIPEntry,
		autoPublicIP,
		container.NewGridWithColumns(2, start, stop),
		widget.NewSeparator(),
		widget.NewLabelWithStyle("CONNECT TO SERVER", fyne.TextAlignLeading, fyne.TextStyle{Bold: true}),
		address, connect, osTunnel,
		widget.NewSeparator(),
		widget.NewLabelWithStyle("MULTI-HOP DATA", fyne.TextAlignLeading, fyne.TextStyle{Bold: true}),
		targetEntry, payloadEntry, sendData,
		widget.NewSeparator(),
		widget.NewLabelWithStyle("CONNECTED CLIENTS", fyne.TextAlignLeading, fyne.TextStyle{Bold: true}),
		clients, widget.NewSeparator(),
		widget.NewLabelWithStyle("LIVE TRAFFIC", fyne.TextAlignLeading, fyne.TextStyle{Bold: true}), telemetry,
	))
	side.SetMinSize(fyne.NewSize(340, 700))

	visual := container.NewBorder(
		widget.NewLabelWithStyle("LIVE 3D-STYLE TUNNEL TOPOLOGY", fyne.TextAlignLeading, fyne.TextStyle{Bold: true}),
		widget.NewLabel("Drag/resize the window to explore the live topology • green = this PC • blue = direct tunnel • grey = known remote node"),
		nil, nil, graph,
	)

	w.SetContent(container.NewBorder(nil, nil, side, nil, visual))
	w.ShowAndRun()
}
