# NOVA Tunnel — Go + Fyne

A native Windows/Linux/macOS desktop prototype for a peer-to-peer tunnel control plane.

## What is included

- One executable contains both server and client.
- Native Fyne GUI.
- Server start/stop and configurable TCP port.
- Connect to another node using `IP:PORT`.
- Configurable public IPv4 advertisement for Internet peers.
- Automatic public IPv4 detection through `https://ifconfig.me/ip`, with local
    router UPnP fallback.
- Node ID and hostname.
- Live connected peer list.
- Ping/pong latency.
- Live TX/RX bytes-per-second and RTT telemetry from tunnel frames.
- Peer topology exchange.
- Known remote nodes.
- Automatic direct-route table.
- Live perspective / 3D-style tunnel visualization.
- Animated packet markers along tunnel links.
- Green local node, blue live direct links, grey known remote nodes.

## Run

```bash
go mod tidy
go run .
```

Default port: `5050`.

Build:

```bash
go build -ldflags="-H=windowsgui" -o nova-tunnel.exe .
```

## Two-PC test on the public Internet

The server listens on all local interfaces. To make a node reachable worldwide,
let **AUTO DETECT PUBLIC IP** read the address from `ifconfig.me`, or enter it
manually in **Advertised public IPv4**, then forward the selected TCP
port from the router/firewall to that PC, and allow the port through the host
firewall. Public-IP lookup uses the endpoint shown above; the tunnel itself does
not use a relay, CDN, or NAT traversal service.

If the endpoint is unavailable, automatic detection tries the local router's
UPnP Internet Gateway Device support. If both methods fail, enter the router's
WAN address manually. Carrier-grade NAT still prevents inbound worldwide
connections.

Both PCs must use reachable public endpoints, for example:

```text
203.0.113.10:5050
```

Carrier-grade NAT or a firewall that cannot forward inbound TCP connections
cannot be bypassed by a pure client-only Go program; use a real public address
or configure port forwarding on the network.

PC A:

```text
Start Server
Port: 5050
Advertised public IPv4: 203.0.113.10
```

PC B:

```text
Start Server
Port: 5050
Advertised public IPv4: 198.51.100.20
```

In PC B:

```text
203.0.113.10:5050
```

Press CONNECT.

Now both applications contain:

- their own server
- their own client
- a direct peer connection
- live peer information
- live tunnel visualization

## Multi-hop routing

This version now includes a topology graph, shortest-path route computation, next-hop selection, and framed data forwarding. A test payload can be sent from one node to another using the route table:

```text
A -> B -> C -> D
```

For example, once A has learned the graph:

```text
A -- B -- C -- D
```

A can select B as its next hop for D. B then selects C, and C selects D. The GUI's **MULTI-HOP DATA** section can send a small test payload through the calculated path.

This is a self-hosted control-plane/data-forwarding overlay, not a production VPN/TUN implementation. It does not depend on a hosted relay or external service.

## Security

This V2 is a development prototype. The control connection is plain TCP and does not provide authentication or encryption.

Before exposing it to untrusted networks, add:

- authenticated node identity
- Noise Protocol / TLS
- replay protection
- packet sequence numbers
- route validation
- rate limits
- connection quotas
- encrypted payload forwarding

## Note on "3D"

The visualization is deliberately implemented as a native Fyne widget with perspective/scale/depth cues, so the application remains a single Go/Fyne desktop binary.

It is a 3D-style topology view, not a hardware-accelerated full 3D engine. A true OpenGL/3D renderer can be plugged into the same topology model later without changing the tunnel protocol.


## Final architecture

```text
                  ┌──────────────────────────┐
                  │       Fyne GUI            │
                  │  topology / peers / route │
                  └────────────┬─────────────┘
                               │
                  ┌────────────▼─────────────┐
                  │      Tunnel Control       │
                  │ hello / topology / ping   │
                  └────────────┬─────────────┘
                               │
                  ┌────────────▼─────────────┐
                  │ Distributed Graph + Dijkstra│
                  │      shortest paths        │
                  └────────────┬─────────────┘
                               │
                  ┌────────────▼─────────────┐
                  │     Framed Data Relay     │
                  │        next-hop           │
                  └────────────┬─────────────┘
                               │
                     TCP peer-to-peer links
```

### OS traffic limitation

The current implementation forwards application-level framed payloads over TCP. It does **not** create a Windows virtual network adapter or route arbitrary IP packets from the operating system. The GUI's **CREATE OS PACKET TUNNEL** action reports this limitation explicitly.

Pure standard-library Go cannot create a Windows virtual network adapter. Windows requires a kernel-mode network driver for a system-visible NIC; this is an operating-system requirement, not an external tunnel service. Writing the control and packet engine in Go does not remove that kernel boundary.

The project therefore keeps its tunnel implementation pure Go and application-level. A custom OS adapter would require a separate signed Windows kernel driver and a user-mode Go control API for that driver.

For a true VPN-like tunnel, the next layer is:

1. Windows virtual network adapter driver
2. IP packet capture
3. packet framing
4. encryption/authentication
5. multi-hop forwarding
6. MTU/fragmentation handling
7. route installation
8. NAT traversal / keepalive
