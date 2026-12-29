# TCP (WebSockets) vs UDP (WebTransport) : Realtime comparison

- **TCP / WebSocket** (`ws://127.0.0.1:8080/ws`)
- **UDP / WebTransport** (`https://127.0.0.1:4433/wt`, HTTP/3 over QUIC)

Bind explicitly to IPv4 `127.0.0.1` so that tools intercept your packets.

Webtransport neeeds a tls certificate even if just temporary.
On startup, the server generates an in-memory ECDSA P-256 TLS certificate (10 days valid) and exposes its SHA-256 hash at `/cert-hash` for browser `serverCertificateHashes` authentication.

## Start

   ```bash
   go run .
   go run . -hz 60
   ```

Open **[http://127.0.0.1:8080](http://127.0.0.1:8080)** in a browser with WebTransport support. This feature is quite new and added baseline support around april '26 with safari (as usual the last to catch up ).

Both badges in the header should show **Connected** and both dots move around smoothly.

## Interpreting the frontend data
If everything works, you should see a very bright dot followed by dim ones orbiting around x radius.

Each dot is a packet in order from the latest to the 30th last packet to arrive.
A space between the packets means that one was dropped.

A smooth movement with no gaps (depending on your tick rate above) shows that the packets arrived on time and were not dropped.

## Injecting faults in the network
I'm on windows so using [clumsy](https://jagt.github.io/clumsy/download.html)

Paste this filter in
```bash
outbound and loopback and ((tcp.SrcPort == 8080 and !tcp.Syn) or udp.SrcPort == 4433)
```
!tcp.syn=> This makes sure you can still reconnect to the websocket server while clumsy is on

Let's do some testing with a few clumsy options.

![Clumsy on windows](clumsy.png)

### Lag
Clumsy holds the packets and releases them to simulate lag.
Briefly spikes or speeds up the connection when activated.
May not look like much here but in a real time interaction you stay behind despite the smooth movement.

### Drop
Packets randomly deleted. Tcp will ask for them before moving which adds latency, UDP doesn't care and moves on.
Notice the inconsistent gaps in the ring for udp when this is on, and no gaps for tcp because it never moves without the missing packets.
When high, TCP will freeze while waiting and jump ahead when the packets finally arrive. UDP will just have more gaps.

### Out of order
TCP waits for every single packet, UDP ignores those that arrived late and keeps at the latest state.
Check the UDP side for out of order packets when the setting is high. Some frames also dropped.
Maybe noticeable because of some stuff helped by the network interface.

<video src="lag_and_pktloss_smaller.mp4" controls></video>
