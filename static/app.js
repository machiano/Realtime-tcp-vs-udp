(() => {
  const WS_URL = "ws://127.0.0.1:8080/ws";
  const WT_URL = "https://127.0.0.1:4433/wt";
  const TRAIL_LIMIT = 35;
  const SPARK_LIMIT = 150;
  const STALL_THRESHOLD_MS = 100;
  const STALL_WINDOW_MS = 5000;
  const ORBIT_RADIUS = 0.3;

  const wsBadge = document.getElementById("wsBadge");
  const wsStatus = document.getElementById("wsStatus");
  const wtBadge = document.getElementById("wtBadge");
  const wtStatus = document.getElementById("wtStatus");
  const reconnectBtn = document.getElementById("reconnectBtn");
  const unsupportedBanner = document.getElementById("unsupportedBanner");
  const errorBanner = document.getElementById("errorBanner");

  function createStreamState(kind) {
    return {
      kind,
      connected: false,
      received: 0,
      lost: 0,
      outOfOrder: 0,
      lastSeq: null,
      lastArrivalMs: null,
      trail: [],      // [{x, y}]
      gaps: [],       // recent inter-arrival times in ms (up to SPARK_LIMIT)
      recentGaps: [], // [{t, gap}] for 5-second max stall window
      panelEl: document.getElementById(kind + "Panel"),
      canvas: document.getElementById(kind + "Canvas"),
      sparkCanvas: document.getElementById(kind + "Spark"),
      receivedEl: document.getElementById(kind + "Received"),
      lostEl: document.getElementById(kind + "Lost"),
      extraEl: document.getElementById(kind === "tcp" ? "tcpSeq" : "udpOoo"),
      gapEl: document.getElementById(kind + "Gap"),
      maxStallEl: document.getElementById(kind + "MaxStall"),
      scaleEl: document.getElementById(kind + "Scale"),
      color: kind === "tcp" ? "#38bdf8" : "#34d399",
      colorRgb: kind === "tcp" ? "56, 189, 248" : "52, 211, 153",
    };
  }

  const tcp = createStreamState("tcp");
  const udp = createStreamState("udp");

  let epoch = 0;
  let activeWS = null;
  let activeWT = null;
  let activeWTReader = null;

  function resetState(state) {
    state.connected = false;
    state.received = 0;
    state.lost = 0;
    state.outOfOrder = 0;
    state.lastSeq = null;
    state.lastArrivalMs = null;
    state.trail.length = 0;
    state.gaps.length = 0;
    state.recentGaps.length = 0;
    state.panelEl.classList.remove("stalled");
    state.receivedEl.textContent = "0";
    state.lostEl.textContent = "0";
    state.extraEl.textContent = state.kind === "tcp" ? "—" : "0";
    state.gapEl.textContent = "0 ms";
    state.gapEl.className = "metric-value";
    state.maxStallEl.textContent = "0 ms";
    state.maxStallEl.className = "metric-value";
  }

  function setBadge(badgeEl, statusEl, stateClass, label) {
    badgeEl.className = "badge " + stateClass;
    statusEl.textContent = label;
  }

  function showError(msg) {
    if (!msg) {
      errorBanner.classList.remove("visible");
      errorBanner.textContent = "";
      return;
    }
    errorBanner.textContent = msg;
    errorBanner.classList.add("visible");
  }

  function base64ToUint8Array(b64) {
    const bin = atob(b64);
    const bytes = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) {
      bytes[i] = bin.charCodeAt(i);
    }
    return bytes;
  }

  function handlePacket(state, msg, isUDP) {
    const now = performance.now();
    const seq = msg.s >>> 0;

    // UDP Sequence Guard: discard out-of-order or duplicate datagrams.
    if (isUDP && state.lastSeq !== null && seq <= state.lastSeq) {
      state.outOfOrder++;
      state.extraEl.textContent = String(state.outOfOrder);
      return;
    }

    if (state.lastSeq === null) {
      state.lastSeq = seq;
    } else if (seq > state.lastSeq) {
      const missed = seq - state.lastSeq - 1;
      if (missed > 0) {
        state.lost += missed;
      }
      state.lastSeq = seq;
    }

    if (state.lastArrivalMs !== null) {
      const dt = now - state.lastArrivalMs;
      state.gaps.push(dt);
      if (state.gaps.length > SPARK_LIMIT) {
        state.gaps.shift();
      }
      state.recentGaps.push({ t: now, gap: dt });
    }
    state.lastArrivalMs = now;
    state.received++;

    state.trail.push({ x: msg.x, y: msg.y });
    if (state.trail.length > TRAIL_LIMIT) {
      state.trail.shift();
    }

    state.receivedEl.textContent = String(state.received);
    state.lostEl.textContent = String(state.lost);
    if (!isUDP) {
      state.extraEl.textContent = String(state.lastSeq);
    }
  }

  async function closeConnections() {
    if (activeWS) {
      try {
        activeWS.onopen = null;
        activeWS.onmessage = null;
        activeWS.onerror = null;
        activeWS.onclose = null;
        activeWS.close();
      } catch (_) {}
      activeWS = null;
    }

    if (activeWTReader) {
      try {
        await activeWTReader.cancel();
      } catch (_) {}
      activeWTReader = null;
    }

    if (activeWT) {
      try {
        activeWT.close();
      } catch (_) {}
      activeWT = null;
    }
  }

  function connectWebSocket(myEpoch) {
    setBadge(wsBadge, wsStatus, "connecting", "Connecting");
    const ws = new WebSocket(WS_URL);
    activeWS = ws;

    ws.onopen = () => {
      if (myEpoch !== epoch) return;
      tcp.connected = true;
      setBadge(wsBadge, wsStatus, "connected", "Connected");
    };

    ws.onmessage = (ev) => {
      if (myEpoch !== epoch) return;
      try {
        const msg = JSON.parse(ev.data);
        handlePacket(tcp, msg, false);
      } catch (_) {}
    };

    ws.onerror = () => {
      if (myEpoch !== epoch) return;
      setBadge(wsBadge, wsStatus, "error", "Error");
    };

    ws.onclose = () => {
      if (myEpoch !== epoch) return;
      tcp.connected = false;
      setBadge(wsBadge, wsStatus, "error", "Closed");
    };
  }

  async function connectWebTransport(myEpoch) {
    if (typeof window.WebTransport === "undefined") {
      unsupportedBanner.classList.add("visible");
      setBadge(wtBadge, wtStatus, "error", "Unsupported");
      return;
    }

    unsupportedBanner.classList.remove("visible");
    setBadge(wtBadge, wtStatus, "connecting", "Fetching hash");

    try {
      const resp = await fetch("/cert-hash", { cache: "no-store" });
      if (!resp.ok) {
        throw new Error("HTTP " + resp.status + " fetching /cert-hash");
      }
      const data = await resp.json();
      if (myEpoch !== epoch) return;

      const hashBytes = base64ToUint8Array(data.hash);
      setBadge(wtBadge, wtStatus, "connecting", "Connecting");

      const transport = new WebTransport(WT_URL, {
        serverCertificateHashes: [
          {
            algorithm: "sha-256",
            value: hashBytes,
          },
        ],
      });
      activeWT = transport;

      transport.closed
        .then(() => {
          if (myEpoch !== epoch) return;
          udp.connected = false;
          setBadge(wtBadge, wtStatus, "error", "Closed");
        })
        .catch((err) => {
          if (myEpoch !== epoch) return;
          udp.connected = false;
          setBadge(wtBadge, wtStatus, "error", "Closed");
          showError("WebTransport closed: " + (err && err.message ? err.message : String(err)));
        });

      await transport.ready;
      if (myEpoch !== epoch) {
        transport.close();
        return;
      }

      udp.connected = true;
      setBadge(wtBadge, wtStatus, "connected", "Connected");

      const reader = transport.datagrams.readable.getReader();
      activeWTReader = reader;
      const decoder = new TextDecoder();

      while (myEpoch === epoch) {
        const { value, done } = await reader.read();
        if (done || myEpoch !== epoch) break;
        try {
          const text = decoder.decode(value);
          const msg = JSON.parse(text);
          handlePacket(udp, msg, true);
        } catch (_) {}
      }
    } catch (err) {
      if (myEpoch !== epoch) return;
      udp.connected = false;
      setBadge(wtBadge, wtStatus, "error", "Failed");
      showError(
        "WebTransport connection failed: " +
          (err && err.message ? err.message : String(err))
      );
    }
  }

  async function reconnectAll() {
    epoch++;
    const myEpoch = epoch;
    showError("");
    await closeConnections();
    if (myEpoch !== epoch) return;
    resetState(tcp);
    resetState(udp);
    connectWebSocket(myEpoch);
    connectWebTransport(myEpoch);
  }

  reconnectBtn.addEventListener("click", () => {
    reconnectAll();
  });

  function syncCanvasSize(canvas) {
    const dpr = Math.min(window.devicePixelRatio || 1, 2);
    const rect = canvas.getBoundingClientRect();
    const w = Math.max(1, Math.round(rect.width * dpr));
    const h = Math.max(1, Math.round(rect.height * dpr));
    if (canvas.width !== w || canvas.height !== h) {
      canvas.width = w;
      canvas.height = h;
    }
    return { w, h, dpr };
  }

  function computeWindowMetrics(state, now) {
    const cutoff = now - STALL_WINDOW_MS;
    while (state.recentGaps.length > 0 && state.recentGaps[0].t < cutoff) {
      state.recentGaps.shift();
    }
    const currentGap = state.lastArrivalMs !== null ? Math.max(0, now - state.lastArrivalMs) : 0;
    let maxStall = currentGap;
    for (let i = 0; i < state.recentGaps.length; i++) {
      if (state.recentGaps[i].gap > maxStall) {
        maxStall = state.recentGaps[i].gap;
      }
    }
    const stalled = state.lastArrivalMs !== null && currentGap > STALL_THRESHOLD_MS;
    return { currentGap, maxStall, stalled };
  }

  function drawOrbit(state, stalled) {
    const { w, h, dpr } = syncCanvasSize(state.canvas);
    const ctx = state.canvas.getContext("2d");
    ctx.clearRect(0, 0, w, h);

    const size = Math.min(w, h);
    const offsetX = (w - size) / 2;
    const offsetY = (h - size) / 2;
    const cx = offsetX + size * 0.5;
    const cy = offsetY + size * 0.5;
    const radius = size * ORBIT_RADIUS;

    // Subtle crosshair & circular reference track.
    ctx.save();
    ctx.strokeStyle = "rgba(148, 163, 184, 0.10)";
    ctx.lineWidth = 1 * dpr;
    ctx.beginPath();
    ctx.moveTo(cx - radius - 14 * dpr, cy);
    ctx.lineTo(cx + radius + 14 * dpr, cy);
    ctx.moveTo(cx, cy - radius - 14 * dpr);
    ctx.lineTo(cx, cy + radius + 14 * dpr);
    ctx.stroke();

    ctx.strokeStyle = stalled
      ? "rgba(239, 68, 68, 0.35)"
      : "rgba(148, 163, 184, 0.22)";
    ctx.lineWidth = 1.5 * dpr;
    ctx.setLineDash([4 * dpr, 5 * dpr]);
    ctx.beginPath();
    ctx.arc(cx, cy, radius, 0, Math.PI * 2);
    ctx.stroke();
    ctx.restore();

    const trail = state.trail;
    if (trail.length === 0) {
      ctx.fillStyle = "rgba(139, 155, 180, 0.65)";
      ctx.font = `${13 * dpr}px ui-monospace, monospace`;
      ctx.textAlign = "center";
      ctx.textBaseline = "middle";
      ctx.fillText(
        state.connected ? "Waiting for ticks..." : "Disconnected",
        cx,
        cy
      );
      return;
    }

    // Draw fading trail segments & dots.
    const trailRgb = stalled ? "239, 68, 68" : state.colorRgb;
    for (let i = 0; i < trail.length; i++) {
      const p = trail[i];
      const px = offsetX + p.x * size;
      const py = offsetY + p.y * size;
      const t = (i + 1) / trail.length; // 0..1 oldest->newest

      if (i > 0) {
        const prev = trail[i - 1];
        const prevX = offsetX + prev.x * size;
        const prevY = offsetY + prev.y * size;
        ctx.strokeStyle = `rgba(${trailRgb}, ${(t * 0.45).toFixed(3)})`;
        ctx.lineWidth = Math.max(1, 3 * t) * dpr;
        ctx.beginPath();
        ctx.moveTo(prevX, prevY);
        ctx.lineTo(px, py);
        ctx.stroke();
      }

      if (i < trail.length - 1) {
        ctx.fillStyle = `rgba(${trailRgb}, ${(t * 0.65).toFixed(3)})`;
        ctx.beginPath();
        ctx.arc(px, py, (2.2 + 3.8 * t) * dpr, 0, Math.PI * 2);
        ctx.fill();
      }
    }

    // Draw leading dot with glow.
    const head = trail[trail.length - 1];
    const hx = offsetX + head.x * size;
    const hy = offsetY + head.y * size;

    ctx.save();
    ctx.shadowBlur = 18 * dpr;
    ctx.shadowColor = stalled ? "#ef4444" : state.color;
    ctx.fillStyle = stalled ? "#ef4444" : state.color;
    ctx.beginPath();
    ctx.arc(hx, hy, 8.5 * dpr, 0, Math.PI * 2);
    ctx.fill();

    ctx.fillStyle = "#ffffff";
    ctx.beginPath();
    ctx.arc(hx, hy, 3.2 * dpr, 0, Math.PI * 2);
    ctx.fill();
    ctx.restore();
  }

  function drawSparkline(state, maxScaleMs) {
    const { w, h, dpr } = syncCanvasSize(state.sparkCanvas);
    const ctx = state.sparkCanvas.getContext("2d");
    ctx.clearRect(0, 0, w, h);

    const padTop = 6 * dpr;
    const padBottom = 4 * dpr;
    const plotH = Math.max(1, h - padTop - padBottom);
    const yFor = (ms) => {
      const clamped = Math.min(maxScaleMs, Math.max(0, ms));
      return h - padBottom - (clamped / maxScaleMs) * plotH;
    };

    // 16.7ms (60Hz target) baseline.
    const yTarget = yFor(16.7);
    ctx.strokeStyle = "rgba(148, 163, 184, 0.22)";
    ctx.lineWidth = 1 * dpr;
    ctx.beginPath();
    ctx.moveTo(0, yTarget);
    ctx.lineTo(w, yTarget);
    ctx.stroke();

    // 100ms stall threshold reference line.
    const yStall = yFor(STALL_THRESHOLD_MS);
    ctx.save();
    ctx.strokeStyle = "rgba(239, 68, 68, 0.45)";
    ctx.setLineDash([4 * dpr, 4 * dpr]);
    ctx.beginPath();
    ctx.moveTo(0, yStall);
    ctx.lineTo(w, yStall);
    ctx.stroke();
    ctx.restore();

    state.scaleEl.textContent = `scale: 0–${Math.round(maxScaleMs)} ms`;

    const gaps = state.gaps;
    if (gaps.length < 2) return;

    const stepX = w / (SPARK_LIMIT - 1);
    const startOffset = (SPARK_LIMIT - gaps.length) * stepX;

    // Shaded area under curve.
    ctx.beginPath();
    ctx.moveTo(startOffset, h - padBottom);
    for (let i = 0; i < gaps.length; i++) {
      ctx.lineTo(startOffset + i * stepX, yFor(gaps[i]));
    }
    ctx.lineTo(startOffset + (gaps.length - 1) * stepX, h - padBottom);
    ctx.closePath();
    ctx.fillStyle = `rgba(${state.colorRgb}, 0.14)`;
    ctx.fill();

    // Stroke segments; color spikes >100ms in red for immediate visual pop.
    ctx.lineWidth = 1.8 * dpr;
    for (let i = 1; i < gaps.length; i++) {
      const x0 = startOffset + (i - 1) * stepX;
      const y0 = yFor(gaps[i - 1]);
      const x1 = startOffset + i * stepX;
      const y1 = yFor(gaps[i]);
      ctx.strokeStyle =
        gaps[i] > STALL_THRESHOLD_MS || gaps[i - 1] > STALL_THRESHOLD_MS
          ? "#ef4444"
          : state.color;
      ctx.beginPath();
      ctx.moveTo(x0, y0);
      ctx.lineTo(x1, y1);
      ctx.stroke();
    }
  }

  function renderFrame() {
    const now = performance.now();
    const tcpMetrics = computeWindowMetrics(tcp, now);
    const udpMetrics = computeWindowMetrics(udp, now);

    for (const [state, m] of [
      [tcp, tcpMetrics],
      [udp, udpMetrics],
    ]) {
      state.panelEl.classList.toggle("stalled", m.stalled);
      state.gapEl.textContent = `${Math.round(m.currentGap)} ms`;
      state.gapEl.className =
        "metric-value" + (m.currentGap > STALL_THRESHOLD_MS ? " danger" : "");

      state.maxStallEl.textContent = `${Math.round(m.maxStall)} ms`;
      state.maxStallEl.className =
        "metric-value" +
        (m.maxStall > STALL_THRESHOLD_MS
          ? " danger"
          : m.maxStall > 50
          ? " warn"
          : "");

      drawOrbit(state, m.stalled);
    }

    // Shared vertical scale across both sparklines so spikes are directly comparable.
    let peak = 200;
    for (let i = 0; i < tcp.gaps.length; i++) {
      if (tcp.gaps[i] > peak) peak = tcp.gaps[i];
    }
    for (let i = 0; i < udp.gaps.length; i++) {
      if (udp.gaps[i] > peak) peak = udp.gaps[i];
    }
    const sharedScale = Math.ceil(peak / 50) * 50;

    drawSparkline(tcp, sharedScale);
    drawSparkline(udp, sharedScale);

    requestAnimationFrame(renderFrame);
  }

  reconnectAll();
  requestAnimationFrame(renderFrame);
})();
