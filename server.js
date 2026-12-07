"use strict";

const http = require("http");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT) || 10000;
const UPSTREAM_REGISTRY = (
  process.env.UPSTREAM_REGISTRY ||
  "https://mdzreimagined-rooms.civertzero.workers.dev"
).replace(/\/+$/, "");

const SERVERS_CACHE_MS = 8000;
const PROBE_TIMEOUT_MS = 4000;
const ALLOWLIST_TTL_MS = 10 * 60 * 1000;

// Maps "host:port" -> timestamp last seen in official registry
const allowedTargets = new Map();
let cachedServersAt = 0;
let cachedServersList = null;
let inflightRefresh = null;

function corsHeaders(extra) {
  return Object.assign(
    {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type",
      "Cache-Control": "no-store",
    },
    extra || {}
  );
}

function publicOrigin(req) {
  const xfProto = String(req.headers["x-forwarded-proto"] || "")
    .split(",")[0]
    .trim();
  const xfHost = String(req.headers["x-forwarded-host"] || "")
    .split(",")[0]
    .trim();
  const host = xfHost || req.headers.host || `127.0.0.1:${PORT}`;
  const isLocal = /^(localhost|127\.0\.0\.1)(:\d+)?$/i.test(host);
  const proto = xfProto || (isLocal ? "http" : "https");
  return `${proto}://${host}`;
}

async function fetchJson(url, timeoutMs) {
  const ctrl = new AbortController();
  const timer = setTimeout(() => ctrl.abort(), timeoutMs);
  try {
    const res = await fetch(url, {
      signal: ctrl.signal,
      headers: { "User-Agent": "MDZ-HTTPS-Proxy/1.0" },
    });
    if (!res.ok) return null;
    return await res.json();
  } catch {
    return null;
  } finally {
    clearTimeout(timer);
  }
}

function parseHttpTarget(rawUrl) {
  try {
    const u = new URL(String(rawUrl));
    if (u.protocol !== "http:") return null;
    const port = u.port || "80";
    return {
      host: u.hostname,
      port: String(port),
      key: `${u.hostname}:${port}`,
      origin: `http://${u.hostname}:${port}`,
    };
  } catch {
    return null;
  }
}

async function refreshRegistryAndProbe() {
  const now = Date.now();
  if (cachedServersList && now - cachedServersAt < SERVERS_CACHE_MS) {
    return cachedServersList;
  }
  if (inflightRefresh) return inflightRefresh;

  inflightRefresh = (async () => {
    const rawList = await fetchJson(`${UPSTREAM_REGISTRY}/servers`, 6000);
    if (!Array.isArray(rawList)) {
      return cachedServersList || [];
    }

    const out = [];
    const probeJobs = [];

    for (const item of rawList) {
      if (!item || !item.url) continue;

      if (item.p2p) {
        out.push(item);
        continue;
      }

      if (item.listed && item.probe && /^http:\/\//i.test(String(item.url))) {
        const target = parseHttpTarget(item.url);
        if (!target) continue;
        allowedTargets.set(target.key, Date.now());
        probeJobs.push(
          fetchJson(`${target.origin}/rooms`, PROBE_TIMEOUT_MS).then((rooms) => {
            if (!Array.isArray(rooms)) return [];
            return rooms
              .filter((rm) => rm && typeof rm === "object")
              .map((rm) => ({
                _proxyTarget: target,
                _roomId: rm.id ? String(rm.id) : "",
                name:
                  item.name && rooms.length > 1
                    ? `${item.name} - ${rm.name || "Server"}`
                    : String(rm.name || item.name || target.key),
                players: Number(rm.players) || 0,
                max: Number(rm.max) || 0,
                pvp: !!rm.pvp,
                locked: !!rm.locked,
                ver: item.ver || "np1",
                gv: rm.gv || item.gv || "",
                host: rm.host || "",
                lvl: rm.lvl === undefined ? null : rm.lvl,
                rows: Number(rm.rows) || 0,
                time: rm.time === undefined ? null : rm.time,
                region: rm.region || "",
                since: Number(rm.since) || 0,
                queue: Number(rm.queue) || 0,
                p2p: false,
              }));
          })
        );
        continue;
      }

      // Pass through HTTPS servers as-is
      if (/^https:\/\//i.test(String(item.url))) {
        out.push(item);
      }
    }

    const probedArrays = await Promise.all(probeJobs);
    for (const arr of probedArrays) {
      for (const entry of arr) out.push(entry);
    }

    // Prune stale allowlist entries
    const cutoff = Date.now() - ALLOWLIST_TTL_MS;
    for (const [k, ts] of allowedTargets.entries()) {
      if (ts < cutoff) allowedTargets.delete(k);
    }

    cachedServersList = out;
    cachedServersAt = Date.now();
    return out;
  })().finally(() => {
    inflightRefresh = null;
  });

  return inflightRefresh;
}

function buildServersPayload(list, origin) {
  return list.map((item) => {
    if (!item._proxyTarget) return item;
    const { host, port } = item._proxyTarget;
    const roomPart = item._roomId ? `/${encodeURIComponent(item._roomId)}` : "";
    const copy = Object.assign({}, item, {
      url: `${origin}/ws/${encodeURIComponent(host)}/${encodeURIComponent(port)}${roomPart}`,
    });
    delete copy._proxyTarget;
    delete copy._roomId;
    return copy;
  });
}

async function readBody(req, limitBytes) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    req.on("data", (c) => {
      total += c.length;
      if (total > limitBytes) {
        reject(new Error("Payload too large"));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

async function forwardRegistry(req, res, pathname) {
  try {
    const method = req.method || "GET";
    const body =
      method === "POST" ? await readBody(req, 64 * 1024) : undefined;
    const up = await fetch(`${UPSTREAM_REGISTRY}${pathname}`, {
      method,
      headers:
        method === "POST"
          ? { "content-type": req.headers["content-type"] || "text/plain" }
          : undefined,
      body,
    });
    const text = await up.text();
    res.writeHead(
      up.status,
      corsHeaders({
        "Content-Type": up.headers.get("content-type") || "text/plain",
      })
    );
    res.end(text);
  } catch (err) {
    res.writeHead(502, corsHeaders({ "Content-Type": "text/plain" }));
    res.end("Upstream registry error");
  }
}

const server = http.createServer(async (req, res) => {
  const method = req.method || "GET";
  if (method === "OPTIONS") {
    res.writeHead(204, corsHeaders());
    return res.end();
  }

  let pathname = "/";
  try {
    pathname = new URL(req.url, "http://127.0.0.1").pathname;
  } catch {
    res.writeHead(400, corsHeaders({ "Content-Type": "text/plain" }));
    return res.end("Bad Request");
  }

  if (pathname === "/" || pathname === "/health") {
    res.writeHead(200, corsHeaders({ "Content-Type": "text/plain; charset=utf-8" }));
    return res.end("MDZ HTTPS/WSS Proxy OK");
  }

  if (pathname === "/servers" && method === "GET") {
    try {
      const list = await refreshRegistryAndProbe();
      const origin = publicOrigin(req);
      const payload = buildServersPayload(list, origin);
      res.writeHead(
        200,
        corsHeaders({ "Content-Type": "application/json; charset=utf-8" })
      );
      return res.end(JSON.stringify(payload));
    } catch {
      res.writeHead(502, corsHeaders({ "Content-Type": "application/json" }));
      return res.end("[]");
    }
  }

  if (
    (pathname === "/announce" || pathname === "/remove") &&
    method === "POST"
  ) {
    return forwardRegistry(req, res, pathname);
  }

  if (pathname === "/ice" && method === "GET") {
    return forwardRegistry(req, res, pathname);
  }

  res.writeHead(404, corsHeaders({ "Content-Type": "text/plain" }));
  res.end("Not Found");
});

const wss = new WebSocketServer({ noServer: true, maxPayload: 16 * 1024 * 1024 });

server.on("upgrade", async (req, socket, head) => {
  let pathname = "";
  try {
    pathname = new URL(req.url, "http://127.0.0.1").pathname;
  } catch {
    socket.destroy();
    return;
  }

  // Expected: /ws/<host>/<port> or /ws/<host>/<port>/<roomId>
  const m = /^\/ws\/([^/]+)\/(\d+)(?:\/([^/]+))?\/?$/.exec(pathname);
  if (!m) {
    socket.write("HTTP/1.1 404 Not Found\r\n\r\n");
    socket.destroy();
    return;
  }

  const host = decodeURIComponent(m[1]);
  const port = decodeURIComponent(m[2]);
  const roomId = m[3] ? decodeURIComponent(m[3]) : "";
  const targetKey = `${host}:${port}`;

  if (!allowedTargets.has(targetKey)) {
    await refreshRegistryAndProbe();
  }
  if (!allowedTargets.has(targetKey)) {
    socket.write("HTTP/1.1 403 Forbidden\r\n\r\n");
    socket.destroy();
    return;
  }

  wss.handleUpgrade(req, socket, head, (clientWs) => {
    const upstreamUrl = `ws://${host}:${port}/`;
    const upstreamWs = new WebSocket(upstreamUrl, {
      handshakeTimeout: 8000,
      maxPayload: 16 * 1024 * 1024,
    });

    const pending = [];
    let firstFromClient = true;

    const cleanup = () => {
      try {
        if (
          clientWs.readyState === WebSocket.OPEN ||
          clientWs.readyState === WebSocket.CONNECTING
        ) {
          clientWs.close();
        }
      } catch {}
      try {
        if (
          upstreamWs.readyState === WebSocket.OPEN ||
          upstreamWs.readyState === WebSocket.CONNECTING
        ) {
          upstreamWs.close();
        }
      } catch {}
    };

    const sendToUpstream = (data, isBinary) => {
      let out = data;
      if (firstFromClient && !isBinary && roomId) {
        firstFromClient = false;
        try {
          const parsed = JSON.parse(String(data));
          if (parsed && parsed.t === "hello" && !parsed.room) {
            parsed.room = roomId;
            out = JSON.stringify(parsed);
          }
        } catch {}
      } else {
        firstFromClient = false;
      }

      if (upstreamWs.readyState === WebSocket.OPEN) {
        upstreamWs.send(out, { binary: isBinary });
      } else if (upstreamWs.readyState === WebSocket.CONNECTING) {
        pending.push([out, isBinary]);
      }
    };

    clientWs.on("message", (data, isBinary) => {
      sendToUpstream(data, isBinary);
    });

    upstreamWs.on("open", () => {
      for (const [msg, isBinary] of pending) {
        if (upstreamWs.readyState === WebSocket.OPEN) {
          upstreamWs.send(msg, { binary: isBinary });
        }
      }
      pending.length = 0;
    });

    upstreamWs.on("message", (data, isBinary) => {
      if (clientWs.readyState === WebSocket.OPEN) {
        clientWs.send(data, { binary: isBinary });
      }
    });

    upstreamWs.on("close", (code, reason) => {
      try {
        if (clientWs.readyState === WebSocket.OPEN) {
          clientWs.close(code >= 1000 && code <= 4999 ? code : 1000, reason);
        }
      } catch {}
    });

    clientWs.on("close", (code, reason) => {
      try {
        if (upstreamWs.readyState === WebSocket.OPEN) {
          upstreamWs.close(code >= 1000 && code <= 4999 ? code : 1000, reason);
        }
      } catch {}
    });

    upstreamWs.on("error", cleanup);
    clientWs.on("error", cleanup);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`MDZ HTTPS/WSS Proxy listening on port ${PORT}`);
});
