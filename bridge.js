const net = require("net");
const http = require("http");

const POOL_HOST = "public-pool.io";
const POOL_PORT = 13333;
const WALLET_WORKER = "bc1q4kzqw80luawl3lkk9san2avt5he8lz7ne8wyjp.worker";
const POOL_PASS = "x";
const HTTP_PORT = process.env.PORT || 8080;


let extranonce1 = "";
let extranonce2Size = 4;
let poolDifficulty = 1;
let latestJob = null;
let socket = null;
let msgId = 1;
const pendingSubmits = new Map();

const activeServers = new Map();
let totalAcceptedShares = 0;
let totalRejectedShares = 0;

function formatHashrate(hps) {
  if (hps >= 1e9) return (hps / 1e9).toFixed(2) + " GH/s";
  if (hps >= 1e6) return (hps / 1e6).toFixed(2) + " MH/s";
  if (hps >= 1e3) return (hps / 1e3).toFixed(2) + " kH/s";
  return Math.floor(hps) + " H/s";
}

function getGlobalTelemetry() {
  const now = Date.now();
  let totalHps = 0;
  let serverCount = 0;

  for (const [id, info] of activeServers.entries()) {
    if (now - info.lastSeen > 30000) {
      activeServers.delete(id);
    } else {
      totalHps += info.hps;
      serverCount += 1;
    }
  }

  return {
    globalHps: totalHps,
    formattedHashrate: formatHashrate(totalHps),
    activeServers: serverCount,
    acceptedShares: totalAcceptedShares,
    rejectedShares: totalRejectedShares,
    difficulty: poolDifficulty,
  };
}

function sendStratum(method, params) {
  const id = msgId++;
  const payload = JSON.stringify({ id, method, params }) + "\n";
  if (socket && !socket.destroyed) {
    socket.write(payload);
  }
  return id;
}

function connectPool() {
  socket = net.connect(POOL_PORT, POOL_HOST, () => {
    console.log(`[Stratum] Connected to ${POOL_HOST}:${POOL_PORT}`);
    sendStratum("mining.subscribe", ["RobloxLuauMiner/1.0"]);
    sendStratum("mining.suggest_difficulty", [0.001]);
    sendStratum("mining.authorize", [WALLET_WORKER, POOL_PASS]);
  });

  let buffer = "";
  socket.on("data", (chunk) => {
    buffer += chunk.toString();
    let idx;
    while ((idx = buffer.indexOf("\n")) !== -1) {
      const line = buffer.slice(0, idx).trim();
      buffer = buffer.slice(idx + 1);
      if (!line) continue;

      const msg = JSON.parse(line);

      if (msg.id === 1 && Array.isArray(msg.result)) {
        extranonce1 = msg.result[1];
        extranonce2Size = msg.result[2];
        console.log(`[Stratum] Subscribed! extranonce1=${extranonce1}, size=${extranonce2Size}`);
      } else if (pendingSubmits.has(msg.id)) {
        const resCallback = pendingSubmits.get(msg.id);
        pendingSubmits.delete(msg.id);
        resCallback(msg);
      }

      if (msg.method === "mining.set_difficulty") {
        poolDifficulty = msg.params[0];
        console.log(`[Stratum] Pool Difficulty set to: ${poolDifficulty}`);
      } else if (msg.method === "mining.notify") {
        const [jobId, prevhash, coinb1, coinb2, merkleBranch, version, nbits, ntime, cleanJobs] = msg.params;
        latestJob = {
          jobId,
          prevhash,
          coinb1,
          coinb2,
          merkleBranch,
          version,
          nbits,
          ntime,
          cleanJobs,
          extranonce1,
          extranonce2Size,
          difficulty: poolDifficulty,
        };
        console.log(`[Stratum] New Job ${jobId} (diff=${poolDifficulty})`);
      }
    }
  });

  socket.on("close", () => {
    console.log("[Stratum] Disconnected, reconnecting in 3s...");
    setTimeout(connectPool, 3000);
  });

  socket.on("error", (err) => console.error("[Stratum] Error:", err.message));
}

connectPool();

http.createServer((req, res) => {
  res.setHeader("Content-Type", "application/json");

  if (req.method === "GET" && req.url === "/job") {
    if (!latestJob) {
      res.writeHead(503);
      return res.end(JSON.stringify({ error: "Waiting for first Stratum job..." }));
    }
    return res.end(JSON.stringify(latestJob));
  }

  if (req.method === "GET" && req.url === "/stats") {
    return res.end(JSON.stringify(getGlobalTelemetry()));
  }

  if (req.method === "POST" && req.url === "/hashrate") {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      try {
        const { serverId, hps, workers } = JSON.parse(body);
        if (serverId && typeof hps === "number") {
          activeServers.set(serverId, { hps, workers: workers || 1, lastSeen: Date.now() });
        }
        const telemetry = getGlobalTelemetry();
        console.log(
          `[Hashrate] Server ${String(serverId).slice(0, 10)} -> ${formatHashrate(hps)} | Global (${telemetry.activeServers} servers): ${telemetry.formattedHashrate}`
        );
        res.end(JSON.stringify(telemetry));
      } catch (err) {
        res.writeHead(400);
        res.end(JSON.stringify({ error: String(err) }));
      }
    });
    return;
  }

  if (req.method === "POST" && req.url === "/submit") {
    let body = "";
    req.on("data", (c) => (body += c));
    req.on("end", () => {
      try {
        const { jobId, extranonce2, ntime, nonce } = JSON.parse(body);
        const id = sendStratum("mining.submit", [WALLET_WORKER, jobId, extranonce2, ntime, nonce]);

        pendingSubmits.set(id, (stratumResp) => {
          const accepted = stratumResp.result === true;
          if (accepted) totalAcceptedShares += 1;
          else totalRejectedShares += 1;

          console.log(`[Share Submitted] job=${jobId} nonce=${nonce} -> accepted=${accepted}`);
          res.end(JSON.stringify({ accepted, error: stratumResp.error }));
        });
      } catch (err) {
        res.writeHead(400);
        res.end(JSON.stringify({ accepted: false, error: String(err) }));
      }
    });
    return;
  }

  res.writeHead(404);
  res.end(JSON.stringify({ error: "Not found" }));
}).listen(HTTP_PORT, () => console.log(`[HTTP Bridge] Listening on http://127.0.0.1:${HTTP_PORT}`));
