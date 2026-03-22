require("dotenv").config();
const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const path = require("path");

const app = express();
const server = http.createServer(app);

const RECALL_API_KEY = process.env.RECALL_API_KEY;
const RECALL_REGION = process.env.RECALL_REGION || "us-east-1";
const PUBLIC_URL = process.env.PUBLIC_URL;
const PORT = process.env.PORT || 3000;

if (!RECALL_API_KEY) {
  console.error("Missing RECALL_API_KEY in .env");
  process.exit(1);
}
if (!PUBLIC_URL) {
  console.error("Missing PUBLIC_URL in .env (needed so recall.ai can reach this server)");
  process.exit(1);
}

// --- WebSocket setup ---
// Two paths: /ws/recall (recall.ai → server) and /ws/client (server → browser)
const wss = new WebSocket.Server({ noServer: true });

// Track all connected browser clients
const browserClients = new Set();

// Track active bots: botId → { meetingUrl, startedAt }
const activeBots = new Map();

server.on("upgrade", (req, socket, head) => {
  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit("connection", ws, req);
  });
});

wss.on("connection", (ws, req) => {
  const url = new URL(req.url, `http://localhost`);

  if (url.pathname === "/ws/recall") {
    // recall.ai is connecting to push transcript events
    console.log("recall.ai WebSocket connected");
    ws.on("message", (data) => {
      let event;
      try {
        event = JSON.parse(data);
      } catch {
        return;
      }
      handleRecallEvent(event);
    });
    ws.on("close", () => console.log("recall.ai WebSocket disconnected"));
  } else if (url.pathname === "/ws/client") {
    // Browser client connecting to receive transcript
    console.log("Browser client connected");
    browserClients.add(ws);

    // Send current bot state immediately on connect
    ws.send(JSON.stringify({ type: "bots", bots: [...activeBots.entries()].map(([id, info]) => ({ id, ...info })) }));

    ws.on("close", () => {
      browserClients.delete(ws);
      console.log("Browser client disconnected");
    });
  }
});

function handleRecallEvent(event) {
  const type = event.event;
  console.log("[recall event]", type);

  if (type === "transcript.data" || type === "transcript.partial_data") {
    const words = event.data?.words ?? event.data?.transcript?.words ?? [];
    const participant = event.data?.participant ?? event.data?.transcript?.speaker;
    console.log("[debug] data keys:", Object.keys(event.data || {}), "words length:", words.length);
    if (!words.length) return;
    const text = words.map((w) => w.text).join(" ");
    const speakerName = (typeof participant === "string" ? participant : participant?.name) || "Unknown";
    const botId = event.data?.bot?.id;
    console.log(`[transcript] ${speakerName}: ${text.slice(0, 80)}`);

    const msg = {
      type: "transcript",
      isFinal: type === "transcript.data",
      text,
      speaker: speakerName,
      botId,
      timestamp: new Date().toISOString(),
    };

    broadcast(msg);
  } else {
    // Forward other events (status changes, participant joins, etc.) as-is
    broadcast({ type: "event", event });
  }
}

function broadcast(msg) {
  const payload = JSON.stringify(msg);
  for (const client of browserClients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  }
}

// --- REST API ---
app.use(express.json());
app.use(express.static(path.join(__dirname, "public")));

// Start a bot for a given meeting URL
app.post("/api/start", async (req, res) => {
  const { meetingUrl, botName } = req.body;
  if (!meetingUrl) {
    return res.status(400).json({ error: "meetingUrl is required" });
  }

  const wsUrl = PUBLIC_URL.replace(/^https/, "wss").replace(/^http/, "ws") + "/ws/recall";

  const body = {
    meeting_url: meetingUrl,
    bot_name: botName || "Transcript Bot",
    recording_config: {
      transcript: {
        provider: {
          recallai_streaming: {},
        },
      },
      realtime_endpoints: [
        {
          type: "websocket",
          url: wsUrl,
          events: ["transcript.data", "transcript.partial_data"],
        },
      ],
    },
  };

  try {
    const response = await fetch(`https://${RECALL_REGION}.recall.ai/api/v1/bot/`, {
      method: "POST",
      headers: {
        Authorization: `Token ${RECALL_API_KEY}`,
        "Content-Type": "application/json",
      },
      body: JSON.stringify(body),
    });

    const data = await response.json();

    if (!response.ok) {
      console.error("recall.ai error:", data);
      return res.status(response.status).json({ error: data });
    }

    const botId = data.id;
    activeBots.set(botId, { meetingUrl, botName: botName || "Transcript Bot", startedAt: new Date().toISOString() });

    // Notify all browser clients that a new bot was created
    broadcast({ type: "bot_created", botId, meetingUrl });

    console.log(`Bot created: ${botId} for ${meetingUrl}`);
    res.json({ botId, status: "joining" });
  } catch (err) {
    console.error("Failed to create bot:", err);
    res.status(500).json({ error: "Failed to create bot" });
  }
});

// Stop a bot
app.post("/api/stop/:botId", async (req, res) => {
  const { botId } = req.params;

  try {
    const response = await fetch(`https://${RECALL_REGION}.recall.ai/api/v1/bot/${botId}/leave_call/`, {
      method: "POST",
      headers: { Authorization: `Token ${RECALL_API_KEY}` },
    });

    if (!response.ok) {
      const data = await response.json();
      return res.status(response.status).json({ error: data });
    }

    activeBots.delete(botId);
    broadcast({ type: "bot_stopped", botId });
    res.json({ status: "stopping" });
  } catch (err) {
    console.error("Failed to stop bot:", err);
    res.status(500).json({ error: "Failed to stop bot" });
  }
});

// Webhook endpoint — recall.ai POSTs transcript events here
app.post("/webhook/transcript", (req, res) => {
  console.log("WEBHOOK HIT - event:", req.body?.event, "| body keys:", Object.keys(req.body || {}));
  res.sendStatus(200);
  handleRecallEvent(req.body);
});

// Test endpoint — sends a fake transcript to all browser clients
app.post("/api/test", (req, res) => {
  broadcast({
    type: "transcript",
    isFinal: true,
    text: "This is a test transcript message.",
    speaker: "Test Speaker",
    botId: "test",
    timestamp: new Date().toISOString(),
  });
  res.json({ ok: true });
});

// Get bot status from recall.ai
app.get("/api/status/:botId", async (req, res) => {
  const { botId } = req.params;

  try {
    const response = await fetch(`https://${RECALL_REGION}.recall.ai/api/v1/bot/${botId}/`, {
      headers: { Authorization: `Token ${RECALL_API_KEY}` },
    });
    const data = await response.json();
    res.json(data);
  } catch (err) {
    res.status(500).json({ error: "Failed to get bot status" });
  }
});

server.listen(PORT, () => {
  console.log(`Server running at http://localhost:${PORT}`);
  console.log(`recall.ai will connect to: ${PUBLIC_URL}/ws/recall`);
});
