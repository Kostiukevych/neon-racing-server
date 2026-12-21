export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const corsHeaders = {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type",
    };

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders });
    }

    if (url.pathname === "/health") {
      return new Response(JSON.stringify({ ok: true, service: "neon-racing-server" }), {
        headers: { "Content-Type": "application/json", ...corsHeaders },
      });
    }

    if (url.pathname !== "/ws") {
      return new Response("Neon Racing Server is running. Connect via /ws", {
        status: 200,
        headers: corsHeaders,
      });
    }

    const upgradeHeader = request.headers.get("Upgrade");
    if (!upgradeHeader || upgradeHeader.toLowerCase() !== "websocket") {
      return new Response("Expected WebSocket upgrade", { status: 426, headers: corsHeaders });
    }

    if (!env.GAME_ROOM) {
      return new Response(
        JSON.stringify({
          error: "Missing GAME_ROOM Durable Object binding",
          hint: "Bind Durable Object class GameRoom to GAME_ROOM and add a migration.",
        }),
        { status: 500, headers: { "Content-Type": "application/json", ...corsHeaders } }
      );
    }

    const requestedRoom = url.searchParams.get("room");
    const roomId = await findAvailableRoom(env, requestedRoom);

    // Передаём реальное имя комнаты в Durable Object
    url.searchParams.set("room", roomId);
    const stub = env.GAME_ROOM.get(env.GAME_ROOM.idFromName(roomId));
    return stub.fetch(new Request(url.toString(), request));
  },
};

const MAX_ROOMS_TO_CHECK = 10; // лимит подзапросов бесплатного плана — 50

async function findAvailableRoom(env, requestedRoom) {
  const candidates = [];
  if (requestedRoom && /^room-\d+$/i.test(requestedRoom)) {
    candidates.push(requestedRoom.toLowerCase());
  }
  for (let i = 1; i <= MAX_ROOMS_TO_CHECK; i++) {
    const name = `room-${i}`;
    if (!candidates.includes(name)) candidates.push(name);
  }

  for (const roomName of candidates) {
    const id = env.GAME_ROOM.idFromName(roomName);
    const stub = env.GAME_ROOM.get(id);
    const res = await stub.fetch("https://internal/status");
    if (res.ok) {
      const status = await res.json();
      if (status.players < 2) {
        return roomName;
      }
    }
  }

  return `room-${Date.now()}`;
}

export class GameRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.sessions = new Map(); // playerId -> { ws, lastSeen, state }
    this.maxPlayers = 2;
  }

  async fetch(request) {
    const url = new URL(request.url);

    if (url.pathname === "/status") {
      this.cleanupStaleSessions();
      return new Response(
        JSON.stringify({
          players: this.sessions.size,
          maxPlayers: this.maxPlayers,
          full: this.sessions.size >= this.maxPlayers,
        }),
        { headers: { "Content-Type": "application/json" } }
      );
    }

    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("GameRoom Durable Object", { status: 200 });
    }

    this.cleanupStaleSessions();
    if (this.sessions.size >= this.maxPlayers) {
      return new Response("Room is full (max 2 real players)", { status: 429 });
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    const playerId = crypto.randomUUID().slice(0, 8);
    const roomName = url.searchParams.get("room") || "auto";

    server.accept();
    this.sessions.set(playerId, {
      ws: server,
      lastSeen: Date.now(),
      state: null,
    });

    server.send(
      JSON.stringify({
        type: "welcome",
        playerId,
        room: roomName,
        playersCount: this.sessions.size,
        maxPlayers: this.maxPlayers,
        npcManagedLocally: true,
      })
    );

    this.broadcast(
      {
        type: "player_joined",
        playerId,
        playersCount: this.sessions.size,
      },
      playerId
    );

    server.addEventListener("message", (event) => {
      const session = this.sessions.get(playerId);
      if (!session) return;
      session.lastSeen = Date.now();

      try {
        const data = JSON.parse(event.data);
        if (data.type === "ping") {
          server.send(JSON.stringify({ type: "pong", t: Date.now() }));
          return;
        }
        if (data.type === "state") {
          session.state = data;
          this.broadcast(
            {
              type: "state",
              playerId,
              payload: data,
            },
            playerId
          );
        }
      } catch {
        // Игнорируем некорректный JSON, чтобы не ронять комнату
      }
    });

    const handleDisconnect = () => {
      if (!this.sessions.has(playerId)) return;
      this.sessions.delete(playerId);
      this.broadcast({
        type: "player_left",
        playerId,
        playersCount: this.sessions.size,
      });
    };

    server.addEventListener("close", handleDisconnect);
    server.addEventListener("error", handleDisconnect);

    return new Response(null, { status: 101, webSocket: client });
  }

  cleanupStaleSessions() {
    const now = Date.now();
    const timeoutMs = 45_000;
    for (const [id, session] of this.sessions.entries()) {
      if (now - session.lastSeen > timeoutMs) {
        try {
          session.ws.close(1000, "Timeout");
        } catch {}
        this.sessions.delete(id);
        this.broadcast({
          type: "player_left",
          playerId: id,
          playersCount: this.sessions.size,
        });
      }
    }
  }

  broadcast(message, excludePlayerId = null) {
    const text = JSON.stringify(message);
    for (const [id, session] of this.sessions.entries()) {
      if (id === excludePlayerId) continue;
      try {
        session.ws.send(text);
      } catch {
        this.sessions.delete(id);
      }
    }
  }
}
