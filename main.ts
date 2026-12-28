// RAT: SMENA VIP — Zero-dependency HTTPS/WSS (port 443) Co-op Relay for Deno Deploy
// Uses native Deno.upgradeWebSocket + BroadcastChannel for cross-isolate room sync.

interface ClientEntry {
  socket: WebSocket;
  cid: string;
  room: string;
}

const roomSockets = new Map<string, Set<ClientEntry>>();
const roomChannels = new Map<string, BroadcastChannel>();

function getRoomSet(room: string): Set<ClientEntry> {
  let set = roomSockets.get(room);
  if (!set) {
    set = new Set();
    roomSockets.set(room, set);
  }
  return set;
}

function getRoomChannel(room: string): BroadcastChannel {
  let ch = roomChannels.get(room);
  if (!ch) {
    ch = new BroadcastChannel(`rat_shift_room_${room}`);
    ch.onmessage = (ev) => {
      const payload = ev.data as { fromCid: string; raw: string };
      if (!payload || typeof payload.raw !== "string") return;
      const set = roomSockets.get(room);
      if (!set) return;
      for (const c of set) {
        if (c.cid !== payload.fromCid && c.socket.readyState === WebSocket.OPEN) {
          try {
            c.socket.send(payload.raw);
          } catch {
            // ignore broken socket
          }
        }
      }
    };
    roomChannels.set(room, ch);
  }
  return ch;
}

function cleanupRoomIfEmpty(room: string) {
  const set = roomSockets.get(room);
  if (set && set.size === 0) {
    roomSockets.delete(room);
    const ch = roomChannels.get(room);
    if (ch) {
      ch.close();
      roomChannels.delete(room);
    }
  }
}

function broadcastRoom(room: string, fromCid: string, raw: string) {
  const set = roomSockets.get(room);
  if (set) {
    for (const c of set) {
      if (c.cid !== fromCid && c.socket.readyState === WebSocket.OPEN) {
        try {
          c.socket.send(raw);
        } catch {
          // ignore
        }
      }
    }
  }
  const ch = roomChannels.get(room);
  if (ch) {
    ch.postMessage({ fromCid, raw });
  }
}

Deno.serve((req: Request) => {
  const url = new URL(req.url);

  if (req.headers.get("upgrade")?.toLowerCase() !== "websocket") {
    return new Response(
      JSON.stringify({
        ok: true,
        service: "rat-shift-vip-relay",
        activeRooms: roomSockets.size,
      }),
      {
        status: 200,
        headers: {
          "content-type": "application/json",
          "access-control-allow-origin": "*",
        },
      },
    );
  }

  const rawRoom = (url.searchParams.get("room") || "0000")
    .toUpperCase()
    .replace(/[^A-Z0-9_-]/g, "")
    .slice(0, 12);
  const room = rawRoom || "0000";
  const pidParam = Number(url.searchParams.get("pid") || "0");

  const { socket, response } = Deno.upgradeWebSocket(req);
  const entry: ClientEntry = {
    socket,
    cid: crypto.randomUUID(),
    room,
  };

  socket.onopen = () => {
    getRoomSet(room).add(entry);
    getRoomChannel(room);
    try {
      socket.send(JSON.stringify({ t: "welcome", room, cid: entry.cid }));
    } catch {
      // ignore
    }
  };

  socket.onmessage = (ev) => {
    if (typeof ev.data !== "string") return;
    if (ev.data.length > 65536) return;
    if (ev.data === "ping") {
      try {
        socket.send("pong");
      } catch {
        // ignore
      }
      return;
    }
    broadcastRoom(room, entry.cid, ev.data);
  };

  const onDrop = () => {
    const set = roomSockets.get(room);
    if (set) {
      set.delete(entry);
    }
    if (pidParam > 0) {
      broadcastRoom(
        room,
        entry.cid,
        JSON.stringify({ t: "peer_left", pid: pidParam }),
      );
    }
    cleanupRoomIfEmpty(room);
  };

  socket.onclose = onDrop;
  socket.onerror = onDrop;

  return response;
});
