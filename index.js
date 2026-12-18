import { connect } from "cloudflare:sockets";

export default {
  fetch(req, env) {
    if (req.headers.get("Upgrade") !== "websocket") {
      return new Response(null, { status: 426 });
    }
    const { 0: client, 1: server } = new WebSocketPair();
    const readable = createReadable(req, server);
    (async () => {
      try {
        const { port, address, rest } = await parse(
          readable,
          Uint8Array.fromHex(env.UUID.replace(/-/g, "")),
        );
        await handle(address, port, rest, server, readable, env.PROXY_HOST);
      } catch {
      } finally {
        server.close();
      }
    })();
    return new Response(null, { status: 101, webSocket: client });
  },
};

function createReadable(req, ws) {
  ws.binaryType = "arraybuffer";
  ws.accept();
  const ac = new AbortController();
  return new ReadableStream({
    start(controller) {
      const earlyData = req.headers.get("Sec-WebSocket-Protocol");
      earlyData &&
        controller.enqueue(
          Uint8Array.fromBase64(earlyData, { alphabet: "base64url" }),
        );
      const close = (err) => {
        ac.abort();
        err ? controller.error(err) : controller.close();
      };
      ws.addEventListener(
        "message",
        (event) => controller.enqueue(new Uint8Array(event.data)),
        { signal: ac.signal },
      );
      ws.addEventListener("close", () => close(), { signal: ac.signal });
      ws.addEventListener("error", close, { signal: ac.signal });
    },
    cancel() {
      ac.abort();
      ws.close();
    },
  });
}

async function parse(readable, uuid) {
  const reader = readable.getReader();
  let buf = new Uint8Array(0);
  const read = async (n) => {
    while (buf.length < n) {
      const { value } = await reader.read();
      if (!value) throw new Error();
      const next = new Uint8Array(buf.length + value.length);
      next.set(buf);
      next.set(value, buf.length);
      buf = next;
    }
  };
  await read(22);
  let offset = 0;
  if (buf[offset++] || !uuid.every((b, i) => b === buf[offset + i])) {
    throw new Error();
  }
  offset += 16;
  await read((offset += 1 + buf[offset]) + 4);
  if (buf[offset++] !== 1) throw new Error();
  const port = (buf[offset++] << 8) | buf[offset++];
  let address;
  switch (buf[offset++]) {
    case 1:
      await read(offset + 4);
      address = buf.subarray(offset, (offset += 4)).join(".");
      break;
    case 2:
      await read(offset + 1);
      await read(offset + 1 + buf[offset]);
      address = String.fromCharCode(
        ...buf.subarray(offset + 1, (offset += 1 + buf[offset])),
      );
      break;
    case 3:
      await read(offset + 16);
      address = Array.from({ length: 8 }, () =>
        ((buf[offset++] << 8) | buf[offset++]).toString(16),
      ).join(":");
      break;
    default:
      throw new Error();
  }
  reader.releaseLock();
  return { port, address, rest: buf.subarray(offset) };
}

async function handle(hostname, port, chunk, ws, readable, proxyHost) {
  const socket = connect({ hostname, port });
  if (chunk.length) {
    const writer = socket.writable.getWriter();
    await writer.write(chunk);
    writer.releaseLock();
  }
  const reader = socket.readable.getReader();
  const readPromise = reader.read();
  try {
    await Promise.race([
      readPromise,
      new Promise((resolve) => setTimeout(resolve, 200)),
    ]);
  } catch {
    reader.releaseLock();
    socket.close();
    if (proxyHost) return proxy(proxyHost, ws, chunk, readable);
    return;
  }
  ws.send(new Uint8Array(2));
  readable.pipeTo(socket.writable).catch(Function.prototype);
  const { value } = await readPromise;
  reader.releaseLock();
  if (value) {
    ws.send(value);
    await socket.readable.pipeTo(
      new WritableStream({ write: (data) => ws.send(data) }),
    );
  }
}

async function proxy(host, ws, chunk, readable) {
  const resp = await fetch(`https://${host}`, {
    headers: { Upgrade: "websocket" },
  });
  const proxyWs = resp.webSocket;
  if (!proxyWs) return;
  try {
    proxyWs.accept();
    proxyWs.binaryType = "arraybuffer";
    ws.send(new Uint8Array(2));
    chunk.length && proxyWs.send(chunk);
    const close = () => proxyWs.close();
    readable
      .pipeTo(
        new WritableStream({
          write: (chunk) => proxyWs.send(chunk),
          close,
          abort: close,
        }),
      )
      .catch(Function.prototype);
    await new Promise((resolve, reject) => {
      proxyWs.addEventListener("message", (event) => ws.send(event.data));
      proxyWs.addEventListener("close", resolve);
      proxyWs.addEventListener("error", reject);
    });
  } finally {
    proxyWs.close();
  }
};
