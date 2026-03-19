import { pack, unpack } from "msgpackr";
import { Request } from "zeromq";

function nowISO(): string {
  return new Date().toISOString().replace(/(\.\d{3})\d*Z/, "$1Z");
}

function envOr(key: string, fallback: string): string {
  return process.env[key] ?? fallback;
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

function mkRequest(action: string, clientID: string, extra: Record<string, unknown> = {}): Record<string, unknown> {
  return { version: 1, type: "request", action, timestamp: nowISO(), client_id: clientID, ...extra };
}

async function sendRecv(sock: Request, req: Record<string, unknown>, clientID: string): Promise<Record<string, unknown>> {
  console.log(`[CLIENT:${clientID}] SEND`, req);
  await sock.send(pack(req));
  const [rawRep] = await sock.receive();
  const rep = unpack(rawRep) as Record<string, unknown>;
  console.log(`[CLIENT:${clientID}] RECV`, rep);
  return rep;
}

async function main() {
  const clientID = envOr("CLIENT_ID", "client_ts_1");
  const username  = envOr("USERNAME", "bot_typescript");
  const addr      = envOr("REQUEST_ADDR", "tcp://broker:5555");
  const channel   = envOr("CHANNEL_TO_CREATE", "ts");

  await sleep(3000);

  const sock = new Request();
  await sock.connect(addr);
  console.log(`[CLIENT:${clientID}] connected=${addr}`);

  // Login com retry
  let logged = false;
  for (let i = 1; i <= 5; i++) {
    const rep = await sendRecv(sock, mkRequest("login", clientID, { username }), clientID);
    if (rep["status"] === "ok") { logged = true; break; }
    console.log(`[CLIENT:${clientID}] login retry=${i}`);
    await sleep(500);
  }
  if (!logged) {
    console.log(`[CLIENT:${clientID}] login failed after 5 attempts`);
    process.exit(1);
  }

  // Listar canais
  const repList = await sendRecv(sock, mkRequest("list_channels", clientID), clientID);
  const channels: string[] = repList["status"] === "ok"
    ? ((repList["channels"] as unknown[]) ?? []).map(String)
    : [];

  // Criar canal se não existir
  if (channels.includes(channel)) {
    console.log(`[CLIENT:${clientID}] channel '${channel}' already exists`);
  } else {
    await sendRecv(sock, mkRequest("create_channel", clientID, { channel }), clientID);
  }

  console.log(`[CLIENT:${clientID}] done`);
  process.exit(0);
}

main().catch(err => { console.error(err); process.exit(1); });
