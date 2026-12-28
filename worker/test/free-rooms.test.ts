import { SELF, env, fetchMock, runDurableObjectAlarm, runInDurableObject } from "cloudflare:test";
import { afterEach, beforeEach, expect, it, vi } from "vitest";

import { WORLD_LOAD, WORLD_SAVE, WORLD_SAVE_ACK, encodeStateSet } from "../src/proto/v1";
import { SYS_COMMAND_ADD_PEER, buildRelayPacket, connect, parseSysPeerPacket, readPeerId, stubCheck } from "./helpers";

const game = () => ({ u: crypto.randomUUID(), g: "game", rid: crypto.randomUUID(), stub: false });
const minute = 60_000;
const start = Date.UTC(2030, 0, 1);

beforeEach(() => {
  fetchMock.activate();
  fetchMock.disableNetConnect();
  vi.useFakeTimers({ toFake: ["Date"] });
  vi.setSystemTime(start);
});

afterEach(() => {
  vi.useRealTimers();
});

const account = (u: string) => env.ROOM.getByName(JSON.stringify([u]));

function free(u: string, times: number, freeMinutes = 600) {
  fetchMock.get(env.ZIVA_API_BASE)
    .intercept({ method: "GET", path: `/api/multiplayer/check?u=${u}&freeRooms=2` })
    .reply(200, { allowed: true, reason: "ok", freeMinutes })
    .times(times);
}

it("locks the free cap through upgrade until the room empties, then opens paid", async () => {
  const opts = game();
  free(opts.u, 5);
  const players = await Promise.all(Array.from({ length: 4 }, () => connect(opts)));
  expect(new Set(await Promise.all(players.map(readPeerId))).size).toBe(4);
  expect((await (await connect(opts)).closed).reason).toContain("four players");
  stubCheck(opts.u, true, 1, "ok");
  expect((await (await connect(opts)).closed).reason).toContain("four players");
  for (const player of players) player.ws.close(1000, "done");
  await Promise.all(players.map(p => p.closed));
  const paid = await Promise.all(Array.from({ length: 5 }, () => connect(opts)));
  expect(new Set(await Promise.all(paid.map(readPeerId))).size).toBe(5);
  for (const player of paid) player.ws.close();
});

it("does not restart a free session for a paid continuation that arrives after the last exit", async () => {
  const opts = game();
  free(opts.u, 1);
  const host = await connect(opts);
  await readPeerId(host);
  const room = account(opts.u);
  expect(await room.hasRoom(opts.g, opts.rid)).toBe(true);
  host.ws.close(1000, "done");
  await host.closed;

  const response = await room.fetch("http://relay.test/r/" + opts.rid, {
    headers: {
      Upgrade: "websocket", "X-Ziva-Sub": opts.u, "X-Ziva-Game": opts.g,
      "X-Ziva-Rid": opts.rid, "X-Ziva-Free-Minutes": "0", "X-Ziva-Resume": "true",
    },
  });
  const ws = response.webSocket!;
  const closed = new Promise<string>(resolve => ws.addEventListener("close", e => resolve(e.reason)));
  ws.accept();
  expect(await closed).toContain("reload the link");
  expect(await room.hasRoom(opts.g, opts.rid)).toBe(false);
});

it("serializes competing games and limits attempts across games", async () => {
  const opts = game();
  free(opts.u, 32);
  const attempts = await Promise.all([connect(opts), connect({ ...opts, g: "other" })]);
  const loser = await Promise.race(attempts.map((c, i) => c.closed.then(() => i)));
  expect((await attempts[loser].closed).reason).toContain("another free room");
  const winner = attempts[1 - loser];
  expect(await readPeerId(winner)).toBe(2);
  for (let i = 2; i < 30; i++) {
    const denied = await connect({ ...opts, g: "different" });
    expect((await denied.closed).reason).toContain("another free room");
  }
  expect((await (await connect({ ...opts, g: "final" })).closed).reason).toContain("Too many");
  winner.ws.close(1000, "done");
  await winner.closed;
  vi.setSystemTime(start + minute);
  const fresh = await connect({ ...opts, g: "final" });
  expect(await readPeerId(fresh)).toBe(2);
  fresh.ws.close();
});

it("closes a silent free room at 15 minutes and stops charging", async () => {
  const opts = game();
  free(opts.u, 1);
  const host = await connect(opts);
  await readPeerId(host);
  const room = account(opts.u);
  vi.setSystemTime(start + 14 * minute);
  await runDurableObjectAlarm(room);
  expect(await room.hasRoom(opts.g, opts.rid)).toBe(true);
  vi.setSystemTime(start + 15 * minute);
  await runDurableObjectAlarm(room);
  expect(await room.hasRoom(opts.g, opts.rid)).toBe(false);
  expect(await host.closed).toEqual({
    code: 1008, reason: "This free room closed after 15 quiet minutes. Reload to play again.",
  });
  vi.setSystemTime(start + 30 * minute);
  expect(await runDurableObjectAlarm(room)).toBe(false);
  expect(await room.exhausted(16)).toBe(false);
  expect(await room.exhausted(15)).toBe(true);
});

it("one guest message keeps the whole free room open", async () => {
  const opts = game();
  free(opts.u, 2);
  const host = await connect(opts);
  const guest = await connect(opts);
  await Promise.all([readPeerId(host), readPeerId(guest), host.next(), guest.next()]);
  vi.setSystemTime(start + 14 * minute);
  guest.ws.send(buildRelayPacket(0, new Uint8Array([1])));
  expect((await host.next()).length).toBe(7);
  vi.setSystemTime(start + 15 * minute);
  await runDurableObjectAlarm(account(opts.u));
  expect(await account(opts.u).hasRoom(opts.g, opts.rid)).toBe(true);
  host.ws.close();
  guest.ws.close();
});

it("leaves quiet paid rooms connected", async () => {
  const opts = game();
  const host = await connect({ ...opts, stub: true });
  await readPeerId(host);
  const room = env.ROOM.getByName(host.key);
  vi.setSystemTime(start + 30 * minute);
  await runInDurableObject(room, instance => instance.alarm());
  expect(await room.hasRoom(opts.g, opts.rid)).toBe(true);
  host.ws.close();
});

it("warns, ends idle sessions at 600 minutes and resets in UTC", async () => {
  const limit = 600;
  const opts = game();
  free(opts.u, 5, limit);
  const room = account(opts.u);
  await runInDurableObject(room, (_, state) => {
    state.storage.kv.put("usage", { month: "2030-01", used: limit - 3, until: start });
  });
  const c = await connect({ ...opts, notices: "1" });
  const plain = await connect({ ...opts, notices: "0" });
  await Promise.all([readPeerId(c),readPeerId(plain),c.next(),plain.next()]);
  vi.setSystemTime(start + minute);
  await runDurableObjectAlarm(room);
  expect(new TextDecoder().decode(await c.next())).toBe("ziva:two-minutes");
  c.ws.send(buildRelayPacket(0, new Uint8Array([1])));
  expect((await plain.next()).length).toBe(7);
  vi.setSystemTime(start + 2 * minute);
  await runDurableObjectAlarm(room);
  vi.setSystemTime(start + 3 * minute);
  await runDurableObjectAlarm(room);
  for (const socket of [c, plain, await connect(opts)]) {
    expect((await socket.closed).reason).toContain("out of free room time");
  }
  const check = await SELF.fetch(`http://relay.test/diagnose?u=${opts.u}&g=ziva-editor`, {
    headers: { "CF-Connecting-IP": "192.0.2.62" },
  });
  expect(await check.json()).toMatchObject({ok:false,reason:"free_minutes_exhausted"});
  vi.setSystemTime(Date.UTC(2030,1,1));
  const fresh = await connect(opts);
  expect(await readPeerId(fresh)).toBe(2);
  fresh.ws.close();
});

it("blocks traffic at exhaustion before a late alarm", async () => {
  const opts = game();
  free(opts.u, 1, 1);
  const c = await connect(opts);
  await readPeerId(c);
  vi.setSystemTime(start + minute);
  c.ws.send(buildRelayPacket(0,new Uint8Array([1])));
  expect((await c.closed).reason).toContain("out of free room time");
});

it("refuses a downgraded join until the paid room empties and preserves the saved world", async () => {
  const opts = game();
  const paid = await connect({ ...opts, stub: true });
  await readPeerId(paid);
  paid.ws.send(new Uint8Array([WORLD_SAVE, 42]));
  expect((await paid.next())[0]).toBe(WORLD_SAVE_ACK);

  vi.setSystemTime(start + 2 * minute);
  free(opts.u, 3);
  const stale = await connect(opts);
  await readPeerId(stale);
  stale.ws.close(1000, "done");
  await stale.closed;
  const denied = await connect(opts);
  expect((await denied.closed).reason).toContain("paid room");
  paid.ws.close(1000, "done");
  await paid.closed;

  const a = await connect(opts);
  expect(await readPeerId(a)).toBe(2);
  const other = crypto.randomUUID();
  free(other, 1);
  const b = await connect({ ...opts, u: other });
  expect(await readPeerId(b)).toBe(2);
  a.ws.send(new Uint8Array([WORLD_SAVE, 13]));
  b.ws.send(encodeStateSet("turn", new Uint8Array([3])));
  for (const c of [a, b]) expect((await c.closed).reason).toContain("requires Pro");
  const second = await connect({ ...opts, stub: true });
  await readPeerId(second);
  expect(await second.next()).toEqual(new Uint8Array([WORLD_LOAD, 42]));
  second.ws.close();
});

it("ignores the old host's delayed close after restarting the same link", async () => {
  const opts = game();
  free(opts.u, 3);
  const old = await connect(opts);
  expect(await readPeerId(old)).toBe(2);
  const room = account(opts.u);
  const saved = await runInDurableObject(room, (_, state) => state.getWebSockets()[0].deserializeAttachment());
  old.ws.close(1000, "done");
  await old.closed;
  const host = await connect(opts);
  expect(await readPeerId(host)).toBe(2);
  await runInDurableObject(room, async instance => {
    const [client, departed] = Object.values(new WebSocketPair());
    departed.accept();
    departed.serializeAttachment(saved);
    await instance.webSocketClose(departed, 1000, "late", true);
    client.accept();
    client.close();
  });
  const guest = await connect(opts);
  const id = await readPeerId(guest);
  expect(parseSysPeerPacket(await host.next(), SYS_COMMAND_ADD_PEER)).toBe(id);
  host.ws.close();
  guest.ws.close();
});

it("charges delayed occupied minutes without charging an empty gap", async () => {
  const opts = game();
  free(opts.u, 3, 3);
  const first = await connect(opts);
  await readPeerId(first);
  first.ws.close(1000, "done");
  await first.closed;
  vi.setSystemTime(start + 10 * minute);
  const second = await connect(opts);
  await readPeerId(second);
  vi.setSystemTime(start + 12 * minute);
  await runDurableObjectAlarm(account(opts.u));
  expect((await second.closed).reason).toContain("out of free room time");
  expect((await (await connect(opts)).closed).reason).toContain("out of free room time");
});

it.each([
  [0, "ok"], [1.5, "ok"], ["600", "ok"], [600, "pro_required"],
])("rejects invalid allowance %j / %s without caching it", async (freeMinutes, reason) => {
  const opts = game();
  fetchMock.get(env.ZIVA_API_BASE)
    .intercept({ method: "GET", path: `/api/multiplayer/check?u=${opts.u}&freeRooms=2` })
    .reply(200, { allowed: true, reason, freeMinutes });
  expect((await (await connect(opts)).closed).reason).toBe("not_allowed");
  stubCheck(opts.u, false, 1, "pro_required");
  expect((await (await connect(opts)).closed).reason).toBe("pro_required");
});

it("accepts 120 messages and 32 KiB, then closes on the first excess of either limit", async () => {
  const opts = game();
  free(opts.u, 2);
  const a = await connect(opts);
  const b = await connect(opts);
  await Promise.all([readPeerId(a), readPeerId(b)]);
  await Promise.all([a.next(), b.next()]);
  const packet = buildRelayPacket(0, new Uint8Array([1]));
  for (let i = 0; i < 120; i++) a.ws.send(packet);
  for (let i = 0; i < 120; i++) await b.next(3000);
  b.ws.send(buildRelayPacket(0, new Uint8Array(32768 - 6)));
  expect((await a.next(3000)).length).toBe(32768);
  a.ws.send(packet);
  b.ws.send(packet);
  await Promise.all([a.closed, b.closed]);
  for (const player of [a, b]) {
    expect((await player.closed).reason).toContain("120 messages");
  }
});
