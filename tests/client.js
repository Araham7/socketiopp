// Driven by test_socketiopp: uses the official socket.io-client against the socketiopp server and prints a JSON report.
const { io } = require(process.env.SIO_CLIENT || "socket.io-client");
const URL = process.argv[2];
const R = {};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const opts = (extra) => Object.assign({ transports: ["websocket"], reconnection: false, forceNew: true }, extra);

function connect(nsp, o) {
  return new Promise((resolve) => {
    const s = io(URL + nsp, opts(o));
    const got = {};
    s.onAny((ev, ...args) => { (got[ev] = got[ev] || []).push(args); });
    s.on("connect", () => resolve({ s, got, ok: true }));
    s.on("connect_error", (e) => resolve({ s, got, ok: false, err: { message: e.message, data: e.data } }));
  });
}

(async () => {
  try {
    const A = await connect("/", { auth: { token: "secret", user: "asha" }, query: { room: "a" } });
    const B = await connect("/", { auth: { token: "secret", user: "ravi" }, query: { room: "a" } });
    const C = await connect("/", { auth: { token: "secret", user: "priya" }, query: { room: "b" } });
    await sleep(150);
    R.connected = [A.ok, B.ok, C.ok];
    R.welcome = A.got.welcome && A.got.welcome[0][0];
    R.idMatches = R.welcome && R.welcome.id === A.s.id;

    R.echo = await A.s.timeout(2000).emitWithAck("echo", { n: 1, s: "hi", arr: [1, 2] });
    R.sum = await A.s.timeout(2000).emitWithAck("sum", [2, 40]);
    R.coro = await A.s.timeout(2000).emitWithAck("coro", "x");
    R.multi = await A.s.timeout(2000).emitWithAck("multi");

    A.s.emit("room-msg", { text: "for room a" });
    A.s.emit("everyone", "hello all");
    await sleep(200);
    R.roomB = B.got["room-msg"] || null;
    R.roomA = A.got["room-msg"] || null;
    R.roomC = C.got["room-msg"] || null;
    R.everyone = [A, B, C].map((x) => (x.got.everyone || []).length);

    A.s.on("question", (q, cb) => cb(q.q === "2+2" ? 4 : -1));
    A.s.emit("ask-client");
    await sleep(300);
    R.answer = A.got["answer-received"] && A.got["answer-received"][0][0];

    C.s.emit("trigger-cpp");
    await sleep(300);
    R.fromCpp = [A, B, C].map((x) => (x.got["from-cpp"] ? x.got["from-cpp"][0][0] : null));

    const bad = await connect("/", { auth: { token: "nope" } });
    R.badAuth = { ok: bad.ok, err: bad.err };
    bad.s.close();

    const admin = await connect("/admin", { auth: { token: "secret", role: "admin" } });
    await sleep(100);
    R.admin = { ok: admin.ok, hello: admin.got["admin-hello"] && admin.got["admin-hello"][0][0] };
    const notAdmin = await connect("/admin", { auth: { token: "secret", role: "user" } });
    R.notAdmin = { ok: notAdmin.ok, message: notAdmin.err && notAdmin.err.message };
    notAdmin.s.close();
    const nowhere = await connect("/nope", { auth: { token: "secret" } });
    R.badNsp = { ok: nowhere.ok, message: nowhere.err && nowhere.err.message };
    nowhere.s.close();

    R.count = await A.s.timeout(2000).emitWithAck("count");

    const kicked = new Promise((resolve) => B.s.on("disconnect", (reason) => resolve(reason)));
    B.s.emit("kick-me");
    R.kickReason = await Promise.race([kicked, sleep(2000).then(() => "timeout")]);

    admin.s.close();
    A.s.close();
    C.s.close();
    await sleep(300);
  } catch (e) {
    R.error = String(e && e.stack || e);
  }
  console.log("REPORT " + JSON.stringify(R));
  process.exit(0);
})();
