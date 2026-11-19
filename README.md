# socketiopp ⚡: C++ ke liye Socket.IO server

> **Note:** socketiopp, [Socket.IO](https://socket.io) se inspired hai aur uske jaisa API deta hai. Ye us project ka official package nahi hai, na hi uske maintainers se juda hai. (pehle iska naam **Taar** tha.)

socketiopp ek C++20 realtime server hai jo Drogon pe chalta hai. Ye **asli Socket.IO protocol** (Socket.IO v5 / Engine.IO v4) bolta hai, isliye official `socket.io-client` (browser, React, React Native, Node, Python, ...) bina kisi badlaav ke seedha connect ho jaata hai.

**Naam:** package/repo **`socketiopp`**, C++ namespace **`socketio::`**, header **`<socketio/socketio.hpp>`**, CMake target **`socketiopp::socketiopp`**.


```js
// frontend (React / browser): bas transports: ["websocket"] lagana hai
import { io } from "socket.io-client";
const socket = io("http://localhost:3000", { transports: ["websocket"], auth: { token } });
socket.emit("chat", { text: "namaste" });
socket.on("chat", (msg) => console.log(msg));
```

```cpp
// backend (C++)
#include <socketio/socketio.hpp>

socketio::Server io;
io.on("connection", [&io](socketio::Socket s) {
    s.on("chat", [&io](const socketio::Json &msg) { io.emit("chat", msg); });
});
io.attach();                         // phir drogon::app().run() ya express app.listen(...)
```

Ye Nevla, Express++, axiospp aur nodemailerpp ki tarah ek alag project hai. Ise sirf Drogon chahiye.

## socket.io (Node) → socketiopp cheat sheet

| socket.io server (Node) | socketiopp (C++) |
|---|---|
| `const io = new Server(httpServer)` | `socketio::Server io;` → `io.attach();` |
| `io.on("connection", (socket) => ...)` | `io.on("connection", [](socketio::Socket s) { ... });` |
| `socket.on("ev", (data) => ...)` | `s.on("ev", [](const socketio::Json &data) { ... });` |
| `socket.on("ev", (data, cb) => cb(x))` | `s.on("ev", [](const socketio::Json &data, socketio::Ack ack) { ack(x); });` |
| `async (data) => { await ... }` | `[](const socketio::Json &d) -> socketio::Task<> { co_await ...; }` |
| `socket.emit("ev", a, b)` | `s.emit("ev", a, b);` |
| `const r = await socket.timeout(5000).emitWithAck("ev", d)` | `s.emitWithAck("ev", d, [](const socketio::Json &reply, bool timedOut) {...}, 5000);` |
| `socket.join(room)` / `socket.leave(room)` | `s.join(room);` / `s.leave(room);` |
| `socket.to(room).emit(...)` | `s.to(room).emit(...);` (sender ko chhod ke) |
| `socket.broadcast.emit(...)` | `s.broadcast().emit(...);` |
| `io.emit(...)`, `io.to(room).emit(...)`, `io.except(room).emit(...)` | same |
| `io.of("/admin")` | `io.of("/admin")` |
| `io.use((socket, next) => ...)` | `io.use([](socketio::Socket s, socketio::Next next) { ... });` |
| `next(new Error("unauthorized"))` | `next.fail("unauthorized", socketio::obj("code", 401));` |
| `socket.handshake.auth / query / headers / address` | `s.handshake().auth / query / headers / address` |
| `socket.data.user = u` | `s.data()["user"] = u;` |
| `socket.id`, `socket.rooms` | `s.id()`, `s.rooms()` |
| `socket.disconnect()` | `s.disconnect();` (`s.disconnect(true)` connection bhi band karta hai) |
| `socket.on("disconnect", (reason) => ...)` | `s.on("disconnect", [](const socketio::Json &reason) { ... });` |
| `socket.onAny((ev, ...args) => ...)` | `s.onAny([](const std::string &ev, const socketio::Json &args) { ... });` |
| `await io.fetchSockets()`, `io.in(r).socketsJoin(x)` | `io.sockets()`, `io.in(r).socketsJoin(x)`, `disconnectSockets()` |

## Install

```bash
sudo apt install libdrogon-dev libjsoncpp-dev uuid-dev libpq-dev libmariadb-dev libsqlite3-dev libhiredis-dev libyaml-cpp-dev
cmake -S . -B build -G Ninja && cmake --build build
sudo cmake --install build
```

```cmake
find_package(socketiopp 0.2 CONFIG REQUIRED)
target_link_libraries(myapp PRIVATE socketiopp::socketiopp)
```

Tests chalane ke liye Node aur `socket.io-client` chahiye: `npm i socket.io-client`, phir `NODE_PATH=<wo node_modules> ctest --test-dir build`.

## Poora example: auth + rooms + acks

```cpp
socketio::Server io({.allowOrigins = {"http://localhost:5173"}});

io.use([](socketio::Socket s, socketio::Next next) {            // har connection pe pehle ye chalta hai
    std::string token = s.handshake().auth["token"].asString();
    if (token.empty()) return next.fail("unauthorized");
    s.data()["user"] = token;                           // asli app me: express::jwt::verify(token, secret)
    next();
});

io.on("connection", [&io](socketio::Socket s) {
    s.join("device-" + s.handshake().query["device"].asString());

    s.on("telemetry", [s](const socketio::Json &data) {
        s.to("dashboard").emit("telemetry", data);      // dashboard room ko bhejo
    });

    s.on("save", [](const socketio::Json &doc, socketio::Ack ack) -> socketio::Task<> {
        co_await Reading().createAsync(nevla::Value::parse(doc.toStyledString()));   // Nevla model
        ack(true);                                      // client ka callback
    });

    s.on("disconnect", [](const socketio::Json &reason) { /* "transport close", "ping timeout", ... */ });
});

io.of("/admin").use(adminOnly).on("connection", [](socketio::Socket s) { s.emit("hello", "admin"); });
io.attach();
```

Server ke kisi bhi hisse se, kisi bhi thread se emit kar sakte ho, jaise MQTT callback ya timer se:
```cpp
io.to("dashboard").emit("alert", socketio::obj("device", id, "temp", 81.5));
```

## Express++ ke saath

```cpp
express::App app;
app.get("/api/health", ...);
socketio::Server io;
io.on("connection", ...);
io.attach();
app.listen(3000);      // HTTP routes aur Socket.IO ek hi port pe
```

Express++ 0.3.2 se WebSocket upgrade requests Express++ ke routes ko chhod ke seedha socketiopp ke paas jaati hain. Iska test kiya gaya hai.

## Kaise kaam karta hai

- **Protocol:** Engine.IO v4 + Socket.IO v5, WebSocket transport pe. Isme ye sab hai: handshake (`0{sid,...}`), ping/pong (`pingInterval`/`pingTimeout`), namespaces (`40/admin,`), events, acks (dono taraf), `connect_error` (`44{message,data}`) aur disconnect.
- **Threads:** Har connection apne Drogon IO loop pe chalta hai, aur uske handlers bhi wahin chalte hain. Handler coroutine (`socketio::Task<>`) ho sakta hai. `co_await` ke baad code usi loop pe wapas aata hai (Nevla/axiospp ke saath).
- **Rooms:** Har namespace ke rooms ek shared map me hain, jo mutex se safe hai. Har socket apne `id` wale room me apne aap hota hai, isliye `io.to(socketId).emit(...)` se ek hi socket ko bhej sakte ho.
- **Options:** `path` (default `/socket.io/`), `pingIntervalMs` (25000), `pingTimeoutMs` (20000), `maxPayload` (1 MB), `allowOrigins`.

> **GCC 13 tip:** `co_await` wali line me `{{...}}` braces mat likho. Data pehle variable me banao, ya `socketio::obj()`/`socketio::arr()` use karo.

## Tests

`ctest` ek socketiopp server chalata hai, aur Node ka **official `socket.io-client` 4.8.4** usse connect hota hai. Isme **19 checks** hain:
- auth middleware (accept/reject + `connect_error` data)
- handshake auth/query, socket id
- acks: object round trip, computed value, coroutine handler, kai args, doosri ack ignore
- `socket.to(room)`: sender ko chhod ke, sirf room ko
- `io.emit`, server se client ko ack (`emitWithAck`), doosre thread se `io.to(room).emit`
- namespaces + unke middleware, galat namespace
- `io.size()` aur room size, `socket.disconnect()` (client ko "io server disconnect" milta hai), disconnect reasons
- tez ping (300 ms) me koi galat timeout nahi
- sab sockets jaane ke baad sab kuch saaf ho jaata hai

ASan + UBSan pe bhi saare tests clean pass hote hain. `examples/chat_server.cc` ek chhota chat page hai: chala ke browser ke do tabs me kholo aur chat karo.

## Abhi ki limits

- **HTTP long-polling transport nahi hai.** Client me `transports: ["websocket"]` lagana zaroori hai. Iske bina client pehle polling try karta hai aur connect nahi hota.
- **Binary data** (ArrayBuffer/Buffer wale packets) abhi nahi hai. JSON (strings, numbers, objects, arrays) poora chalta hai.
- **Kai servers** (cluster, Redis adapter) ke beech rooms share nahi hote. Ek server process ke andar sab chalta hai.
- Connection state recovery (reconnect pe chhoote messages wapas milna) abhi nahi hai.
