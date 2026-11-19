# Changelog

## [0.2.1] - 2026-11-19

- **Fix (CMake):** `socketioppConfig.cmake` ab Drogon ko dobara load nahi karta agar wo pehle se loaded hai. Pehle ek project me kai packages saath dhundhne par (khaas kar `find_package(... CONFIG)` bina `REQUIRED` ke) "UUID_lib already exists" jaisa CMake error aa sakta tha. Code me koi badlaav nahi.

## [0.2.0] - 2026-11-19

- **Naya naam:** Taar → **socketiopp** (Node package ke naam + `pp`, taaki duniya me kisi ko bhi turant samajh aaye)
  - namespace `socketio::`, header `<socketio/socketio.hpp>`, CMake `find_package(socketiopp)` + target `socketiopp::socketiopp`
  - purane naam wala code: bas include, namespace aur CMake naam badalo, API wahi hai
- README me "not affiliated" note

## [0.1.0] - 2026-11-19

Pehli release.

- WebSocket pe Socket.IO v5 / Engine.IO v4 server: handshake, ping/pong, namespaces, events, dono taraf acks, `connect_error`, disconnect reasons
- `io.use` / namespace middleware (`next.fail(message, data)`), `handshake().auth/query/headers/address`, `socket.data()`
- Rooms: `join/leave`, `to/in/except`, `broadcast()`, `sockets()`, `socketsJoin/Leave`, `disconnectSockets`; kisi bhi thread se emit
- Coroutine handlers (`socketio::Task<>`), `onAny`, `emitWithAck` (timeout ke saath)
- Options: `path`, ping interval/timeout, `maxPayload`, `allowOrigins`
- Node ke official `socket.io-client` 4.8.4 se 19 checks; ASan/UBSan clean; `examples/chat_server.cc`
- Express++ 0.3.2+ ke saath ek hi port pe chalta hai
