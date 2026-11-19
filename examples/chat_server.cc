// A small chat server + page. Run it, open http://localhost:3000 in two browser tabs and chat.
// The page uses the official socket.io client from a CDN.
#include <socketio/socketio.hpp>
#include <drogon/drogon.h>

static const char *PAGE = R"HTML(<!doctype html><meta charset=utf-8><title>socketiopp chat</title>
<style>body{font-family:sans-serif;max-width:600px;margin:2em auto}#log{border:1px solid #ccc;height:300px;overflow:auto;padding:8px}</style>
<h2>socketiopp chat ⚡</h2><div id=log></div>
<form id=f><input id=name placeholder=name size=10> <input id=m placeholder=message size=40 autocomplete=off> <button>Send</button></form>
<script src="https://cdn.socket.io/4.8.1/socket.io.min.js"></script>
<script>
const log = (t) => { const d = document.createElement("div"); d.textContent = t; document.getElementById("log").append(d); };
const socket = io({ transports: ["websocket"] });
socket.on("connect", () => log("connected as " + socket.id));
socket.on("chat", (m) => log(m.name + ": " + m.text));
socket.on("online", (n) => log("online: " + n));
document.getElementById("f").onsubmit = (e) => {
  e.preventDefault();
  const m = { name: document.getElementById("name").value || "anon", text: document.getElementById("m").value };
  socket.emit("chat", m, (ok) => ok && (document.getElementById("m").value = ""));
};
</script>)HTML";

int main() {
    socketio::Server io;
    io.on("connection", [&io](socketio::Socket s) {
        io.emit("online", static_cast<int>(io.size()));
        s.on("chat", [&io](const socketio::Json &m, socketio::Ack ack) {
            io.emit("chat", m);
            ack(true);
        });
        s.on("disconnect", [&io](const socketio::Json &) { io.emit("online", static_cast<int>(io.size())); });
    });
    io.attach();
    drogon::app().registerHandler("/", [](const drogon::HttpRequestPtr &, std::function<void(const drogon::HttpResponsePtr &)> &&cb) {
        auto r = drogon::HttpResponse::newHttpResponse();
        r->setBody(PAGE);
        cb(r);
    });
    drogon::app().addListener("0.0.0.0", 3000).run();
}
