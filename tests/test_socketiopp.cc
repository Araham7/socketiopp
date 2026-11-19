// socketiopp self-test: a socketiopp server on Drogon + the official Node socket.io-client (tests/client.js).
#include <socketio/socketio.hpp>
#include <drogon/drogon.h>

#include <atomic>
#include <cstdio>
#include <iostream>
#include <mutex>
#include <thread>

static int gPass = 0, gFail = 0;
#define CHECK(cond, name)                                                \
    do {                                                                 \
        if (cond) gPass++;                                               \
        else {                                                           \
            gFail++;                                                     \
            std::cout << "  FAIL: " << name << "  (" << #cond << ")\n";  \
        }                                                                \
    } while (0)

static const int PORT = 18921;
static std::mutex gM;
static std::vector<std::string> gDisconnects;
static std::atomic<int> gWrongThread{0};

static void buildServer(socketio::Server &io) {
    io.use([](socketio::Socket s, socketio::Next next) {
        if (s.handshake().auth["token"].asString() != "secret") return next.fail("unauthorized", socketio::obj("code", 401));
        s.data()["user"] = s.handshake().auth["user"];
        next();
    });
    io.on("connection", [&io](socketio::Socket s) {
        std::string room = s.handshake().query["room"].asString();
        if (!room.empty()) s.join(room);
        s.emit("welcome", socketio::obj("id", s.id(), "room", room, "user", s.data()["user"]));

        s.on("echo", [](const socketio::Json &d, socketio::Ack ack) { ack(d); });
        s.on("sum", [](const socketio::Json &n, socketio::Ack ack) { ack(n[0].asInt() + n[1].asInt()); });
        s.on("multi", [](const socketio::Json &, socketio::Ack ack) {
            ack("a", 2, true);
            ack("ignored second call");
        });
        s.on("coro", [](const socketio::Json &d, socketio::Ack ack) -> socketio::Task<> {
            auto *loop = trantor::EventLoop::getEventLoopOfCurrentThread();
            co_await drogon::sleepCoro(loop, 0.02);
            if (trantor::EventLoop::getEventLoopOfCurrentThread() != loop) gWrongThread++;
            ack("coro:" + d.asString());
        });
        s.on("room-msg", [s, room](const socketio::Json &m) { s.to(room).emit("room-msg", m); });
        s.on("everyone", [&io](const socketio::Json &m) { io.emit("everyone", m); });
        s.on("ask-client", [s]() {
            s.emitWithAck("question", socketio::obj("q", "2+2"), [s](const socketio::Json &reply, bool timedOut) {
                s.emit("answer-received", timedOut ? socketio::Json("timeout") : reply[0]);
            });
        });
        s.on("trigger-cpp", [&io]() {
            std::thread([&io] { io.to("b").emit("from-cpp", 42); }).detach();  // emit from a non-IO thread
        });
        s.on("count", [&io](const socketio::Json &, socketio::Ack ack) {
            ack(socketio::obj("all", static_cast<int>(io.size()), "roomA", static_cast<int>(io.to("a").size()),
                          "engines", static_cast<int>(io.engineCount())));
        });
        s.on("kick-me", [s]() { s.disconnect(); });
        s.on("disconnect", [s](const socketio::Json &reason) {
            std::lock_guard<std::mutex> lk(gM);
            gDisconnects.push_back(s.data()["user"].asString() + ":" + reason.asString());
        });
    });
    auto admin = io.of("/admin");
    admin.use([](socketio::Socket s, socketio::Next next) {
        if (s.handshake().auth["role"].asString() != "admin") return next.fail("admins only");
        next();
    });
    admin.on("connection", [](socketio::Socket s) { s.emit("admin-hello", s.nsp()); });
}

static socketio::Json runClient() {
    std::string cmd = "cd tests_node && node client.js http://127.0.0.1:" + std::to_string(PORT) + " 2>&1";
    std::string out;
    if (FILE *p = popen(cmd.c_str(), "r")) {
        char b[4096];
        while (fgets(b, sizeof b, p)) out += b;
        pclose(p);
    }
    auto pos = out.find("REPORT ");
    socketio::Json r;
    if (pos == std::string::npos) {
        std::cout << "client output:\n" << out << "\n";
        return r;
    }
    std::string line = out.substr(pos + 7);
    line = line.substr(0, line.find('\n'));
    ::Json::CharReaderBuilder b;
    std::unique_ptr<::Json::CharReader> rd(b.newCharReader());
    std::string errs;
    rd->parse(line.data(), line.data() + line.size(), &r, &errs);
    return r;
}

int main() {
    socketio::Server io({.pingIntervalMs = 300, .pingTimeoutMs = 300});
    buildServer(io);
    io.attach();
    drogon::app().addListener("127.0.0.1", PORT).setThreadNum(3);

    std::thread checker([&] {
        while (!drogon::app().isRunning()) std::this_thread::sleep_for(std::chrono::milliseconds(20));
        socketio::Json r = runClient();
        if (r.isMember("error")) std::cout << "client error: " << r["error"].asString() << "\n";
        CHECK(r["connected"].size() == 3 && r["connected"][0].asBool() && r["connected"][2].asBool(), "3 clients connect with auth");
        CHECK(r["idMatches"].asBool() && r["welcome"]["room"].asString() == "a" && r["welcome"]["user"].asString() == "asha",
              "welcome: socket id = client id, query + auth data");
        CHECK(r["echo"]["s"].asString() == "hi" && r["echo"]["arr"][1].asInt() == 2, "emit with ack (object round trip)");
        CHECK(r["sum"].asInt() == 42, "ack with computed value");
        CHECK(r["coro"].asString() == "coro:x", "coroutine handler + ack");
        CHECK(r["multi"].asString() == "a", "ack with several args (client sees the first), second ack ignored");
        CHECK(r["roomB"].size() == 1 && r["roomB"][0][0]["text"].asString() == "for room a" && r["roomA"].isNull() &&
                  r["roomC"].isNull(),
              "socket.to(room): room members only, not the sender");
        CHECK(r["everyone"][0].asInt() == 1 && r["everyone"][1].asInt() == 1 && r["everyone"][2].asInt() == 1, "io.emit: everyone");
        CHECK(r["answer"].asInt() == 4, "server emitWithAck -> client callback");
        CHECK(r["fromCpp"][0].isNull() && r["fromCpp"][1].isNull() && r["fromCpp"][2].asInt() == 42,
              "io.to(room).emit from another thread");
        CHECK(!r["badAuth"]["ok"].asBool() && r["badAuth"]["err"]["message"].asString() == "unauthorized" &&
                  r["badAuth"]["err"]["data"]["code"].asInt() == 401,
              "middleware rejects -> connect_error with data");
        CHECK(r["admin"]["ok"].asBool() && r["admin"]["hello"].asString() == "/admin", "namespace + its middleware");
        CHECK(!r["notAdmin"]["ok"].asBool() && r["notAdmin"]["message"].asString() == "admins only", "namespace middleware rejects");
        CHECK(!r["badNsp"]["ok"].asBool() && r["badNsp"]["message"].asString() == "Invalid namespace", "unknown namespace");
        CHECK(r["count"]["all"].asInt() == 3 && r["count"]["roomA"].asInt() == 2, "io.size(), io.to(room).size()");
        CHECK(r["kickReason"].asString() == "io server disconnect", "socket.disconnect() -> client sees io server disconnect");
        std::this_thread::sleep_for(std::chrono::milliseconds(800));  // pings run while waiting; nobody should time out early
        {
            std::lock_guard<std::mutex> lk(gM);
            bool ravi = false, asha = false;
            for (auto &d : gDisconnects) {
                if (d == "ravi:server namespace disconnect") ravi = true;
                if (d.rfind("asha:", 0) == 0) asha = true;
            }
            CHECK(ravi && asha && gDisconnects.size() == 3, "disconnect handlers with reasons");
            if (gDisconnects.size() != 3)
                for (auto &d : gDisconnects) std::cout << "    disconnect: " << d << "\n";
        }
        CHECK(io.size() == 0 && io.engineCount() == 0, "everything cleaned up after clients leave");
        CHECK(gWrongThread == 0, "coroutine handler resumed on its IO loop");
        drogon::app().quit();
    });
    drogon::app().run();
    checker.join();
    std::cout << gPass << " passed, " << gFail << " failed\n";
    return gFail ? 1 : 0;
}
