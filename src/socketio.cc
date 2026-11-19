#include "socketio/socketio.hpp"

#include <drogon/HttpAppFramework.h>
#include <drogon/WebSocketController.h>
#include <trantor/net/EventLoop.h>
#include <trantor/utils/Logger.h>

#include <atomic>
#include <chrono>
#include <random>

namespace socketio {

namespace {

std::string randomId(size_t n = 20) {
    static thread_local std::mt19937_64 rng(std::random_device{}());
    static const char *chars = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    std::string s;
    for (size_t i = 0; i < n; i++) s += chars[rng() % 64];
    return s;
}

long long nowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::system_clock::now().time_since_epoch()).count();
}

std::string toText(const Json &v) {
    ::Json::StreamWriterBuilder b;
    b["indentation"] = "";
    b["emitUTF8"] = true;
    return ::Json::writeString(b, v);
}

bool parse(const std::string &s, Json &out) {
    ::Json::CharReaderBuilder b;
    std::unique_ptr<::Json::CharReader> r(b.newCharReader());
    std::string errs;
    return r->parse(s.data(), s.data() + s.size(), &out, &errs);
}

std::string nspPrefix(const std::string &nsp) { return nsp == "/" ? "" : nsp + ","; }

}  // namespace

namespace detail {

drogon::AsyncTask runTask(std::function<drogon::Task<void>()> make) {
    try {
        co_await make();
    } catch (const std::exception &e) {
        LOG_ERROR << "socketiopp: event handler threw: " << e.what();
    } catch (...) {
        LOG_ERROR << "socketiopp: event handler threw";
    }
}

struct EngineConn;

struct SocketState {
    std::string id;
    std::shared_ptr<NamespaceState> nsp;
    std::weak_ptr<EngineConn> engine;
    Handshake hs;
    Json data = Json(::Json::objectValue);
    std::atomic<bool> connected{false};
    std::mutex m;
    std::set<std::string> rooms;
    std::map<std::string, std::vector<std::function<void(const Json &, Ack)>>> handlers;
    std::vector<std::function<void(const std::string &, const Json &)>> anyHandlers;
    int nextAck = 0;
    std::map<int, std::function<void(const Json &, bool)>> pendingAcks;
};

struct NamespaceState {
    std::string name;
    std::mutex m;
    std::vector<std::function<void(Socket, Next)>> middleware;
    std::vector<std::function<void(Socket)>> onConnection;
    std::map<std::string, std::shared_ptr<SocketState>> sockets;
    std::map<std::string, std::set<std::string>> rooms;
};

struct ServerState {
    ServerOptions o;
    std::mutex m;
    std::map<std::string, std::shared_ptr<NamespaceState>> nsps;
    std::set<std::shared_ptr<EngineConn>> engines;
    bool attached = false;

    std::shared_ptr<NamespaceState> nsp(const std::string &name, bool create) {
        std::lock_guard<std::mutex> lk(m);
        auto it = nsps.find(name);
        if (it != nsps.end()) return it->second;
        if (!create) return nullptr;
        auto n = std::make_shared<NamespaceState>();
        n->name = name;
        nsps[name] = n;
        return n;
    }
};

void sendRaw(const std::shared_ptr<SocketState> &s, const std::string &packet);
void fire(const std::shared_ptr<SocketState> &s, const std::string &event, const Json &args, Ack ack);
void removeSocket(const std::shared_ptr<SocketState> &s, const std::string &reason);

struct EngineConn : std::enable_shared_from_this<EngineConn> {
    std::weak_ptr<drogon::WebSocketConnection> conn;
    std::shared_ptr<ServerState> srv;
    std::string sid;
    trantor::EventLoop *loop = nullptr;
    trantor::TimerId pingTimer{};
    std::atomic<bool> awaitingPong{false};
    std::atomic<long long> pingSentAt{0};
    std::atomic<bool> closed{false};
    std::string closeReason = "transport close";
    Handshake base;
    std::mutex m;
    std::map<std::string, std::shared_ptr<SocketState>> sockets;  // by namespace

    void send(const std::string &text) {
        if (auto c = conn.lock()) c->send(text);
    }

    void startPing() {
        auto weak = weak_from_this();
        long timeout = srv->o.pingTimeoutMs;
        pingTimer = loop->runEvery(srv->o.pingIntervalMs / 1000.0, [weak, timeout, this_loop = loop] {
            auto self = weak.lock();
            if (!self || self->closed) return;
            self->awaitingPong = true;
            long long sent = nowMs();
            self->pingSentAt = sent;
            self->send("2");
            this_loop->runAfter(timeout / 1000.0, [weak, sent] {
                auto s = weak.lock();
                if (s && !s->closed && s->awaitingPong && s->pingSentAt == sent) {
                    s->closeReason = "ping timeout";
                    if (auto c = s->conn.lock()) c->forceClose();
                }
            });
        });
    }

    void onClose() {
        if (closed.exchange(true)) return;
        if (loop) loop->invalidateTimer(pingTimer);
        std::map<std::string, std::shared_ptr<SocketState>> socks;
        {
            std::lock_guard<std::mutex> lk(m);
            socks.swap(sockets);
        }
        for (auto &[n, s] : socks) removeSocket(s, closeReason);
        std::lock_guard<std::mutex> lk(srv->m);
        srv->engines.erase(shared_from_this());
    }

    void onMessage(const std::string &msg) {
        if (msg.empty()) return;
        if (msg.size() > srv->o.maxPayload) {
            if (auto c = conn.lock()) c->forceClose();
            return;
        }
        switch (msg[0]) {
            case '3': awaitingPong = false; return;          // pong
            case '2': send("3" + msg.substr(1)); return;     // ping from client
            case '1':                                         // close
                if (auto c = conn.lock()) c->shutdown();
                return;
            case '4': onSocketIo(msg); return;
            default: return;
        }
    }

    void onSocketIo(const std::string &msg) {
        if (msg.size() < 2) return;
        char type = msg[1];
        size_t i = 2;
        std::string nsp = "/";
        if (i < msg.size() && msg[i] == '/') {
            size_t comma = msg.find(',', i);
            nsp = msg.substr(i, comma == std::string::npos ? std::string::npos : comma - i);
            i = comma == std::string::npos ? msg.size() : comma + 1;
        }
        int ackId = -1;
        if (i < msg.size() && std::isdigit(static_cast<unsigned char>(msg[i]))) {
            size_t j = i;
            while (j < msg.size() && std::isdigit(static_cast<unsigned char>(msg[j]))) j++;
            ackId = std::stoi(msg.substr(i, j - i));
            i = j;
        }
        Json payload;
        if (i < msg.size() && !parse(msg.substr(i), payload)) return;  // garbage: ignore

        std::shared_ptr<SocketState> sock;
        {
            std::lock_guard<std::mutex> lk(m);
            auto it = sockets.find(nsp);
            if (it != sockets.end()) sock = it->second;
        }
        switch (type) {
            case '0': connectNamespace(nsp, payload); return;
            case '1':
                if (sock) {
                    {
                        std::lock_guard<std::mutex> lk(m);
                        sockets.erase(nsp);
                    }
                    removeSocket(sock, "client namespace disconnect");
                }
                return;
            case '2': {
                if (!sock || !payload.isArray() || payload.empty() || !payload[0].isString()) return;
                std::string event = payload[0].asString();
                Json args(::Json::arrayValue);
                for (Json::ArrayIndex k = 1; k < payload.size(); k++) args.append(payload[k]);
                Ack ack;
                if (ackId >= 0) {
                    auto weakSock = std::weak_ptr<SocketState>(sock);
                    std::string prefix = nspPrefix(nsp);
                    ack = Ack([weakSock, prefix, ackId](const Json &replyArgs) {
                        if (auto s = weakSock.lock()) sendRaw(s, "43" + prefix + std::to_string(ackId) + toText(replyArgs));
                    });
                }
                fire(sock, event, args, ack);
                return;
            }
            case '3': {
                if (!sock || ackId < 0) return;
                std::function<void(const Json &, bool)> cb;
                {
                    std::lock_guard<std::mutex> lk(sock->m);
                    auto it = sock->pendingAcks.find(ackId);
                    if (it == sock->pendingAcks.end()) return;
                    cb = std::move(it->second);
                    sock->pendingAcks.erase(it);
                }
                if (cb) cb(payload.isArray() ? payload : Json(::Json::arrayValue), false);
                return;
            }
            default:
                LOG_WARN << "socketiopp: binary Socket.IO packets are not supported (packet type " << type << ")";
                return;
        }
    }

    void connectNamespace(const std::string &nspName, const Json &auth) {
        auto nsp = srv->nsp(nspName, false);
        std::string prefix = nspPrefix(nspName);
        if (!nsp) {
            send("44" + prefix + toText(obj("message", "Invalid namespace")));
            return;
        }
        auto s = std::make_shared<SocketState>();
        s->id = randomId();
        s->nsp = nsp;
        s->engine = weak_from_this();
        s->hs = base;
        if (auth.isObject()) s->hs.auth = auth;
        std::vector<std::function<void(Socket, Next)>> mws;
        {
            std::lock_guard<std::mutex> lk(nsp->m);
            mws = nsp->middleware;
        }
        auto self = shared_from_this();
        auto mwsPtr = std::make_shared<std::vector<std::function<void(Socket, Next)>>>(std::move(mws));
        auto step = std::make_shared<std::function<void(size_t)>>();
        *step = [self, s, nsp, prefix, mwsPtr, step](size_t k) {
            if (self->closed) return;
            if (k < mwsPtr->size()) {
                auto called = std::make_shared<std::atomic<bool>>(false);
                Next next([self, s, prefix, step, k, called](const std::string *err, const Json &data) {
                    if (called->exchange(true)) return;
                    if (err) {
                        Json e = obj("message", *err);
                        if (!data.isNull()) e["data"] = data;
                        self->send("44" + prefix + toText(e));
                        return;
                    }
                    (*step)(k + 1);
                });
                try {
                    (*mwsPtr)[k](Socket(s), next);
                } catch (const std::exception &ex) {
                    next.fail(ex.what());
                }
                return;
            }
            // accepted
            s->connected = true;
            {
                std::lock_guard<std::mutex> lk(self->m);
                self->sockets[nsp->name] = s;
            }
            std::vector<std::function<void(Socket)>> handlers;
            {
                std::lock_guard<std::mutex> lk(nsp->m);
                nsp->sockets[s->id] = s;
                nsp->rooms[s->id].insert(s->id);
                handlers = nsp->onConnection;
            }
            {
                std::lock_guard<std::mutex> lk(s->m);
                s->rooms.insert(s->id);
            }
            self->send("40" + prefix + toText(obj("sid", s->id)));
            for (auto &h : handlers) {
                try {
                    h(Socket(s));
                } catch (const std::exception &ex) {
                    LOG_ERROR << "socketiopp: connection handler threw: " << ex.what();
                }
            }
        };
        (*step)(0);
    }
};

void sendRaw(const std::shared_ptr<SocketState> &s, const std::string &packet) {
    if (!s->connected) return;
    if (auto e = s->engine.lock()) e->send(packet);
}

void fire(const std::shared_ptr<SocketState> &s, const std::string &event, const Json &args, Ack ack) {
    std::vector<std::function<void(const Json &, Ack)>> hs;
    std::vector<std::function<void(const std::string &, const Json &)>> any;
    {
        std::lock_guard<std::mutex> lk(s->m);
        auto it = s->handlers.find(event);
        if (it != s->handlers.end()) hs = it->second;
        any = s->anyHandlers;
    }
    for (auto &a : any) {
        try {
            a(event, args);
        } catch (const std::exception &e) {
            LOG_ERROR << "socketiopp: onAny handler threw: " << e.what();
        }
    }
    for (auto &h : hs) {
        try {
            h(args, ack);
        } catch (const std::exception &e) {
            LOG_ERROR << "socketiopp: handler for \"" << event << "\" threw: " << e.what();
        }
    }
}

void removeSocket(const std::shared_ptr<SocketState> &s, const std::string &reason) {
    if (!s->connected.exchange(false)) return;
    std::set<std::string> rooms;
    {
        std::lock_guard<std::mutex> lk(s->m);
        rooms.swap(s->rooms);
    }
    {
        std::lock_guard<std::mutex> lk(s->nsp->m);
        s->nsp->sockets.erase(s->id);
        for (const auto &r : rooms) {
            auto it = s->nsp->rooms.find(r);
            if (it == s->nsp->rooms.end()) continue;
            it->second.erase(s->id);
            if (it->second.empty()) s->nsp->rooms.erase(it);
        }
    }
    std::map<int, std::function<void(const Json &, bool)>> pending;
    {
        std::lock_guard<std::mutex> lk(s->m);
        pending.swap(s->pendingAcks);
    }
    for (auto &[id, cb] : pending)
        if (cb) cb(Json(::Json::arrayValue), true);
    // "disconnect" handlers still run (connected is false now, so emits from them go nowhere)
    std::vector<std::function<void(const Json &, Ack)>> hs;
    {
        std::lock_guard<std::mutex> lk(s->m);
        auto it = s->handlers.find("disconnect");
        if (it != s->handlers.end()) hs = it->second;
    }
    Json args(::Json::arrayValue);
    args.append(reason);
    for (auto &h : hs) {
        try {
            h(args, Ack());
        } catch (const std::exception &e) {
            LOG_ERROR << "socketiopp: disconnect handler threw: " << e.what();
        }
    }
}

// path -> server, looked up by the WebSocket controller
std::mutex gRegistryMutex;
std::map<std::string, std::shared_ptr<ServerState>> gRegistry;

std::shared_ptr<ServerState> serverFor(std::string path) {
    std::lock_guard<std::mutex> lk(gRegistryMutex);
    auto it = gRegistry.find(path);
    if (it == gRegistry.end() && !path.empty() && path.back() != '/') it = gRegistry.find(path + "/");
    if (it == gRegistry.end() && path.size() > 1 && path.back() == '/') it = gRegistry.find(path.substr(0, path.size() - 1));
    return it == gRegistry.end() ? nullptr : it->second;
}

}  // namespace detail

// ---------- the Drogon WebSocket controller ----------
class SocketIoWsController : public drogon::WebSocketController<SocketIoWsController> {
  public:
    static void initPathRouting() {}  // paths are added at runtime by Server::attach()

    void handleNewConnection(const drogon::HttpRequestPtr &req, const drogon::WebSocketConnectionPtr &conn) override {
        auto srv = detail::serverFor(req->path());
        if (!srv || req->getParameter("EIO") != "4") {
            conn->shutdown(drogon::CloseCode::kViolation, "unsupported protocol version (Engine.IO v4 required)");
            return;
        }
        if (!srv->o.allowOrigins.empty()) {
            const std::string &origin = req->getHeader("origin");
            if (std::find(srv->o.allowOrigins.begin(), srv->o.allowOrigins.end(), origin) == srv->o.allowOrigins.end()) {
                conn->shutdown(drogon::CloseCode::kViolation, "origin not allowed");
                return;
            }
        }
        auto e = std::make_shared<detail::EngineConn>();
        e->conn = conn;
        e->srv = srv;
        e->sid = randomId();
        e->loop = trantor::EventLoop::getEventLoopOfCurrentThread();
        e->base.address = req->peerAddr().toIp();
        e->base.url = req->path() + (req->query().empty() ? "" : "?" + req->query());
        e->base.issued = nowMs();
        for (const auto &[k, v] : req->getParameters())
            if (k != "EIO" && k != "transport" && k != "t") e->base.query[k] = v;
        for (const auto &[k, v] : req->headers()) e->base.headers[k] = v;
        conn->setContext(e);
        {
            std::lock_guard<std::mutex> lk(srv->m);
            srv->engines.insert(e);
        }
        e->send("0" + toText(obj("sid", e->sid, "upgrades", Json(::Json::arrayValue), "pingInterval",
                                 static_cast<long long>(srv->o.pingIntervalMs), "pingTimeout",
                                 static_cast<long long>(srv->o.pingTimeoutMs), "maxPayload",
                                 static_cast<long long>(srv->o.maxPayload))));
        e->startPing();
    }

    void handleNewMessage(const drogon::WebSocketConnectionPtr &conn, std::string &&msg,
                          const drogon::WebSocketMessageType &type) override {
        if (type != drogon::WebSocketMessageType::Text) return;
        if (auto e = conn->getContext<detail::EngineConn>()) e->onMessage(msg);
    }

    void handleConnectionClosed(const drogon::WebSocketConnectionPtr &conn) override {
        if (auto e = conn->getContext<detail::EngineConn>()) e->onClose();
    }
};

// ---------- Broadcast ----------

Broadcast Broadcast::to(const std::string &room) const {
    Broadcast b = *this;
    b.rooms_.insert(room);
    return b;
}
Broadcast Broadcast::except(const std::string &room) const {
    Broadcast b = *this;
    b.exceptRooms_.insert(room);
    return b;
}

std::vector<Socket> Broadcast::sockets() const {
    std::vector<Socket> out;
    std::lock_guard<std::mutex> lk(nsp_->m);
    std::set<std::string> ids;
    if (rooms_.empty()) {
        for (const auto &[id, s] : nsp_->sockets) ids.insert(id);
    } else {
        for (const auto &r : rooms_) {
            auto it = nsp_->rooms.find(r);
            if (it != nsp_->rooms.end()) ids.insert(it->second.begin(), it->second.end());
        }
    }
    for (const auto &r : exceptRooms_) {
        auto it = nsp_->rooms.find(r);
        if (it != nsp_->rooms.end())
            for (const auto &id : it->second) ids.erase(id);
    }
    ids.erase(exceptSocket_);
    for (const auto &id : ids) {
        auto it = nsp_->sockets.find(id);
        if (it != nsp_->sockets.end()) out.emplace_back(it->second);
    }
    return out;
}

void Broadcast::emitArgs(const Json &eventAndArgs) const {
    std::string packet = "42" + nspPrefix(nsp_->name) + toText(eventAndArgs);
    for (auto &s : sockets()) detail::sendRaw(s.s_, packet);
}
void Broadcast::socketsJoin(const std::string &room) const {
    for (auto s : sockets()) s.join(room);
}
void Broadcast::socketsLeave(const std::string &room) const {
    for (auto s : sockets()) s.leave(room);
}
void Broadcast::disconnectSockets() const {
    for (auto s : sockets()) s.disconnect();
}

// ---------- Socket ----------

const std::string &Socket::id() const { return s_->id; }
const Handshake &Socket::handshake() const { return s_->hs; }
std::string Socket::nsp() const { return s_->nsp->name; }
bool Socket::connected() const { return s_->connected; }
Json &Socket::data() const { return s_->data; }
std::set<std::string> Socket::rooms() const {
    std::lock_guard<std::mutex> lk(s_->m);
    return s_->rooms;
}

void Socket::addHandler(const std::string &event, std::function<void(const Json &, Ack)> fn) const {
    std::lock_guard<std::mutex> lk(s_->m);
    s_->handlers[event].push_back(std::move(fn));
}
const Socket &Socket::onArgs(const std::string &event, std::function<void(const Json &, Ack)> fn) const {
    addHandler(event, std::move(fn));
    return *this;
}
const Socket &Socket::onAny(std::function<void(const std::string &, const Json &)> fn) const {
    std::lock_guard<std::mutex> lk(s_->m);
    s_->anyHandlers.push_back(std::move(fn));
    return *this;
}
const Socket &Socket::off(const std::string &event) const {
    std::lock_guard<std::mutex> lk(s_->m);
    s_->handlers.erase(event);
    return *this;
}

void Socket::emitArgs(const Json &eventAndArgs) const { detail::sendRaw(s_, "42" + nspPrefix(s_->nsp->name) + toText(eventAndArgs)); }

void Socket::emitWithAck(const std::string &event, const Json &data, std::function<void(const Json &, bool)> cb, long timeoutMs) const {
    int id;
    {
        std::lock_guard<std::mutex> lk(s_->m);
        id = s_->nextAck++;
        s_->pendingAcks[id] = std::move(cb);
    }
    Json a(::Json::arrayValue);
    a.append(event);
    if (!data.isNull()) a.append(data);
    detail::sendRaw(s_, "42" + nspPrefix(s_->nsp->name) + std::to_string(id) + toText(a));
    if (auto e = s_->engine.lock(); e && e->loop && timeoutMs > 0) {
        std::weak_ptr<detail::SocketState> weak = s_;
        e->loop->runAfter(timeoutMs / 1000.0, [weak, id] {
            auto s = weak.lock();
            if (!s) return;
            std::function<void(const Json &, bool)> fn;
            {
                std::lock_guard<std::mutex> lk(s->m);
                auto it = s->pendingAcks.find(id);
                if (it == s->pendingAcks.end()) return;
                fn = std::move(it->second);
                s->pendingAcks.erase(it);
            }
            if (fn) fn(Json(::Json::arrayValue), true);
        });
    }
}

void Socket::join(const std::string &room) const {
    if (!s_->connected) return;
    {
        std::lock_guard<std::mutex> lk(s_->m);
        s_->rooms.insert(room);
    }
    std::lock_guard<std::mutex> lk(s_->nsp->m);
    s_->nsp->rooms[room].insert(s_->id);
}

void Socket::leave(const std::string &room) const {
    {
        std::lock_guard<std::mutex> lk(s_->m);
        s_->rooms.erase(room);
    }
    std::lock_guard<std::mutex> lk(s_->nsp->m);
    auto it = s_->nsp->rooms.find(room);
    if (it == s_->nsp->rooms.end()) return;
    it->second.erase(s_->id);
    if (it->second.empty()) s_->nsp->rooms.erase(it);
}

Broadcast Socket::to(const std::string &room) const { return Broadcast(s_->nsp, s_->id).to(room); }
Broadcast Socket::broadcast() const { return Broadcast(s_->nsp, s_->id); }

void Socket::disconnect(bool close) const {
    auto e = s_->engine.lock();
    if (s_->connected) detail::sendRaw(s_, "41" + nspPrefix(s_->nsp->name));
    if (e) {
        std::lock_guard<std::mutex> lk(e->m);
        e->sockets.erase(s_->nsp->name);
    }
    detail::removeSocket(s_, "server namespace disconnect");
    if (close && e)
        if (auto c = e->conn.lock()) c->shutdown();
}

// ---------- Namespace / Server ----------

Namespace &Namespace::use(std::function<void(Socket, Next)> mw) {
    std::lock_guard<std::mutex> lk(n_->m);
    n_->middleware.push_back(std::move(mw));
    return *this;
}
Namespace &Namespace::on(const std::string &event, std::function<void(Socket)> fn) {
    if (event != "connection" && event != "connect")
        throw std::invalid_argument("socketiopp: namespaces only have the \"connection\" event; use socket.on(...) for others");
    std::lock_guard<std::mutex> lk(n_->m);
    n_->onConnection.push_back(std::move(fn));
    return *this;
}
const std::string &Namespace::name() const { return n_->name; }

Server::Server(ServerOptions o) : Namespace(nullptr), srv_(std::make_shared<detail::ServerState>()) {
    srv_->o = std::move(o);
    if (srv_->o.path.empty() || srv_->o.path[0] != '/') srv_->o.path = "/" + srv_->o.path;
    n_ = srv_->nsp("/", true);
}

Namespace Server::of(const std::string &name) {
    std::string n = name.empty() || name[0] != '/' ? "/" + name : name;
    return Namespace(srv_->nsp(n, true));
}

void Server::attach() {
    if (srv_->attached) return;
    srv_->attached = true;
    {
        std::lock_guard<std::mutex> lk(detail::gRegistryMutex);
        detail::gRegistry[srv_->o.path] = srv_;
    }
    std::string p = srv_->o.path;
    drogon::app().registerWebSocketController(p, SocketIoWsController::classTypeName());
    if (p.size() > 1 && p.back() == '/')  // accept "/socket.io" too
        drogon::app().registerWebSocketController(p.substr(0, p.size() - 1), SocketIoWsController::classTypeName());
}

const ServerOptions &Server::options() const { return srv_->o; }

size_t Server::engineCount() const {
    std::lock_guard<std::mutex> lk(srv_->m);
    return srv_->engines.size();
}

void Server::close() {
    std::set<std::shared_ptr<detail::EngineConn>> engines;
    {
        std::lock_guard<std::mutex> lk(srv_->m);
        engines = srv_->engines;
    }
    for (auto &e : engines)
        if (auto c = e->conn.lock()) c->shutdown();
}

}  // namespace socketio
