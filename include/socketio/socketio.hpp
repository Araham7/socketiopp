#pragma once
/* socketiopp ⚡: a Socket.IO server for C++ on Drogon. Speaks the real Socket.IO v5 / Engine.IO v4 protocol over
   WebSocket, so the official `socket.io-client` (browser, React, Node, Python, ...) connects to it directly:

       // browser / React
       const socket = io("http://localhost:3000", { transports: ["websocket"], auth: { token } });

   C++ server:

     socketio::Server io;                                   // path "/socket.io/"
     io.use([](socketio::Socket s, socketio::Next next) {      // auth middleware
         if (s.handshake().auth["token"].asString() != "secret") return next.fail("unauthorized");
         next();
     });
     io.on("connection", [&io](socketio::Socket s) {
         s.join("room-" + s.handshake().query["room"].asString());
         s.emit("welcome", socketio::obj("id", s.id()));
         s.on("chat", [s](const socketio::Json &msg) mutable {
             s.to("lobby").emit("chat", msg);            // everyone in lobby except the sender
         });
         s.on("sum", [](const socketio::Json &nums, socketio::Ack ack) {   // client: socket.emit("sum", [1,2], cb)
             ack(nums[0].asInt() + nums[1].asInt());
         });
         s.on("disconnect", [](const socketio::Json &reason) { ... });
     });
     io.attach();                 // before drogon::app().run() / express app.listen()
     ...
     io.emit("news", data);       // everyone
     io.to("lobby").emit("x", 1); io.of("/admin").emit(...); io.except("room").emit(...)

   Handlers run on the connection's IO loop; a handler may also be a coroutine (return socketio::Task<>).
   Not (yet) supported: the HTTP long-polling transport (use transports: ["websocket"]) and binary packets. */

#include <drogon/WebSocketConnection.h>
#include <drogon/utils/coroutine.h>
#include <json/json.h>

#include <concepts>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <vector>

namespace socketio {

using Json = ::Json::Value;
template <class T = void>
using Task = drogon::Task<T>;

// braces-free JSON helpers (GCC 13 safe inside co_await), same as express::obj / axios::obj
template <class T>
Json toJsonValue(T &&v);
template <class... A>
Json obj(A &&...kv);
template <class... A>
Json arr(A &&...items);

namespace detail {
struct SocketState;
struct NamespaceState;
struct ServerState;
drogon::AsyncTask runTask(std::function<drogon::Task<void>()> make);
}  // namespace detail

struct Handshake {
    Json auth = Json(::Json::objectValue);    // io(url, { auth: {...} })
    Json query = Json(::Json::objectValue);   // ?a=b on the connection URL
    Json headers = Json(::Json::objectValue); // lower-case names
    std::string address;                       // client IP
    std::string url;
    long long issued = 0;                      // unix ms
};

// reply to a client's emit-with-callback: ack(value) / ack(a, b, c). Calling it more than once does nothing.
class Ack {
  public:
    Ack() = default;
    explicit Ack(std::function<void(const Json &args)> send) : send_(std::make_shared<Fn>(std::move(send))) {}
    template <class... A>
    void operator()(A &&...args) const {
        if (!send_ || !*send_) return;
        Json a(::Json::arrayValue);
        (a.append(toJsonValue(std::forward<A>(args))), ...);
        auto fn = std::move(*send_);
        *send_ = nullptr;
        fn(a);
    }
    explicit operator bool() const { return send_ && *send_; }  // false when the client didn't ask for an ack

  private:
    using Fn = std::function<void(const Json &)>;
    std::shared_ptr<Fn> send_;
};

class Socket;

// io.to("room").except("other").emit(...)
class Broadcast {
  public:
    Broadcast(std::shared_ptr<detail::NamespaceState> nsp, std::string exceptSocket = "")
        : nsp_(std::move(nsp)), exceptSocket_(std::move(exceptSocket)) {}
    Broadcast to(const std::string &room) const;
    Broadcast in(const std::string &room) const { return to(room); }
    Broadcast except(const std::string &room) const;
    template <class... A>
    void emit(const std::string &event, A &&...args) const {
        Json a(::Json::arrayValue);
        a.append(event);
        (a.append(toJsonValue(std::forward<A>(args))), ...);
        emitArgs(a);
    }
    void emitArgs(const Json &eventAndArgs) const;
    std::vector<Socket> sockets() const;     // fetchSockets()
    void socketsJoin(const std::string &room) const;
    void socketsLeave(const std::string &room) const;
    void disconnectSockets() const;
    size_t size() const { return sockets().size(); }

  private:
    std::shared_ptr<detail::NamespaceState> nsp_;
    std::set<std::string> rooms_, exceptRooms_;
    std::string exceptSocket_;
};

class Next {
  public:
    explicit Next(std::function<void(const std::string *err, const Json &data)> f) : f_(std::move(f)) {}
    void operator()() const { f_(nullptr, Json()); }
    // reject the connection: the client gets "connect_error" with err.message / err.data
    void fail(const std::string &message, const Json &data = Json()) const { f_(&message, data); }

  private:
    std::function<void(const std::string *, const Json &)> f_;
};

class Socket {
  public:
    explicit Socket(std::shared_ptr<detail::SocketState> s) : s_(std::move(s)) {}

    const std::string &id() const;
    const Handshake &handshake() const;
    std::string nsp() const;
    bool connected() const;
    Json &data() const;                          // your own per-socket data (socket.data in socket.io)
    std::set<std::string> rooms() const;   // includes its own id

    // s.on("event", fn) where fn is one of:
    //   void(const Json &data)            data = first argument (null if none)
    //   void(const Json &data, Ack ack)
    //   void(const Json &args, Ack ack, bool) -> use onArgs for all arguments
    //   any of these returning socketio::Task<>
    template <class F>
    const Socket &on(const std::string &event, F fn) const;
    // all arguments as a JSON array
    const Socket &onArgs(const std::string &event, std::function<void(const Json &args, Ack ack)> fn) const;
    const Socket &onAny(std::function<void(const std::string &event, const Json &args)> fn) const;
    const Socket &off(const std::string &event) const;

    template <class... A>
    void emit(const std::string &event, A &&...args) const {
        Json a(::Json::arrayValue);
        a.append(event);
        (a.append(toJsonValue(std::forward<A>(args))), ...);
        emitArgs(a);
    }
    void emitArgs(const Json &eventAndArgs) const;
    // emit and get the client's ack: s.emitWithAck("ping", data, [](const Json &reply) {...}, 5000)
    void emitWithAck(const std::string &event, const Json &data, std::function<void(const Json &replyArgs, bool timedOut)> cb,
                     long timeoutMs = 10000) const;

    void join(const std::string &room) const;
    void leave(const std::string &room) const;
    Broadcast to(const std::string &room) const;  // excludes this socket
    Broadcast in(const std::string &room) const { return to(room); }
    Broadcast broadcast() const;                  // everyone in the namespace except this socket
    void disconnect(bool close = false) const;    // close=true also closes the underlying connection

    bool operator==(const Socket &o) const { return s_ == o.s_; }

  private:
    void addHandler(const std::string &event, std::function<void(const Json &args, Ack ack)> fn) const;
    std::shared_ptr<detail::SocketState> s_;
    friend class Server;
    friend class Namespace;
    friend class Broadcast;
};

class Namespace {
  public:
    explicit Namespace(std::shared_ptr<detail::NamespaceState> n) : n_(std::move(n)) {}
    Namespace &use(std::function<void(Socket, Next)> mw);
    Namespace &on(const std::string &event, std::function<void(Socket)> fn);  // "connection" / "connect"
    template <class... A>
    void emit(const std::string &event, A &&...args) const {
        Broadcast(n_).emit(event, std::forward<A>(args)...);
    }
    Broadcast to(const std::string &room) const { return Broadcast(n_).to(room); }
    Broadcast in(const std::string &room) const { return to(room); }
    Broadcast except(const std::string &room) const { return Broadcast(n_).except(room); }
    std::vector<Socket> sockets() const { return Broadcast(n_).sockets(); }
    size_t size() const { return sockets().size(); }
    const std::string &name() const;

  protected:
    std::shared_ptr<detail::NamespaceState> n_;
};

struct ServerOptions {
    std::string path = "/socket.io/";
    long pingIntervalMs = 25000;
    long pingTimeoutMs = 20000;
    size_t maxPayload = 1000000;           // bytes per message
    std::vector<std::string> allowOrigins; // empty = any Origin
};

class Server : public Namespace {
  public:
    explicit Server(ServerOptions o = {});
    Namespace of(const std::string &name);   // io.of("/admin")
    void attach();                           // register with Drogon (call before app().run())
    const ServerOptions &options() const;
    size_t engineCount() const;              // open WebSocket connections
    void close();                            // disconnect everybody

  private:
    std::shared_ptr<detail::ServerState> srv_;
};

// ---------- templates ----------

template <class T>
Json toJsonValue(T &&v) {
    using D = std::decay_t<T>;
    if constexpr (std::is_same_v<D, Json>) return v;
    else if constexpr (std::is_same_v<D, std::nullptr_t>) return Json(::Json::nullValue);
    else if constexpr (std::is_same_v<D, bool>) return Json(v);
    else if constexpr (std::is_integral_v<D> && std::is_signed_v<D>) return Json(static_cast<::Json::Int64>(v));
    else if constexpr (std::is_integral_v<D>) return Json(static_cast<::Json::UInt64>(v));
    else if constexpr (std::is_floating_point_v<D>) return Json(static_cast<double>(v));
    else if constexpr (std::is_convertible_v<const D &, std::string_view>) return Json(std::string(std::string_view(v)));
    else if constexpr (requires(const D &d) { { d.toJson() } -> std::convertible_to<std::string>; }) {
        Json out;
        ::Json::CharReaderBuilder b;
        std::unique_ptr<::Json::CharReader> r(b.newCharReader());
        std::string s = v.toJson(), errs;
        r->parse(s.data(), s.data() + s.size(), &out, &errs);
        return out;
    } else static_assert(sizeof(D) == 0, "socketiopp: this type cannot be converted to JSON");
}
namespace detail {
inline void objPut(Json &) {}
template <class K, class V, class... R>
void objPut(Json &o, K &&k, V &&v, R &&...rest) {
    o[std::string(std::string_view(k))] = toJsonValue(std::forward<V>(v));
    objPut(o, std::forward<R>(rest)...);
}
}  // namespace detail
template <class... A>
Json obj(A &&...kv) {
    static_assert(sizeof...(A) % 2 == 0, "socketio::obj needs key/value pairs");
    Json o(::Json::objectValue);
    detail::objPut(o, std::forward<A>(kv)...);
    return o;
}
template <class... A>
Json arr(A &&...items) {
    Json a(::Json::arrayValue);
    (a.append(toJsonValue(std::forward<A>(items))), ...);
    return a;
}

template <class F>
const Socket &Socket::on(const std::string &event, F fn) const {
    using std::is_invocable_v;
    if constexpr (is_invocable_v<F &, const Json &, Ack>) {
        using R = std::invoke_result_t<F &, const Json &, Ack>;
        addHandler(event, [fn](const Json &args, Ack ack) mutable {
            Json first = args.size() ? args[0] : Json();
            if constexpr (std::is_same_v<R, drogon::Task<void>>)
                detail::runTask([fn, first, ack]() mutable { return fn(first, ack); });
            else
                fn(first, ack);
        });
    } else if constexpr (is_invocable_v<F &, const Json &>) {
        using R = std::invoke_result_t<F &, const Json &>;
        addHandler(event, [fn](const Json &args, Ack) mutable {
            Json first = args.size() ? args[0] : Json();
            if constexpr (std::is_same_v<R, drogon::Task<void>>)
                detail::runTask([fn, first]() mutable { return fn(first); });
            else
                fn(first);
        });
    } else if constexpr (is_invocable_v<F &>) {
        using R = std::invoke_result_t<F &>;
        addHandler(event, [fn](const Json &, Ack) mutable {
            if constexpr (std::is_same_v<R, drogon::Task<void>>)
                detail::runTask([fn]() mutable { return fn(); });
            else
                fn();
        });
    } else {
        static_assert(sizeof(F) == 0, "socketiopp: handler must be void(const Json&), void(const Json&, Ack) or void()");
    }
    return *this;
}

}  // namespace socketio
