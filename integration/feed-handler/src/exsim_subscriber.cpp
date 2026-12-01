// Subscribes to the exchange's market data feed (spec/md-feed.md) over TCP,
// rebuilds every book with itch_feed_handler's books, and at EndOfDay writes
// the per-symbol book digests for the verifier (check 7).
//
//   exsim_subscriber --host 127.0.0.1 --port 7100 --shards 2 --out digests.json
//
// Reconnects if the feed service restarts: the snapshot sent on every join
// rebuilds the books from scratch. Exits once EndOfDay has been seen on every
// shard and the EndOfDay cancels (which follow the digests) have emptied both
// books, or, failing that, once the feed has been quiet for --idle-exit-ms.
// Exit codes: 0 done, 2 EndOfDay never arrived, 1 usage or I/O error.
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <string>
#include <thread>
#include <vector>

#include "feed_session.hpp"

namespace {

using Clock = std::chrono::steady_clock;

std::atomic<bool> g_stop{false};  // SIGTERM/SIGINT: stop and still write what we have
void on_signal(int) { g_stop = true; }

struct Options {
    std::string host = "127.0.0.1";
    std::string port = "7100";
    int shards = 2;
    std::string out = "feed-digests.json";
    long idle_exit_ms = 20000;
    long max_seconds = 1800;
};

int connect_once(const Options& o) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;
    addrinfo* res = nullptr;
    if (getaddrinfo(o.host.c_str(), o.port.c_str(), &hints, &res) != 0) return -1;
    int fd = -1;
    for (addrinfo* a = res; a; a = a->ai_next) {
        fd = ::socket(a->ai_family, a->ai_socktype, a->ai_protocol);
        if (fd < 0) continue;
        if (::connect(fd, a->ai_addr, a->ai_addrlen) == 0) break;
        ::close(fd);
        fd = -1;
    }
    freeaddrinfo(res);
    if (fd >= 0) {
        int big = 8 << 20;  // a large receive buffer: never be the slow subscriber
        ::setsockopt(fd, SOL_SOCKET, SO_RCVBUF, &big, sizeof big);
    }
    return fd;
}

std::string hex(uint64_t v) {
    char b[17];
    std::snprintf(b, sizeof b, "%016llx", static_cast<unsigned long long>(v));
    return b;
}

void write_json(const Options& o, const exsim::FeedSession& s, long reconnects, bool finished) {
    std::ofstream f(o.out);
    f << "{\n";
    f << "  \"finished\": " << (finished ? "true" : "false") << ",\n";
    f << "  \"messages\": " << s.messages() << ",\n";
    f << "  \"snapshots\": " << s.snapshots() << ",\n";
    f << "  \"resets\": " << s.resets() << ",\n";
    f << "  \"reconnects\": " << reconnects << ",\n";
    f << "  \"endOfDay\": " << s.end_of_day() << ",\n";
    f << "  \"residualOrdersFifo\": " << s.live_orders_fifo() << ",\n";
    f << "  \"residualOrdersGolden\": " << s.live_orders_golden() << ",\n";
    f << "  \"unknownRefs\": " << s.unknown_refs() << ",\n";
    f << "  \"overfills\": " << s.overfills() << ",\n";
    f << "  \"countersAgree\": " << (s.counters_agree() ? "true" : "false") << ",\n";
    f << "  \"capacityOk\": " << (s.capacity_ok() ? "true" : "false") << ",\n";
    f << "  \"symbols\": [";
    bool first = true;
    for (const auto& r : s.digests()) {
        f << (first ? "\n" : ",\n");
        first = false;
        f << "    {\"symbol\": \"" << r.symbol << "\", \"engine\": \"" << hex(r.engine) << "\", \"fifo\": \""
          << hex(r.fifo) << "\", \"golden\": \"" << hex(r.golden) << "\", \"orders\": " << r.orders << "}";
    }
    f << "\n  ]\n}\n";
}

bool parse_args(int argc, char** argv, Options& o) {
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&]() -> std::string { return i + 1 < argc ? argv[++i] : ""; };
        if (a == "--host") o.host = next();
        else if (a == "--port") o.port = next();
        else if (a == "--shards") o.shards = std::atoi(next().c_str());
        else if (a == "--out") o.out = next();
        else if (a == "--idle-exit-ms") o.idle_exit_ms = std::atol(next().c_str());
        else if (a == "--max-seconds") o.max_seconds = std::atol(next().c_str());
        else return false;
    }
    return o.shards > 0;
}

}  // namespace

int main(int argc, char** argv) {
    Options o;
    if (!parse_args(argc, argv, o)) {
        std::fprintf(stderr,
                     "usage: exsim_subscriber [--host H] [--port P] [--shards N] [--out FILE] "
                     "[--idle-exit-ms MS] [--max-seconds S]\n");
        return 1;
    }

    // No SA_RESTART: a signal interrupts a blocking call, so the loop sees g_stop at once.
    struct sigaction sa {};
    sa.sa_handler = on_signal;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    ::sigaction(SIGTERM, &sa, nullptr);
    ::sigaction(SIGINT, &sa, nullptr);

    exsim::FeedSession session;
    const auto deadline = Clock::now() + std::chrono::seconds(o.max_seconds);
    std::vector<uint8_t> buf;
    buf.reserve(1 << 20);
    std::size_t head = 0;  // start of unparsed data in buf
    long connects = 0;
    auto last_data = Clock::now();
    int fd = -1;

    auto done = [&] { return session.end_of_day() >= static_cast<uint64_t>(o.shards); };

    while (Clock::now() < deadline && !g_stop) {
        if (fd < 0) {
            fd = connect_once(o);
            if (fd < 0) {
                std::this_thread::sleep_for(std::chrono::milliseconds(250));
                continue;
            }
            ++connects;
            buf.clear();
            head = 0;
            std::fprintf(stderr, "connected to %s:%s (connection %ld)\n", o.host.c_str(), o.port.c_str(), connects);
        }
        pollfd p{fd, POLLIN, 0};
        int r = ::poll(&p, 1, 200);
        if (r == 0) {
            if (done() && session.live_orders_fifo() == 0 && session.live_orders_golden() == 0) break;
            if (done() && Clock::now() - last_data >= std::chrono::milliseconds(o.idle_exit_ms)) break;
            continue;
        }
        if (r < 0) continue;  // interrupted by a signal: the loop condition decides
        uint8_t chunk[1 << 16];
        // Never block here: the loop must keep checking the deadline and the exit conditions.
        // (A blocking recv was once seen to hang on a quiet connection after poll said
        // readable, which held a chaos run until the job's timeout.)
        ssize_t n = ::recv(fd, chunk, sizeof chunk, MSG_DONTWAIT);
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)) continue;
        if (n <= 0) {  // feed service gone: reconnect, its snapshot rebuilds the books
            ::close(fd);
            fd = -1;
            std::fprintf(stderr, "feed connection closed; reconnecting\n");
            continue;
        }
        last_data = Clock::now();
        buf.insert(buf.end(), chunk, chunk + n);
        while (buf.size() - head >= 2) {
            const uint16_t len = fh::load_be16(buf.data() + head);
            if (buf.size() - head < 2u + len) break;
            session.on_message(buf.data() + head + 2, len);
            head += 2u + len;
        }
        if (head > (1u << 20)) {  // compact
            buf.erase(buf.begin(), buf.begin() + static_cast<std::ptrdiff_t>(head));
            head = 0;
        }
    }
    if (fd >= 0) ::close(fd);

    const bool finished = done();
    write_json(o, session, connects > 0 ? connects - 1 : 0, finished);
    std::size_t matches = 0;
    for (const auto& d : session.digests()) matches += (d.engine == d.fifo && d.fifo == d.golden);
    std::printf("exsim_subscriber: %llu messages, %llu snapshots, %zu/%zu symbol digests match, "
                "%zu residual orders, end of day %s -> %s\n",
                static_cast<unsigned long long>(session.messages()),
                static_cast<unsigned long long>(session.snapshots()), matches, session.digests().size(),
                session.live_orders_fifo(), finished ? "seen" : "NOT seen", o.out.c_str());
    return finished ? 0 : 2;
}
