// Checks the C++ port against values computed by the Java engine-core
// (exsim.core.hash.XxHash64, exsim.core.state.BookDigests): any byte-level
// difference in the digest definition fails here, before a chaos run.
#include <cstdio>
#include <cstring>
#include <string>
#include <vector>

#include "feed_session.hpp"

namespace {

int failures = 0;

void check(bool ok, const char* what) {
    std::printf("%s %s\n", ok ? "PASS" : "FAIL", what);
    if (!ok) ++failures;
}

std::vector<uint8_t> seq(std::size_t n) {
    std::vector<uint8_t> b(n);
    for (std::size_t i = 0; i < n; ++i) b[i] = static_cast<uint8_t>(i);
    return b;
}

uint64_t h(const std::vector<uint8_t>& b) { return exsim::xxh64(b.data(), b.size()); }
uint64_t h(const char* s) { return exsim::xxh64(reinterpret_cast<const uint8_t*>(s), std::strlen(s)); }

// Feed frames in the layout FeedCodec writes (ITCH 5.0 offsets, big-endian).
struct Frame {
    std::vector<uint8_t> b;
    Frame(char type, std::size_t len, uint16_t locate) : b(len, 0) {
        b[0] = static_cast<uint8_t>(type);
        fh::store_be16(&b[1], locate);
    }
};
void stock(std::vector<uint8_t>& b, std::size_t at, const char* sym) {
    for (std::size_t i = 0; i < 8; ++i) b[at + i] = i < std::strlen(sym) ? static_cast<uint8_t>(sym[i]) : ' ';
}
std::vector<uint8_t> directory(uint16_t loc, const char* sym) {
    Frame f('R', 39, loc);
    stock(f.b, 11, sym);
    return f.b;
}
std::vector<uint8_t> add(uint16_t loc, uint64_t ref, char side, uint32_t shares, const char* sym, uint32_t price) {
    Frame f('A', 36, loc);
    fh::store_be64(&f.b[11], ref);
    f.b[19] = static_cast<uint8_t>(side);
    fh::store_be32(&f.b[20], shares);
    stock(f.b, 24, sym);
    fh::store_be32(&f.b[32], price);
    return f.b;
}
std::vector<uint8_t> executed(uint16_t loc, uint64_t ref, uint32_t shares) {
    Frame f('E', 31, loc);
    fh::store_be64(&f.b[11], ref);
    fh::store_be32(&f.b[19], shares);
    return f.b;
}
std::vector<uint8_t> cancel(uint16_t loc, uint64_t ref, uint32_t shares) {
    Frame f('X', 23, loc);
    fh::store_be64(&f.b[11], ref);
    fh::store_be32(&f.b[19], shares);
    return f.b;
}
std::vector<uint8_t> del(uint16_t loc, uint64_t ref) {
    Frame f('D', 19, loc);
    fh::store_be64(&f.b[11], ref);
    return f.b;
}
std::vector<uint8_t> system_event(char code) {
    Frame f('S', 12, 0);
    f.b[11] = static_cast<uint8_t>(code);
    return f.b;
}
std::vector<uint8_t> digest(uint16_t loc, const char* sym, uint64_t d) {
    Frame f('G', 27, loc);
    stock(f.b, 11, sym);
    fh::store_be64(&f.b[19], d);
    return f.b;
}

void feed(exsim::FeedSession& s, const std::vector<uint8_t>& m) { s.on_message(m.data(), static_cast<uint16_t>(m.size())); }

constexpr uint64_t kShard1Ref = (uint64_t{1} << 56) | 5;  // order ids carry the shard in the top 8 bits

void initial_book(exsim::FeedSession& s) {
    feed(s, directory(1, "AAPL"));
    feed(s, add(1, 10, 'B', 100, "AAPL", 1500000));
    feed(s, add(1, 12, 'B', 50, "AAPL", 1500000));
    feed(s, add(1, kShard1Ref, 'B', 200, "AAPL", 1490000));
    feed(s, add(1, 20, 'S', 300, "AAPL", 1510000));
    feed(s, add(1, 21, 'S', 10, "AAPL", 1520000));
}

}  // namespace

int main() {
    // XXH64, seed 0: values from the Java implementation.
    check(h("") == 0xef46db3751d8e999ull, "xxh64 empty");
    check(h("a") == 0xd24ec4f1a98c6e5bull, "xxh64 \"a\"");
    check(h("abc") == 0x44bc2cf5ad770999ull, "xxh64 \"abc\"");
    check(h(seq(7)) == 0x14cc643f630c72d2ull, "xxh64 7 bytes");
    check(h(seq(31)) == 0xc346d2b59b4d8ee1ull, "xxh64 31 bytes");
    check(h(seq(32)) == 0xcbf59c5116ff32b4ull, "xxh64 32 bytes");
    check(h(seq(100)) == 0x6ac1e58032166597ull, "xxh64 100 bytes");

    // A book built from feed messages digests to BookDigests.symbolDigest of the same orders.
    {
        exsim::FeedSession s;
        initial_book(s);
        feed(s, digest(1, "AAPL", 0x26efe282d4f8c985ull));
        const auto& d = s.digests().at(0);
        check(d.fifo == 0x26efe282d4f8c985ull, "FifoBook digest equals the Java digest");
        check(d.golden == 0x26efe282d4f8c985ull, "GoldenFifoBook digest equals the Java digest");
        check(d.engine == 0x26efe282d4f8c985ull && d.symbol == "AAPL" && d.orders == 5, "G message decoded");
    }

    // Feed semantics: X keeps priority, D + A moves an order to the back, E to zero removes it.
    {
        exsim::FeedSession s;
        initial_book(s);
        feed(s, cancel(1, 10, 40));                         // 100 -> 60, still first
        feed(s, del(1, 10));                                 // replace that loses priority:
        feed(s, add(1, 10, 'B', 60, "AAPL", 1500000));       //   back of the level
        feed(s, executed(1, 20, 300));                       // fully executed: leaves the book
        feed(s, executed(1, 21, 4));                         // 10 -> 6
        feed(s, digest(1, "AAPL", 0x2c03f42144411abaull));
        const auto& d = s.digests().at(0);
        check(d.fifo == 0x2c03f42144411abaull && d.golden == d.fifo, "digest after X, D+A, E matches Java");
        check(s.unknown_refs() == 0 && s.overfills() == 0 && s.counters_agree(), "no anomalies, books agree");
    }

    // Snapshot start rebuilds from scratch; an empty book digests like Java's empty book.
    {
        exsim::FeedSession s;
        initial_book(s);
        feed(s, system_event('R'));
        check(s.live_orders_fifo() == 0 && s.live_orders_golden() == 0 && s.resets() == 1, "snapshot start clears both books");
        check(s.counters_agree(), "both books' counters restart together after a snapshot");
        initial_book(s);
        feed(s, system_event('r'));
        feed(s, directory(2, "NVDA"));
        feed(s, digest(1, "AAPL", 0));
        feed(s, digest(2, "NVDA", 0));
        check(s.digests().at(0).fifo == 0x26efe282d4f8c985ull, "book rebuilt from a snapshot digests the same");
        check(s.digests().at(1).fifo == 0xdce01f9281abd955ull && s.digests().at(1).orders == 0, "empty book digest");
        feed(s, system_event('C'));
        feed(s, system_event('C'));
        check(s.end_of_day() == 2, "end of day counted per shard");
    }

    std::printf("%s (%d failures)\n", failures ? "FAILED" : "ALL PASSED", failures);
    return failures ? 1 : 0;
}
