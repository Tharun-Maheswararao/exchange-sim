// One subscriber's view of the exchange feed (spec/md-feed.md), independent of
// the socket: feed it message bodies, read back the books and digests.
//
// Book messages (R, A, E, X, D) go through itch_feed_handler's own ITCH parser
// (fh::decode) into two of its books: the optimized FifoBook and the
// GoldenFifoBook reference. The exchange-specific messages are handled here:
//   S  system event: 'R' snapshot start (rebuild from scratch), 'C' end of day
//   G  book digest: the engine's per-symbol digest at EndOfDay; both books
//      compute their own digest of the same symbol at that moment.
#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "book_digest.hpp"
#include "fh/book/apply.hpp"
#include "fh/book/fifo_book.hpp"
#include "fh/book/golden_fifo_book.hpp"
#include "fh/parser/endian.hpp"
#include "fh/parser/parser.hpp"

namespace exsim {

struct DigestRecord {
    std::string symbol;
    uint64_t engine = 0;  // from the feed's G message
    uint64_t fifo = 0;    // computed from FifoBook
    uint64_t golden = 0;  // computed from GoldenFifoBook
    std::size_t orders = 0;
};

class FeedSession {
public:
    // Sized for an exchange-sim run (tens of thousands of live orders), not a
    // full Nasdaq day: the defaults would reserve several GB.
    static fh::FifoBookConfig small_config() {
        fh::FifoBookConfig c;
        c.max_orders = 1u << 20;
        c.max_levels = 1u << 19;
        c.order_map_slots = std::size_t{1} << 21;
        c.max_windows = 4096;
        return c;
    }

    FeedSession() : fifo_(std::make_unique<Fifo>(small_config())), golden_(std::make_unique<Golden>()) {}

    // One message body (type byte first), without its 2-byte length prefix.
    void on_message(const uint8_t* m, uint16_t len) {
        ++messages_;
        if (len == 0) return;
        switch (m[0]) {
            case 'S':
                if (len >= 12) on_system(static_cast<char>(m[11]));
                return;
            case 'G':
                if (len >= 27) on_digest(fh::load_be16(m + 1), m + 11, fh::load_be64(m + 19));
                return;
            default: {
                fh::Msg msg{};
                if (fh::decode(m, len, msg, parse_)) {
                    fh::apply(*fifo_, msg);
                    fh::apply(*golden_, msg);
                }
            }
        }
    }

    const std::vector<DigestRecord>& digests() const { return digests_; }
    uint64_t messages() const { return messages_; }
    uint64_t snapshots() const { return snapshots_; }
    uint64_t resets() const { return resets_; }
    uint64_t end_of_day() const { return end_of_day_; }
    std::size_t live_orders_fifo() const { return fifo_->order_count(); }
    std::size_t live_orders_golden() const { return golden_->order_count(); }
    bool capacity_ok() const { return fifo_->fifo_counters().capacity_ok(); }
    // Both books keep these identically; non-zero means the feed and the book disagree.
    uint64_t unknown_refs() const { return fifo_->counters().unknown_ref + golden_->counters().unknown_ref; }
    uint64_t overfills() const { return fifo_->counters().overfill + golden_->counters().overfill; }
    bool counters_agree() const { return fifo_->counters() == golden_->counters(); }

    const fh::FifoBook<false>& fifo() const { return *fifo_; }

private:
    using Fifo = fh::FifoBook<false>;
    using Golden = fh::GoldenFifoBook<false>;

    void on_system(char code) {
        if (code == 'R') {  // snapshot start: what follows is the whole book
            ++snapshots_;
            if (fifo_->order_count() > 0 || golden_->order_count() > 0) {
                // Fresh books, so both start from zeroed counters again.
                fifo_ = std::make_unique<Fifo>(small_config());
                golden_ = std::make_unique<Golden>();
                ++resets_;
            }
        } else if (code == 'C') {
            ++end_of_day_;
        }
    }

    void on_digest(uint16_t locate, const uint8_t* stock, uint64_t engine) {
        DigestRecord r;
        r.symbol = fh::trim_fixed_symbol(reinterpret_cast<const char*>(stock));
        r.engine = engine;
        r.fifo = symbol_digest(*fifo_, locate, r.symbol, &r.orders);
        r.golden = symbol_digest(*golden_, locate, r.symbol);
        digests_.push_back(std::move(r));
    }

    std::unique_ptr<Fifo> fifo_;
    std::unique_ptr<Golden> golden_;
    fh::ParseStats parse_;
    std::vector<DigestRecord> digests_;
    uint64_t messages_ = 0, snapshots_ = 0, resets_ = 0, end_of_day_ = 0;
};

}  // namespace exsim
