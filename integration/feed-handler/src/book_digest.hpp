// Per-symbol book digest (spec/digest.md section 4), computed from any
// itch_feed_handler order-level book (FifoBook, GoldenFifoBook):
//
//   XXH64( sym ‖ for each resting order, BUY before SELL, best price first,
//          then queue order: u8 side ‖ i64 price ‖ i64 orderId ‖ i64 leaves )
//
// All integers little-endian, sym = 8 ASCII bytes right-padded with spaces.
#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "fh/parser/message.hpp"
#include "xxh64.hpp"

namespace exsim {

inline void put_i64(std::vector<uint8_t>& b, uint64_t v) {
    for (int i = 0; i < 8; ++i) b.push_back(static_cast<uint8_t>(v >> (8 * i)));
}

// `symbol` is the trimmed symbol; it is re-padded to 8 bytes.
template <class Book>
uint64_t symbol_digest(const Book& book, uint16_t locate, const std::string& symbol, std::size_t* orders = nullptr) {
    std::vector<uint8_t> b;
    b.reserve(8 + 25 * 64);
    for (std::size_t i = 0; i < 8; ++i) b.push_back(i < symbol.size() ? static_cast<uint8_t>(symbol[i]) : ' ');
    std::size_t n = 0;
    auto emit = [&](uint8_t side) {
        return [&, side](uint32_t price, uint64_t ref, uint32_t shares) {
            b.push_back(side);
            put_i64(b, price);
            put_i64(b, ref);
            put_i64(b, shares);
            ++n;
        };
    };
    book.for_each_order(locate, fh::Side::Buy, /*ascending=*/false, emit(1));  // best bid first
    book.for_each_order(locate, fh::Side::Sell, /*ascending=*/true, emit(2));  // best offer first
    if (orders) *orders = n;
    return xxh64(b.data(), b.size());
}

}  // namespace exsim
