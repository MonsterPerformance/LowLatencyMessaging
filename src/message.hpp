#pragma once
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <limits>
#include <type_traits>

constexpr std::size_t cacheLineSize{64};

// One received message, stored in place: no heap memory, one cache line per message.
struct alignas(cacheLineSize) Message
{
    std::uint8_t length;
    char text[cacheLineSize - sizeof(length)];

    // The caller checks that size is at most sizeof(text).
    Message(const char*       source,
            const std::size_t size) : length(static_cast<std::uint8_t>(size))
    {
        std::memcpy(text, source, size);
    }

    const char* data() const
    {
        return text;
    }

    auto size() const
    {
        return static_cast<std::size_t>(length);
    }
};

static_assert(cacheLineSize == sizeof(Message) && cacheLineSize == alignof(Message));
static_assert(sizeof(Message::text) <= std::numeric_limits<std::uint8_t>::max(), "length is too small for this text");
static_assert(std::is_trivially_copyable_v<Message>);
