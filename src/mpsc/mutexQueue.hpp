#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <concepts>
#include <cstddef>
#include <expected>
#include <memory>
#include <mutex>
#include <utility>
#include <common/common.hpp>

namespace mpsc
{

// Multi-producer / single-consumer queue made of up to P private lanes, one per producer, each with
// its own std::mutex. The counterpart of mpsc::multiRingQueue with the same interface:
// - pop() locks a lane and takes one message;
// - drain() locks a lane once, swaps out everything in it, and handles the messages without the lock.
// Order is FIFO per producer only; there is no global order across producers.
// A push fails when N messages of that producer are waiting, not counting the ones drain() has taken over.
template <std::move_constructible T, std::size_t N, std::size_t P>
class mutexQueue
{
    static_assert(0 != N, "N must not be zero");
    static_assert(0 != P, "P must not be zero");

    // Room for N messages, reserved up front. Not thread-safe.
    class Buffer
    {
    public:
        Buffer() : cells_(std::make_unique_for_overwrite<lfq::detail::Cell<T>[]>(N))
        {
        }

        ~Buffer()
        {
            while (!empty())
            {
                pop();
            }
        }

        Buffer(const Buffer&) = delete;
        Buffer& operator=(const Buffer&) = delete;

        auto empty() const
        {
            return (0 == count_);
        }

        auto size() const
        {
            return count_;
        }

        // Only when size() is less than N.
        template <class... Args>
        void emplace(Args&&... args)
        {
            std::construct_at(&cells_[(head_ + count_) % N].value, std::forward<Args>(args)...);
            ++count_;
        }

        // front() and pop() only when not empty.
        auto& front()
        {
            return cells_[head_].value;
        }

        void pop()
        {
            std::destroy_at(&cells_[head_].value);
            head_ = (head_ + 1) % N;
            --count_;
        }

        // Exchanges three members, no message is touched.
        void swap(Buffer& other) noexcept
        {
            std::swap(cells_, other.cells_);
            std::swap(head_, other.head_);
            std::swap(count_, other.count_);
        }

    private:
        std::unique_ptr<lfq::detail::Cell<T>[]> cells_;
        std::size_t head_{0};
        std::size_t count_{0};
    };

    // Each side knows only its own data. They meet when drain() swaps the two.
    struct Lane
    {
        alignas(lfq::kCacheLine) std::mutex mutex;
        Buffer producerData;              // guarded by mutex
        std::atomic<std::size_t> size{0}; // producerData.size(), lets the consumer skip the lock of an empty lane

        // Consumer only: what drain() has taken over and not handled yet
        alignas(lfq::kCacheLine) Buffer consumerData;

        // Producer side.
        template <class... Args>
        std::expected<void, lfq::QueueFull> emplace(Args&&... args)
        {
            const std::scoped_lock lock(mutex);
            if (N <= producerData.size())
            {
                return std::unexpected(lfq::QueueFull{});
            }
            producerData.emplace(std::forward<Args>(args)...);
            size.store(producerData.size(), std::memory_order_release);
            return {};
        }

        // Consumer side.
        auto empty() const
        {
            return (consumerData.empty() && 0 == size.load(std::memory_order_acquire));
        }

        // Consumer side, only when the lane is not empty: one message, one lock.
        T popOne()
        {
            if (!consumerData.empty())
            {
                return take(consumerData); // left over from a drain() that stopped early
            }
            const std::scoped_lock lock(mutex);
            size.store(producerData.size() - 1, std::memory_order_relaxed);
            return take(producerData);
        }

        // Consumer side, only when the lane is not empty: one lock for all messages.
        T drainOne()
        {
            if (consumerData.empty())
            {
                const std::scoped_lock lock(mutex);
                consumerData.swap(producerData);
                size.store(0, std::memory_order_relaxed);
            }
            return take(consumerData);
        }

        // Consumer side.
        auto available() const
        {
            return (consumerData.size() + size.load(std::memory_order_acquire));
        }

    private:
        static T take(Buffer& from)
        {
            T item(std::move(from.front()));
            from.pop();
            return item;
        }
    };

public:
    // Handle owned by one producer thread. It must be used by one thread at a time.
    class Producer
    {
    public:
        Producer(Producer&& other) noexcept : lane_(std::exchange(other.lane_, nullptr))
        {
        }

        Producer& operator=(Producer&& other) noexcept
        {
            lane_ = std::exchange(other.lane_, nullptr);
            return *this;
        }

        Producer(const Producer&) = delete;
        Producer& operator=(const Producer&) = delete;

        template <class... Args>
            requires std::constructible_from<T, Args...>
        [[nodiscard]] std::expected<void, lfq::QueueFull> emplace(Args&&... args)
        {
            return lane_->emplace(std::forward<Args>(args)...);
        }

        [[nodiscard]] std::expected<void, lfq::QueueFull> push(T v)
        {
            return lane_->emplace(std::move(v));
        }

    private:
        friend class mutexQueue;

        explicit Producer(Lane* lane) noexcept : lane_(lane)
        {
        }

        Lane* lane_;
    };

    mutexQueue() = default;
    mutexQueue(const mutexQueue&) = delete;
    mutexQueue& operator=(const mutexQueue&) = delete;

    // Hands out one of the P lanes. Handles are never returned.
    [[nodiscard]] std::expected<Producer, lfq::NoFreeProducer> acquire()
    {
        const std::scoped_lock lock(registerMutex_);
        if (P <= registered_)
        {
            return std::unexpected(lfq::NoFreeProducer{});
        }
        auto& lane = lanes_[registered_];
        ++registered_;
        return Producer(&lane);
    }

    // Consumer side only: round-robin over the producers.
    [[nodiscard]] std::expected<T, lfq::QueueEmpty> pop()
    {
        for (std::size_t tried{0}; tried < P; ++tried)
        {
            auto& lane = lanes_[cursor_];
            cursor_ = (cursor_ + 1) % P;
            if (!lane.empty())
            {
                return lane.popOne();
            }
        }
        return std::unexpected(lfq::QueueEmpty{});
    }

    // Consumer side only: hands over up to limitPerRing messages of every producer, one after another.
    // fn runs without a lock. If fn throws, its message counts as consumed and the rest stay in the queue.
    template <class Fn>
        requires std::invocable<Fn&, T&&>
    std::size_t drain(Fn&& fn, const std::size_t limitPerRing = N)
    {
        std::size_t total{0};
        for (auto& lane : lanes_)
        {
            for (auto left = std::min(lane.available(), limitPerRing); 0 < left; --left)
            {
                auto item = lane.drainOne();
                ++total;
                fn(std::move(item));
            }
        }
        return total;
    }

private:
    std::mutex registerMutex_;
    std::size_t registered_{0};
    alignas(lfq::kCacheLine) std::size_t cursor_{0};
    std::array<Lane, P> lanes_;
};

}
