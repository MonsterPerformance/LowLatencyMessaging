// The MPSC queues alone, without Aeron: maximum throughput, then latency at a fixed rate.
// Measured with Message as in aeron_subscriber, and for comparison with std::string,
// where every message also allocates and frees heap memory.
// The consumer reads one message at a time with pop(), or everything available with drain().
//
// ./queue_benchmark [--queue lockfree|mutex|both] [--seconds 3] [--rate 200000] [--consumer-core 9] [--producer-cores 4,5,6,7]

#include <algorithm>
#include <array>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <memory>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>
#include <mpsc/multiRingQueue.hpp>
#include <mpsc/mutexQueue.hpp>
#include "message.hpp"
#include "test_common.hpp"

using Clock = std::chrono::steady_clock;

constexpr auto maxProducers{4uz};
constexpr auto queueSize{1uz << 16};
constexpr auto messageLength{sizeof(Message::text)}; // as in UDP_throughput_test

struct Options
{
    double seconds{3.0};
    double rate{200'000.0};
    bool lockFree{true};
    bool mutex{true};
    int consumerCore{9};
    std::vector<int> producerCores{4, 5, 6, 7};
};

// Latencies in buckets that are exact up to 255 ns and within 1% above that.
class Histogram
{
public:
    void add(const std::int64_t latency)
    {
        const auto value = static_cast<std::uint64_t>(std::max<std::int64_t>(0, latency));
        const auto shift = std::max(0, static_cast<int>(std::bit_width(value)) - 8);
        ++buckets_[static_cast<std::size_t>(shift) * 256 + static_cast<std::size_t>(value >> shift)];
        ++count_;
        max_ = std::max(max_, value);
    }

    auto percentile(const double fraction) const
    {
        const auto wanted = static_cast<std::uint64_t>(static_cast<double>(count_) * fraction);
        std::uint64_t seen{0};
        std::size_t index{0};
        for (const auto count : buckets_)
        {
            seen += count;
            if (wanted < seen)
            {
                return (static_cast<std::uint64_t>(index % 256) << (index / 256));
            }
            ++index;
        }
        return max_;
    }

    auto max() const
    {
        return max_;
    }

private:
    std::array<std::uint64_t, 57 * 256> buckets_{};
    std::uint64_t count_{0};
    std::uint64_t max_{0};
};

struct Result
{
    std::uint64_t pushed{0};
    std::uint64_t consumed{0};
    std::uint64_t full{0};
    std::uint64_t damaged{0};
    double seconds{0.0};
    Histogram latency;
};

auto nowNs()
{
    return std::chrono::duration_cast<std::chrono::nanoseconds>(Clock::now().time_since_epoch()).count();
}

// rate 0: push as fast as possible. Otherwise every message carries its push time.
template <class Queue, class Item>
auto run(const Options& options,
         const double   rate,
         const bool     useDrain)
{
    const auto queue = std::make_unique<Queue>();
    const auto measureLatency{0 < rate};
    Result result;

    // On its own cache line: the producers read stop all the time, nobody writes next to it.
    struct alignas(128) Control
    {
        std::atomic<bool> go{false};
        std::atomic<bool> stop{false};
    } control;
    struct alignas(128) Totals
    {
        std::atomic<std::size_t> ready{0};
        std::atomic<std::size_t> finished{0};
        std::atomic<std::uint64_t> pushed{0};
        std::atomic<std::uint64_t> full{0};
    } totals;

    const auto produce = [&](const int coreID)
    {
        pinThreadToCore(pthread_self(), coreID);
        auto producer = std::move(queue->acquire().value());
        std::array<char, messageLength> text;
        text.fill('A');
        std::uint64_t myPushed{0};
        std::uint64_t myFull{0};
        ++totals.ready;
        while (!control.go)
        {
        }
        const auto interval = (measureLatency ? 1e9 / rate : 0.0);
        const auto start = static_cast<double>(nowNs());
        while (!control.stop.load(std::memory_order_relaxed))
        {
            if (measureLatency)
            {
                const auto due = start + static_cast<double>(myPushed + myFull) * interval;
                auto now = nowNs();
                while (static_cast<double>(now) < due)
                {
                    now = nowNs();
                }
                std::memcpy(text.data(), &now, sizeof(now));
            }
            if (producer.emplace(text.data(), text.size()).has_value())
            {
                ++myPushed;
            }
            else
            {
                ++myFull;
                std::this_thread::yield();
            }
        }
        totals.pushed += myPushed;
        totals.full += myFull;
        ++totals.finished;
    };

    const std::string expectedTail(messageLength - sizeof(std::int64_t), 'A'); // the push time comes before it
    const auto consume = [&](const Item& message)
    {
        ++result.consumed;
        // Reads the whole message, as a real consumer does. Otherwise the compiler skips the reading
        // and max/s shows how fast messages can be ignored.
        const std::string_view content(message.data(), message.size());
        if (messageLength != content.size() || content.substr(sizeof(std::int64_t)) != expectedTail)
        {
            ++result.damaged;
        }
        if (measureLatency)
        {
            std::int64_t sentAt{0};
            std::memcpy(&sentAt, message.data(), sizeof(sentAt));
            result.latency.add(nowNs() - sentAt);
        }
    };

    // Returns false when there was nothing to read.
    const auto consumeSome = [&]()
    {
        auto found{false};
        if (useDrain)
        {
            found = (0 < queue->drain([&](Item&& item)
            {
                const auto message = std::move(item); // taken out of the queue, as pop() does
                consume(message);
            }));
        }
        else
        {
            const auto message = queue->pop();
            found = message.has_value();
            if (found)
            {
                consume(*message);
            }
        }
        if (!found)
        {
            std::this_thread::yield();
        }
        return found;
    };

    std::vector<std::jthread> producers;
    for (const auto coreID : options.producerCores)
    {
        producers.emplace_back(produce, coreID);
    }
    while (options.producerCores.size() != totals.ready)
    {
        std::this_thread::yield();
    }

    const auto start = Clock::now();
    control.go = true;
    auto elapsed{0.0};
    while (elapsed < options.seconds)
    {
        for (auto budget{useDrain ? 1 : 256}; 0 < budget && consumeSome(); --budget)
        {
        }
        elapsed = std::chrono::duration<double>(Clock::now() - start).count();
    }
    control.stop = true;
    result.seconds = elapsed;
    const auto consumedInTime = result.consumed;

    // Not timed: empty the queue, so that every message can be accounted for.
    while (options.producerCores.size() != totals.finished)
    {
        consumeSome();
    }
    while (consumeSome())
    {
    }
    result.pushed = totals.pushed;
    result.full = totals.full;
    if (result.pushed != result.consumed)
    {
        throw std::runtime_error("pushed " + std::to_string(result.pushed) + " messages, but consumed " + std::to_string(result.consumed));
    }
    if (0 != result.damaged)
    {
        throw std::runtime_error(std::to_string(result.damaged) + " messages were damaged");
    }
    if (!measureLatency)
    {
        result.consumed = consumedInTime;
    }
    return result;
}

template <class Queue, class Item>
void report(const Options&         options,
            const std::string_view name,
            const bool             useDrain)
{
    const auto fastest = run<Queue, Item>(options, 0.0, useDrain);
    const auto paced = run<Queue, Item>(options, options.rate, useDrain);
    std::cout << std::setw(15) << name
              << std::setw(12) << static_cast<double>(fastest.consumed) / fastest.seconds
              << std::setw(10) << paced.latency.percentile(0.5)
              << std::setw(10) << paced.latency.percentile(0.99)
              << std::setw(10) << paced.latency.percentile(0.999)
              << std::setw(10) << paced.latency.percentile(0.9999)
              << std::setw(12) << paced.latency.max()
              << std::setw(10) << paced.full << std::endl;
}

template <class Item>
void compare(const Options&         options,
             const std::string_view messageName)
{
    std::cout << "\n" << messageName << "\n"
              << "          queue       max/s       p50       p99     p99.9    p99.99         max      full" << std::endl;
    using LockFree = mpsc::multiRingQueue<Item, queueSize, maxProducers>;
    using Mutex = mpsc::mutexQueue<Item, queueSize, maxProducers>;
    if (options.lockFree)
    {
        report<LockFree, Item>(options, "lockfree pop", false);
        report<LockFree, Item>(options, "lockfree drain", true);
    }
    if (options.mutex)
    {
        report<Mutex, Item>(options, "mutex pop", false);
        report<Mutex, Item>(options, "mutex drain", true);
    }
}

auto parseOptions(const std::vector<std::string>& arguments)
{
    Options options;
    if (0 != (arguments.size() % 2))
    {
        throw std::invalid_argument("every option needs a value");
    }
    for (auto argument = arguments.begin(); arguments.end() != argument; argument += 2)
    {
        const auto& name = *argument;
        const auto& value = *(argument + 1);
        if ("--seconds" == name)
        {
            options.seconds = parseNumber<double>(value);
        }
        else if ("--queue" == name)
        {
            const auto both{"both" == value};
            options.lockFree = ("lockfree" == value || both);
            options.mutex = ("mutex" == value || both);
            if (!options.lockFree && !options.mutex)
            {
                throw std::invalid_argument("--queue must be lockfree, mutex or both");
            }
        }
        else if ("--rate" == name)
        {
            options.rate = parseNumber<double>(value);
        }
        else if ("--consumer-core" == name)
        {
            options.consumerCore = parseNumber<int>(value);
        }
        else if ("--producer-cores" == name)
        {
            options.producerCores = parseCores(value);
        }
        else
        {
            throw std::invalid_argument("unknown option: " + name);
        }
    }
    if (!(0 < options.seconds && options.seconds <= 3600) || !(1 <= options.rate && options.rate <= 1e9))
    {
        throw std::invalid_argument("--seconds must be above 0 and at most 3600, --rate 1 to 1000000000");
    }
    if (options.producerCores.empty() || maxProducers < options.producerCores.size())
    {
        throw std::invalid_argument("--producer-cores needs 1 to 4 cores");
    }
    return options;
}

int main(int argc, char** argv)
{
    try
    {
        const auto options = parseOptions({argv + 1, argv + argc});
#ifndef __OPTIMIZE__
        std::cerr << "Warning: not an optimized build, configure with -DCMAKE_BUILD_TYPE=Release" << std::endl;
#endif
        // Fail here with a clear message, before any thread is started.
        for (const auto coreID : options.producerCores)
        {
            pinCurrentThread(coreID);
        }
        pinCurrentThread(options.consumerCore);

        std::cout << std::fixed << std::setprecision(0) << options.producerCores.size() << " producers, latency in ns at "
                  << options.rate << " messages/s per producer" << std::endl;
        compare<Message>(options, "Message, as in aeron_subscriber: 64 bytes, no heap memory");
        compare<std::string>(options, "std::string, for comparison");
        return 0;
    }
    catch (const std::exception& e)
    {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
}
