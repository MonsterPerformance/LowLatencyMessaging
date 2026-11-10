#pragma once
#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iomanip>
#include <iostream>
#include <iterator>
#include <memory>
#include <mutex>
#include <random>
#include <ranges>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <vector>
#include <aeron/Aeron.h>
#include <mpsc/multiRingQueue.hpp>
#include <mpsc/mutexQueue.hpp>
#include "message.hpp"
#include "test_common.hpp"

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;

// The engine of UDP_throughput_test and IPC_throughput_test:
// publishers -> Aeron -> MPSC queue -> one consumer, one channel per publisher.
// The receive path copies aeron_subscriber.cpp (one pinned thread per channel, one ring per channel),
// but the consumer counts the messages instead of printing them.

constexpr auto maxClients{4uz};
constexpr auto streamID{73};
constexpr auto queueSize{1uz << 16};
constexpr auto fragmentLimit{10};
constexpr auto messageLength{sizeof(Message::text)};
constexpr auto messagePoolSize{1024uz};
constexpr auto drainLimit{256uz};
constexpr auto setupTimeout{10s};
constexpr auto drainTimeout{10s};

using LockFreeQueue = mpsc::multiRingQueue<Message, queueSize, maxClients>;
using MutexQueue = mpsc::mutexQueue<Message, queueSize, maxClients>;

struct Channel
{
    std::string address;
    std::string name; // messages are <name>:<random capital letters>, all names have the same length
};

struct Options
{
    std::vector<Channel> channels; // one client per channel, at most maxClients
    double seconds{10.0};
    std::size_t clients{1};
    bool lockFree{true};
    bool mutex{false};
    bool idleSleep{false};
    int consumerCore{9};
    std::vector<int> subscriberCores;
    std::vector<int> publisherCores;
};

// One writer per counter, so a relaxed load + store is enough.
struct alignas(64) Counter
{
    std::atomic<std::uint64_t> value{0};

    void increment()
    {
        value.store(value.load(std::memory_order_relaxed) + 1, std::memory_order_relaxed);
    }

    auto get() const
    {
        return value.load(std::memory_order_relaxed);
    }
};

struct Shared
{
    std::array<Counter, maxClients> sent;
    std::array<Counter, maxClients> received;
    std::array<Counter, maxClients> dropped;
    std::atomic<std::size_t> ready{0};
    std::atomic<bool> go{false};
    std::atomic<bool> failed{false};
    std::mutex errorMutex;
    std::string error;

    void fail(const std::string& message)
    {
        const std::scoped_lock lock(errorMutex);
        if (error.empty())
        {
            error = message;
        }
        failed = true;
    }

    void throwIfFailed()
    {
        if (failed)
        {
            const std::scoped_lock lock(errorMutex);
            throw std::runtime_error(error);
        }
    }
};

inline auto sum(const std::array<Counter, maxClients>& counters)
{
    auto total{0ull};
    for (const auto& counter : counters)
    {
        total += counter.get();
    }
    return total;
}

// Prepared up front, so the random generator does not limit the publisher.
inline auto makeMessages(const std::string& name)
{
    const auto prefix{name + ":"};
    std::mt19937 generator(std::random_device{}());
    std::uniform_int_distribution distribution(static_cast<int>('A'), static_cast<int>('Z'));
    std::vector<std::string> messages(messagePoolSize);
    for (auto& message : messages)
    {
        message = prefix;
        std::generate_n(std::back_inserter(message), messageLength - prefix.size(), [&]()
        {
            return static_cast<char>(distribution(generator));
        });
    }
    return messages;
}

inline void publish(const std::stop_token stopToken,
                    Shared&               shared,
                    const Channel&        channel,
                    const std::size_t     client,
                    const int             coreID)
{
    try
    {
        // Pinned before the Aeron client starts, as in the publishers
        pinCurrentThread(coreID);
        const auto messages = makeMessages(channel.name);

        aeron::Context context;
        aeron::Aeron aeron(context);
        const auto publicationID = aeron.addPublication(channel.address, streamID);
        auto publication = aeron.findPublication(publicationID);
        while (nullptr == publication && !stopToken.stop_requested())
        {
            std::this_thread::sleep_for(1ms);
            publication = aeron.findPublication(publicationID);
        }
        while (!stopToken.stop_requested() && !publication->isConnected())
        {
            std::this_thread::sleep_for(1ms);
        }

        ++shared.ready;
        while (!shared.go && !stopToken.stop_requested())
        {
            std::this_thread::yield();
        }

        auto& sent = shared.sent[client];
        auto index{0uz};
        while (!stopToken.stop_requested())
        {
            const auto& message = messages[index];
            const aeron::AtomicBuffer buffer(reinterpret_cast<std::uint8_t*>(const_cast<char*>(message.data())), message.size());
            const auto result = publication->offer(buffer, 0, static_cast<aeron::util::index_t>(message.size()));
            if (0 < result)
            {
                sent.increment();
                index = (index + 1) % messagePoolSize;
            }
            else if (aeron::BACK_PRESSURED == result || aeron::ADMIN_ACTION == result)
            {
                std::this_thread::yield();
            }
            else
            {
                throw std::runtime_error("publisher " + channel.address + " lost its connection, offer() = " + std::to_string(result));
            }
        }

        // Keep the publication open until the main thread has seen everything arrive.
        --shared.ready;
        while (shared.go)
        {
            std::this_thread::sleep_for(1ms);
        }
    }
    catch (const std::exception& e)
    {
        shared.fail(e.what());
    }
}

template <class Queue>
void subscribe(const std::stop_token stopToken,
               Shared&               shared,
               aeron::Aeron&         aeron,
               Queue&                messageQueue,
               const Channel&        channel,
               const std::size_t     client,
               const int             coreID,
               const bool            idleSleep)
{
    try
    {
        pinCurrentThread(coreID);

        const auto subscriptionID = aeron.addSubscription(channel.address, streamID);
        auto subscription = aeron.findSubscription(subscriptionID);
        while (nullptr == subscription && !stopToken.stop_requested())
        {
            std::this_thread::sleep_for(1ms);
            subscription = aeron.findSubscription(subscriptionID);
        }

        auto producer = messageQueue.acquire();
        if (!producer.has_value())
        {
            throw std::runtime_error("Queue pool is empty");
        }
        auto queue = std::move(producer.value());

        auto& received = shared.received[client];
        auto& dropped = shared.dropped[client];
        const auto onMessageReceived = [&](auto& buffer, auto offset, auto length, auto&)
        {
            const auto size = static_cast<std::size_t>(length);
            if (sizeof(Message::text) < size)
            {
                shared.fail("received a message of " + std::to_string(size) + " bytes from another publisher");
                return;
            }
            if (!queue.emplace(reinterpret_cast<const char*>(buffer.buffer() + offset), size).has_value())
            {
                dropped.increment();
            }
            received.increment();
        };

        ++shared.ready;
        while (!stopToken.stop_requested())
        {
            if (0 == subscription->poll(onMessageReceived, fragmentLimit))
            {
                if (idleSleep)
                {
                    std::this_thread::sleep_for(1ms);
                }
                else
                {
                    std::this_thread::yield(); // same idle strategy as aeron_subscriber.cpp
                }
            }
        }
    }
    catch (const std::exception& e)
    {
        shared.fail(e.what());
    }
}

template <class Condition>
void waitFor(Shared&                    shared,
             const Clock::duration      timeout,
             const std::string_view     what,
             Condition&&                condition)
{
    const auto deadline = Clock::now() + timeout;
    while (!condition())
    {
        shared.throwIfFailed();
        if (deadline < Clock::now())
        {
            throw std::runtime_error("timeout: " + std::string(what));
        }
    }
}

// Returns true when every message sent was received and accounted for.
template <class Queue>
auto runTest(const Options&         options,
             aeron::Aeron&          aeron,
             const std::string_view queueName)
{
    const auto clients = options.clients;
    const auto messageQueue = std::make_unique<Queue>();
    Shared shared;
    auto consumed{0ull};
    auto malformed{0ull};
    const auto separator = options.channels.front().name.size();

    const auto consumeSome = [&]()
    {
        const auto count = messageQueue->drain([&](const Message& message)
        {
            ++consumed;
            if (messageLength != message.size() || ':' != message.data()[separator])
            {
                ++malformed;
            }
        }, drainLimit);
        if (0 == count)
        {
            std::this_thread::yield();
        }
        return (0 < count);
    };

    // Declared last: on an exception the threads stop before anything they use is destroyed.
    std::vector<std::jthread> subscribers;
    std::vector<std::jthread> publishers;
    struct ReleasePublishers
    {
        std::atomic<bool>& go;

        ~ReleasePublishers()
        {
            go = false;
        }
    } const releasePublishers{shared.go};

    for (const auto client : std::views::iota(0uz, clients))
    {
        subscribers.emplace_back(subscribe<Queue>, std::ref(shared), std::ref(aeron), std::ref(*messageQueue), std::cref(options.channels[client]), client, options.subscriberCores[client], options.idleSleep);
    }
    waitFor(shared, setupTimeout, "subscriptions are not ready", [&]()
    {
        std::this_thread::sleep_for(1ms);
        return (clients == shared.ready);
    });
    for (const auto client : std::views::iota(0uz, clients))
    {
        publishers.emplace_back(publish, std::ref(shared), std::cref(options.channels[client]), client, options.publisherCores[client]);
    }
    waitFor(shared, setupTimeout, "publishers are not connected", [&]()
    {
        std::this_thread::sleep_for(1ms);
        return ((2 * clients) == shared.ready);
    });

    // Publishers send for the requested time
    const auto duration = std::chrono::duration_cast<Clock::duration>(std::chrono::duration<double>(options.seconds));
    const auto start = Clock::now();
    const auto deadline = start + duration;
    shared.go = true;
    auto now = start;
    while (now < deadline)
    {
        consumeSome();
        now = Clock::now();
    }
    shared.throwIfFailed();

    // Stop sending, then consume everything still in flight. The clock stops at the last message,
    // so the rate covers every message that was sent.
    const auto drainSome = [&]()
    {
        const auto drained = consumeSome();
        if (drained)
        {
            now = Clock::now();
        }
        return drained;
    };
    for (auto& publisher : publishers)
    {
        publisher.request_stop();
    }
    waitFor(shared, drainTimeout, "publishers did not stop", [&]()
    {
        drainSome();
        return (clients == shared.ready);
    });
    const auto sent = sum(shared.sent);
    waitFor(shared, drainTimeout, "sent messages never arrived", [&]()
    {
        drainSome();
        return (sent <= sum(shared.received));
    });
    while (drainSome())
    {
    }
    const auto elapsed = std::chrono::duration<double>(now - start).count();
    shared.go = false;
    publishers.clear();
    subscribers.clear();
    while (consumeSome())
    {
    }
    shared.throwIfFailed();

    const auto received = sum(shared.received);
    const auto dropped = sum(shared.dropped);
    const auto passed{0 < consumed && sent == received && received == (consumed + dropped) && 0 == malformed};

    std::cout << std::setw(7) << clients
              << std::setw(10) << queueName
              << std::setw(10) << std::setprecision(2) << elapsed
              << std::setw(14) << sent
              << std::setw(14) << consumed
              << std::setw(12) << dropped
              << std::setw(14) << std::setprecision(0) << static_cast<double>(consumed) / elapsed
              << std::setw(8) << (passed ? "OK" : "FAILED") << std::endl;
    if (!passed)
    {
        std::cerr << "sent " << sent << ", received " << received << ", consumed " << consumed
                  << ", dropped " << dropped << ", malformed " << malformed << std::endl;
    }
    return passed;
}

// options comes with the channels and default cores of the test.
inline auto parseOptions(const std::vector<std::string>& arguments,
                         Options                         options)
{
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
        else if ("--clients" == name)
        {
            const auto clients = parseNumber<int>(value);
            if (clients < 1 || static_cast<int>(options.channels.size()) < clients)
            {
                throw std::invalid_argument("--clients must be 1" + (1 < options.channels.size() ? " to " + std::to_string(options.channels.size()) : ""));
            }
            options.clients = static_cast<std::size_t>(clients);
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
        else if ("--idle" == name)
        {
            if ("sleep" != value && "yield" != value)
            {
                throw std::invalid_argument("--idle must be sleep or yield");
            }
            options.idleSleep = ("sleep" == value);
        }
        else if ("--consumer-core" == name)
        {
            options.consumerCore = parseNumber<int>(value);
        }
        else if ("--subscriber-cores" == name)
        {
            options.subscriberCores = parseCores(value);
        }
        else if ("--publisher-cores" == name)
        {
            options.publisherCores = parseCores(value);
        }
        else
        {
            throw std::invalid_argument("unknown option: " + name);
        }
    }
    if (!(0 < options.seconds && options.seconds <= 86400))
    {
        throw std::invalid_argument("--seconds must be above 0 and at most 86400");
    }
    if (options.subscriberCores.size() < options.clients || options.publisherCores.size() < options.clients)
    {
        throw std::invalid_argument("one subscriber core and one publisher core is needed per client");
    }
    return options;
}

// Returns the exit code of the program.
inline int runThroughputTest(const std::vector<std::string>& arguments,
                             const Options&                  defaults)
{
    try
    {
        const auto options = parseOptions(arguments, defaults);
#ifndef __OPTIMIZE__
        std::cerr << "Warning: not an optimized build, configure with -DCMAKE_BUILD_TYPE=Release" << std::endl;
#endif

        pinCurrentThread(options.consumerCore);
        aeron::Context context;
        aeron::Aeron aeron(context);

        std::cout << std::fixed << messageLength << "-byte messages\n"
                  << "clients     queue   seconds          sent      consumed     dropped    messages/s  result" << std::endl;
        auto passed{true};
        if (options.lockFree)
        {
            passed = runTest<LockFreeQueue>(options, aeron, "lockfree") && passed;
        }
        if (options.mutex)
        {
            passed = runTest<MutexQueue>(options, aeron, "mutex") && passed;
        }
        return (passed ? 0 : 1);
    }
    catch (const std::exception& e)
    {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
}
