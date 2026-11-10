#include <array>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <iostream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <aeron/Aeron.h>
#include <mpsc/multiRingQueue.hpp>
#include "aeron_common.hpp"
#include "message.hpp"

auto mainLoopCoreID{11};
decltype(mainLoopCoreID) brokerCoreID[] = {9, 4, 5, 6, 7};
constexpr const char* targetChannel[] = {
        "aeron:ipc?endpoint=IPC",
        "aeron:udp?endpoint=127.0.0.1:40001",
        "aeron:udp?endpoint=127.0.0.1:40002",
        "aeron:udp?endpoint=127.0.0.1:40003",
        "aeron:udp?endpoint=127.0.0.1:40004"
    };
constexpr auto publisherPoolSize{sizeof(targetChannel) / sizeof(targetChannel[0])};
constexpr auto queueSize{1 << 16};
constexpr auto streamID{73};
constexpr auto drainLimit{1024}; // messages taken per channel before they are printed
constexpr auto reportInterval{std::chrono::seconds(1)};

// Messages of one channel that never reached the main loop. Written by its broker thread only.
struct alignas(cacheLineSize) LossCounters
{
    std::atomic<std::uint64_t> queueFull{0};
    std::atomic<std::uint64_t> tooLong{0};
};

using namespace aeron;

int main(int argc, char** argv)
{
    // ./aeron_subscriber <mainLoopCoreID> <IPCbrokerCoreID> <UDP1brokerCoreID> <UDP2brokerCoreID> <UDP3brokerCoreID> <UDP4brokerCoreID>
    auto numberOfChannels{argc - 2};
    if (0 < numberOfChannels)
    {
        mainLoopCoreID = std::stoi(argv[1]);
        if (static_cast<int>(publisherPoolSize) < numberOfChannels)
        {
            numberOfChannels = publisherPoolSize;
        }
        for (auto i = 0; i < numberOfChannels; ++i)
        {
            brokerCoreID[i] = std::stoi(argv[i + 2]);
        }
    }
    else
    {
        numberOfChannels = publisherPoolSize;
    }

    std::cout << "[Server] main loop core ID = " << mainLoopCoreID << std::endl;
    for (auto i = 0; i < numberOfChannels; ++i)
    {
        std::cout << "[Server] " << targetChannel[i] << ", broker core ID = " << brokerCoreID[i] << std::endl;
    }

    // Pin the main thread to mainLoopCoreID
    pinThreadToCore(pthread_self(), mainLoopCoreID);

    auto lockFreeQueue = std::make_unique<mpsc::multiRingQueue<Message, queueSize, publisherPoolSize>>();
    Context context;
    context.preTouchMappedMemory(true); // page in Aeron's buffers when they are mapped, not on the first messages
    Aeron aeron(context);
    std::mutex outputMutex;
    std::array<LossCounters, publisherPoolSize> lossCounters;
    std::vector<std::jthread> brokerThread(numberOfChannels);
    
    // Define the thread function for each publisher channel
    const auto threadFunction = [&aeron, &lockFreeQueue, &outputMutex](const auto& channel, const auto streamID, LossCounters& losses)
    {
        try
        {
            const auto subscriptionID = aeron.addSubscription(channel, streamID);
            auto subscription = aeron.findSubscription(subscriptionID);
            while (subscription == nullptr)
            {
                std::this_thread::sleep_for(std::chrono::milliseconds(1));
                subscription = aeron.findSubscription(subscriptionID);
            }
            
            {
                std::unique_lock lock(outputMutex);
                std::cout << "[Server] listen to: " << channel << ", added subscription ID: " << subscriptionID << std::endl;
            }

            auto producer = lockFreeQueue->acquire();
            if (producer.has_value())
            {
                auto queue = std::move(producer.value());
                const auto onMessageReceived = [&queue, &losses](auto& buffer, auto offset, auto length, auto&)
                {
                    const auto size = static_cast<std::size_t>(length);
                    if (sizeof(Message::text) < size)
                    {
                        losses.tooLong.fetch_add(1, std::memory_order_relaxed);
                    }
                    else if (!queue.emplace(reinterpret_cast<const char*>(buffer.buffer() + offset), size).has_value())
                    {
                        losses.queueFull.fetch_add(1, std::memory_order_relaxed);
                    }
                };

                while (true)
                {
                    if (subscription->poll(onMessageReceived, 10) == 0)
                    {
                        std::this_thread::yield();
                    }
                }
            }
            else
            {
                std::unique_lock lock(outputMutex);
                std::cout << "Queue pool is empty" << std::endl;
            }
        } 
        catch (const std::exception& e)
        {
            std::unique_lock lock(outputMutex);
            std::cerr << "Error: " << e.what() << std::endl;
        }
    };

    // Start the threads for each publisher channel
    for (auto i = 0; i < numberOfChannels; ++i)
    {
        brokerThread[i] = std::jthread(threadFunction, targetChannel[i], streamID, std::ref(lossCounters[i]));
        // Pin each broker thread to brokerCoreID[i]
        pinThreadToCore(brokerThread[i].native_handle(), brokerCoreID[i]);
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    // Prints to stderr, so it stays visible when the messages go to a file or /dev/null
    std::uint64_t reportedLosses{0};
    const auto reportLosses = [&]()
    {
        std::uint64_t queueFull{0};
        std::uint64_t tooLong{0};
        for (const auto& losses : lossCounters)
        {
            queueFull += losses.queueFull.load(std::memory_order_relaxed);
            tooLong += losses.tooLong.load(std::memory_order_relaxed);
        }
        if (reportedLosses != (queueFull + tooLong))
        {
            reportedLosses = queueFull + tooLong;
            std::unique_lock lock(outputMutex);
            std::cerr << "[Server] messages lost so far: " << queueFull << " (queue full), "
                      << tooLong << " (longer than " << sizeof(Message::text) << " bytes)" << std::endl;
        }
    };

    // Consume messages from the lock-free queue: take a batch, then print it with one write
    // Room for the largest batch of all channels. Filling it here also touches every memory page,
    // so nothing is allocated or paged in later.
    std::string output(publisherPoolSize * drainLimit * sizeof(Message), '\0');
    auto now = std::chrono::steady_clock::now();
    auto nextReport = now + reportInterval;
    while (true)
    {
        output.clear();
        const auto count = lockFreeQueue->drain([&output](const Message& message)
        {
            // here we do some magic with message received from the queue
            output.append(message.data(), message.size());
            output.push_back('\n');
        }, drainLimit);

        if (0 < count)
        {
            std::unique_lock lock(outputMutex);
            std::cout.write(output.data(), static_cast<std::streamsize>(output.size()));
            std::cout.flush();
        }
        else
        {
            std::this_thread::yield();
        }

        now = std::chrono::steady_clock::now();
        if (nextReport <= now)
        {
            nextReport = now + reportInterval;
            reportLosses();
        }
    }

    return 0;
}
