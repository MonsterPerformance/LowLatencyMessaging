#pragma once
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <iostream>
#include <random>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>
#include <aeron/Aeron.h>
#include "aeron_common.hpp"
#include "message.hpp"

// Shared by aeron_IPC_publisher and aeron_UDP_publisher.

constexpr auto streamID{73};

inline auto generateRandomString(const std::size_t size)
{
    static const std::string characters{"ABCDEFGHIJKLMNOPQRSTUVWXYZ"};
    static std::mt19937 generator(std::random_device{}());
    static std::uniform_int_distribution<std::size_t> distribution(0, characters.size() - 1);
    std::string randomString(size, '\0');
    std::generate_n(randomString.begin(), size, []()
    {
        return characters[distribution(generator)];
    });
    return randomString;
}

// The whole text must be a number from minimum to maximum: "7x" and "" are errors.
inline auto parseNumber(const std::string& text,
                        const std::string& name,
                        const int          minimum,
                        const int          maximum)
{
    std::size_t used{0};
    auto number{0};
    try
    {
        number = std::stoi(text, &used);
    }
    catch (const std::exception&)
    {
        used = 0;
    }
    if (0 == used || text.size() != used || number < minimum || maximum < number)
    {
        throw std::invalid_argument(name + " must be a number from " + std::to_string(minimum) + " to " + std::to_string(maximum) + ", got '" + text + "'");
    }
    return number;
}

// Call it before the Aeron client starts, so that the client's own thread runs on the same core.
inline void pinPublisher(const std::string& core)
{
    const auto coreID = parseNumber(core, "core", 0, CPU_SETSIZE - 1);
    pinThreadToCore(pthread_self(), coreID);
    std::cout << "[Client] pinned to core " << coreID << std::endl;
}

// Sends random messages that start with "<name>:" and fill Message::text.
inline void publish(const std::string& targetChannel,
                    const std::string& name)
{
    const auto prefix{name + ":"};
    const auto randomLength{sizeof(Message::text) - prefix.size()};
    std::cout << "[Client] stream ID: " << streamID << std::endl;

    aeron::Context context;
    context.preTouchMappedMemory(true); // page in Aeron's buffers when they are mapped, not on the first messages
    aeron::Aeron aeron(context);

    const auto publicationID = aeron.addPublication(targetChannel, streamID);
    auto publication = aeron.findPublication(publicationID);
    while (nullptr == publication)
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
        publication = aeron.findPublication(publicationID);
    }
    std::cout << "[Client] connecting to server..." << std::endl;

    while (!publication->isConnected())
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }

    std::cout << "[Client] connected to: " << targetChannel << ", added publication ID: " << publicationID << std::endl;
    std::cout << "[Client] sending message..." << std::endl;

    for (auto i = 0; i < 100'000'000; ++i)
    {
        const auto message{prefix + generateRandomString(randomLength)};
        std::vector<std::uint8_t> buffer(message.begin(), message.end());
        const aeron::AtomicBuffer srcBuffer(buffer.data(), buffer.size());

        while (publication->offer(srcBuffer, 0, srcBuffer.capacity()) < 0)
        {
            std::this_thread::yield();
        }
    }

    std::cout << "[Client] sent successfully!" << std::endl;
}
