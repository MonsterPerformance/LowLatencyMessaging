#pragma once
#include <cstring>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>
#include "aeron_common.hpp"

// Helpers shared by the throughput tests and queue_benchmark.

inline void pinCurrentThread(const int coreID)
{
    try
    {
        pinThreadToCore(pthread_self(), coreID);
    }
    catch (const std::exception& e)
    {
        throw std::runtime_error("cannot pin to core " + std::to_string(coreID) + ", choose other cores with the --*-core(s) options: " + e.what());
    }
}

template <class T>
auto parseNumber(const std::string& text)
{
    std::istringstream stream(text);
    T value{};
    if (!(stream >> value) || !stream.eof())
    {
        throw std::invalid_argument("not a number: '" + text + "'");
    }
    return value;
}

inline auto parseCores(const std::string& text)
{
    std::vector<int> cores;
    std::istringstream stream(text);
    for (std::string item; std::getline(stream, item, ',');)
    {
        cores.push_back(parseNumber<int>(item));
    }
    return cores;
}
