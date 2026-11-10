// Throughput of 1-4 UDP publishers -> Aeron -> MPSC queue -> one consumer.
// The queue is mpsc::multiRingQueue (lockfree), mpsc::mutexQueue (mutex) or both in turn (both).
// Needs a running media driver. --clients 1 to 4, one per port.
//
// ./UDP_throughput_test [--seconds 10] [--clients 1] [--queue lockfree|mutex|both] [--idle yield|sleep]
//                       [--consumer-core 9] [--subscriber-cores 4,5,6,7] [--publisher-cores 0,1,2,3]

#include "throughput_test.hpp"

int main(int argc, char** argv)
{
    Options defaults;
    for (const auto port : {"40001", "40002", "40003", "40004"})
    {
        defaults.channels.push_back({std::string("aeron:udp?endpoint=127.0.0.1:") + port, port});
    }
    defaults.subscriberCores = {4, 5, 6, 7};
    defaults.publisherCores = {0, 1, 2, 3};
    return runThroughputTest({argv + 1, argv + argc}, defaults);
}
