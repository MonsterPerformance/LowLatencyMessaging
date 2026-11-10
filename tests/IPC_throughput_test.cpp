// Throughput of one IPC publisher -> Aeron -> MPSC queue -> one consumer.
// The queue is mpsc::multiRingQueue (lockfree), mpsc::mutexQueue (mutex) or both in turn (both).
// Needs a running media driver.
//
// ./IPC_throughput_test [--seconds 10] [--clients 1] [--queue lockfree|mutex|both] [--idle yield|sleep]
//                       [--consumer-core 9] [--subscriber-cores 11] [--publisher-cores 0]

#include "throughput_test.hpp"

int main(int argc, char** argv)
{
    Options defaults;
    defaults.channels = {{"aeron:ipc?endpoint=IPC", "IPC"}};
    defaults.subscriberCores = {11};
    defaults.publisherCores = {0};
    return runThroughputTest({argv + 1, argv + argc}, defaults);
}
