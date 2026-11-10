cmake_minimum_required(VERSION 3.20)
project(low_latency_messaging LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(LockFreeQueue REQUIRED)
find_package(Aeron REQUIRED)

add_executable(aeron_subscriber src/aeron_subscriber.cpp)
target_link_libraries(aeron_subscriber
    PRIVATE
        LockFreeQueue::LockFreeQueue 
        Aeron::AeronGateway)

add_executable(aeron_IPC_publisher src/aeron_IPC_publisher.cpp)
target_link_libraries(aeron_IPC_publisher
    PRIVATE
        Aeron::AeronGateway)

add_executable(aeron_UDP_publisher src/aeron_UDP_publisher.cpp)
target_link_libraries(aeron_UDP_publisher
    PRIVATE
        Aeron::AeronGateway)

# Throughput tests, need a running media driver
set(UDP_THROUGHPUT_TEST_SECONDS 10 CACHE STRING "Seconds measured when run by ctest")
set(IPC_THROUGHPUT_TEST_SECONDS 10 CACHE STRING "Seconds measured when run by ctest")

find_package(Threads REQUIRED)
add_executable(UDP_throughput_test tests/UDP_throughput_test.cpp)
target_include_directories(UDP_throughput_test PRIVATE src)
target_link_libraries(UDP_throughput_test
    PRIVATE
        LockFreeQueue::LockFreeQueue
        Aeron::AeronGateway
        Threads::Threads)

add_executable(IPC_throughput_test tests/IPC_throughput_test.cpp)
target_include_directories(IPC_throughput_test PRIVATE src)
target_link_libraries(IPC_throughput_test
    PRIVATE
        LockFreeQueue::LockFreeQueue
        Aeron::AeronGateway
        Threads::Threads)

# Queues alone, without Aeron
add_executable(queue_benchmark tests/queue_benchmark.cpp)
target_include_directories(queue_benchmark PRIVATE src)
target_link_libraries(queue_benchmark
    PRIVATE
        LockFreeQueue::LockFreeQueue
        Threads::Threads)

enable_testing()
add_test(NAME UDP_throughput_test COMMAND UDP_throughput_test --seconds ${UDP_THROUGHPUT_TEST_SECONDS})
add_test(NAME IPC_throughput_test COMMAND IPC_throughput_test --seconds ${IPC_THROUGHPUT_TEST_SECONDS})
set_tests_properties(UDP_throughput_test IPC_throughput_test PROPERTIES RUN_SERIAL TRUE)
