# LowLatencyMessaging

C++23 demo that fans several [Aeron](https://github.com/MonsterPerformance/AeronFramework) channels into one consumer through a [lock-free queue](https://github.com/MonsterPerformance/LockFreeQueue). A publisher floods one channel with random messages; a subscriber listens on four UDP channels and one IPC channel at once, hands every message to a single `mpsc::multiRingQueue` and prints it from the main thread.

| Target            | Source                    | Links against                                    | Purpose                                                       |
| ----------------- | ------------------------- | ------------------------------------------------ | ------------------------------------------------------------- |
| `aeron_subscriber` | `src/aeron_subscriber.cpp` | `LockFreeQueue::LockFreeQueue`, `Aeron::AeronGateway` | one thread per channel, all feeding one `mpsc::multiRingQueue` |
| `aeron_IPC_publisher` | `src/aeron_IPC_publisher.cpp` | `Aeron::AeronGateway` | sends 100,000,000 random messages to the IPC channel |
| `aeron_UDP_publisher` | `src/aeron_UDP_publisher.cpp` | `Aeron::AeronGateway` | sends 100,000,000 random messages to one UDP port |

`src/aeron_common.hpp` holds `pinThreadToCore()`, shared by all programs and tests.

## Dependencies

| Dependency                                                                | CMake package                                         | Used for                                               |
| ------------------------------------------------------------------------- | ----------------------------------------------------- | ------------------------------------------------------ |
| [LockFreeQueue](https://github.com/MonsterPerformance/LockFreeQueue)       | `find_package(LockFreeQueue REQUIRED)` → `LockFreeQueue::LockFreeQueue` | header-only queues; this project uses `<mpsc/multiRingQueue.hpp>` |
| [AeronFramework](https://github.com/MonsterPerformance/AeronFramework)     | `find_package(Aeron REQUIRED)` → `Aeron::AeronGateway`  | static Aeron client and C++ wrapper, plus the `aeron_driver` media driver |

Both have to be installed before this project is configured (see [Build](#build)).

## Rules

- Start order matters: media driver first, then the subscriber, then the publishers. A publisher waits in `isConnected()` until a subscriber listens on its channel and stream.
- Channels and the stream ID (`73`) are compile-time constants in the subscriber and publisher sources. The subscriber listens on `aeron:udp?endpoint=127.0.0.1:40001` to `:40004` and on `aeron:ipc?endpoint=IPC`. A publisher on any other port never connects.
- Every channel gets its own ring of 65,536 `Message` slots (`queueSize`). A `Message` (`src/message.hpp`) is one 64-byte cache line and holds up to 63 bytes of text. When a ring is full or a message is longer, the message is dropped and counted; the subscriber prints the totals to stderr, at most once per second. Order is FIFO per channel and undefined across channels.
- The subscriber pins its UDP threads (`40001` to `40004`) to cores `4, 5, 6, 7`, its IPC thread to `9` and its main thread to `11`. It needs at least 12 logical CPUs; on a smaller machine pinning fails and the process terminates. Give other cores on the command line, `aeron_subscriber <main> <IPC> <UDP1> <UDP2> <UDP3> <UDP4>` (channels without a core are not opened), change `mainLoopCoreID` and `brokerCoreID` in `src/aeron_subscriber.cpp`, or remove/comment `#define THREAD_PINNING_ENABLED` from `src/aeron_common.hpp` to turn pinning off.
- The media driver must not share these cores. `daemonizer.sh` in AeronFramework pins it to core `8` and its sender thread to core `10` (`CPUAffinity=8`, `AERON_SENDER_CPU_AFFINITY=10`). The sender needs its own core for full UDP throughput.
- Pinning alone does not isolate a core: the scheduler can still run other tasks there. For true core isolation the GRUB configuration has to be updated, see [Core isolation](#core-isolation).
- Driver and clients have to use the same Aeron directory, `/dev/shm/aeron-<user>` by default. `daemonizer.sh` sets the driver service up for the user who runs the script, so run these programs as the same user.
- The subscriber runs until you stop it with Ctrl+C. A publisher exits after its 100,000,000 messages. If the subscriber or the driver stops earlier, the publisher keeps retrying and has to be stopped with Ctrl+C.
- Messages are 63 bytes long, the most a `Message` can hold: `<port>:<random capital letters>`, for example `40001:QWERTYUIOPASDFGHJKLZXCVBNMQWERTYUIOPASDFGHJKLZXCVBNMQWERT`. The IPC publisher uses `IPC` as the prefix.
- The subscriber prints messages in batches. Redirect its output (`> /dev/null` or to a file) when you measure throughput. Its channel threads poll without sleeping, so their cores are always fully busy.

## Examples

```
publisher :40001 --\
publisher :40002 ---\    Aeron subscription      mpsc::multiRingQueue
publisher :40003 ----+-> one thread per channel -> one ring per channel -> drain() on the main thread -> stdout
publisher :40004 ---/    (stream 73)
publisher (IPC)  --/
```

Run the whole setup in separate terminals:

```
# 1. media driver (or the systemd service, see AeronFramework)
aeron_driver

# 2. subscriber
./build/aeron_subscriber

# 3. publishers, one per channel, here pinned to cores 0 to 3; IPC is not pinned
./build/aeron_UDP_publisher 40001 0
./build/aeron_UDP_publisher 40002 1
./build/aeron_UDP_publisher 40003 2
./build/aeron_UDP_publisher 40004 3
./build/aeron_IPC_publisher
```

| Command                             | Channel                               | Pinned |
| ----------------------------------- | ------------------------------------- | ------ |
| `aeron_IPC_publisher`               | IPC                                   | no     |
| `aeron_IPC_publisher <core>`        | IPC                                   | yes    |
| `aeron_UDP_publisher <port>`        | `aeron:udp?endpoint=127.0.0.1:<port>` | no     |
| `aeron_UDP_publisher <port> <core>` | `aeron:udp?endpoint=127.0.0.1:<port>` | yes    |

Pick publisher cores that neither the subscriber nor the media driver uses.

The subscriber logs `[Server]` lines for each added subscription, the publisher logs `[Client]` lines for connection and progress.

## Build

Install the two dependencies first:

```
git clone https://github.com/MonsterPerformance/LockFreeQueue.git
cmake -S LockFreeQueue -B LockFreeQueue/build -DLOCKFREEQUEUE_BUILD_TESTS=OFF -DLOCKFREEQUEUE_BUILD_EXAMPLES=OFF
sudo cmake --install LockFreeQueue/build

git clone https://github.com/MonsterPerformance/AeronFramework.git
cmake -S AeronFramework -B AeronFramework/build
cmake --build AeronFramework/build -j
sudo cmake --install AeronFramework/build --prefix /usr/local
```

Then build this project:

```
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j
```

The top-level `CMakeLists.txt` does not set a build type, so pass `Release` yourself. Binaries land in `build/`.

Requires Linux (`pthread_setaffinity_np`), CMake 3.20+ and a C++23 compiler with `<expected>` and `std::jthread` (GCC 13+).

With dependencies installed somewhere other than `/usr/local`, add `-DCMAKE_PREFIX_PATH=<prefix>`. The sources include `<aeron/Aeron.h>`, so `<prefix>/include` must also be on the compiler's include path (`-DCMAKE_CXX_FLAGS=-I<prefix>/include`). `/usr/local/include` already is.

## Throughput test

![Mutex vs lock-free queue: throughput and delay](docs/mutex_vs_lockfree.png)

Test setup: 64-byte `Message`, pinned cores.\
Queue only: 4 producers, median of five 10s runs.\
Through Aeron: 60s runs; UDP is the median of six per queue, IPC mutex is a single run.

### UDP throughput test

`UDP_throughput_test` measures messages per second with 1 to 4 UDP clients on ports `40001` to `40004`. Start the media driver and stop the subscriber and publishers first, then run:

```
./build/UDP_throughput_test                 # one client, 10 s
./build/UDP_throughput_test --seconds 30    # change the duration
./build/UDP_throughput_test --clients 4     # four clients
./build/UDP_throughput_test --queue both    # lock-free queue against the std::mutex one, twice the time
```

`ctest --test-dir build -V -R UDP` runs the same test. Its duration is set with `-DUDP_THROUGHPUT_TEST_SECONDS=30` at configure time.

| Threads                         | Default cores  | Option               |
| ------------------------------- | -------------- | -------------------- |
| consumer (main thread)          | `9`            | `--consumer-core`    |
| subscribers `40001` to `40004`  | `4,5,6,7`      | `--subscriber-cores` |
| publishers `40001` to `40004`   | `0,1,2,3`      | `--publisher-cores`  |

- `sent`, `consumed` and `dropped` are final totals, read after every message in flight has arrived, so `sent` equals `consumed` plus `dropped`. A message is dropped when its ring is full.
- `messages/s` is `consumed` divided by `seconds`, the end-to-end throughput. `seconds` runs until the last message is consumed, so it is slightly longer than the requested sending time.
- The receive path is the one from `aeron_subscriber`, but messages are counted instead of printed. The publishers send messages prepared in advance, so the random generator is not measured.
- `result` is `OK` when every message sent was received and either consumed or counted as dropped. Drops alone do not fail the test. The exit code is `0` only when every line is `OK`.

### IPC throughput test

`IPC_throughput_test` measures the same way for one publisher on the IPC channel, without any UDP traffic:

```
./build/IPC_throughput_test --seconds 60
```

It takes the same options. There is one IPC channel, so `--clients` can only be `1`. The default cores are `--consumer-core 9`, `--subscriber-cores 11` and `--publisher-cores 0`. `ctest` runs it too, for `-DIPC_THROUGHPUT_TEST_SECONDS=10` seconds.

### Lock-free against std::mutex

`src/mpsc/mutexQueue.hpp` is the `std::mutex` counterpart of `mpsc::multiRingQueue` with the same interface (`acquire`, `push`, `emplace`, `pop`, `drain`). Every producer has its own buffer and its own mutex. `pop` locks for every message; `drain` locks once per producer, swaps out everything that is waiting and handles it without the lock.

`--queue lockfree` (default), `--queue mutex` or `--queue both` selects what the throughput tests use. With `both`, the two queues run one after the other.

To use it in `aeron_subscriber.cpp`, include `"mpsc/mutexQueue.hpp"` and replace `mpsc::multiRingQueue` with `mpsc::mutexQueue`. The order is the same. The capacity is `N` messages per producer, not counting the up to `N` that `drain` has already taken over.

### More messages per second

- `--idle yield` (default, as in `aeron_subscriber`) makes the subscriber threads poll all the time. `--idle sleep` lets them sleep for 1 ms when nothing has arrived, which saves power but limits the throughput a lot.
- `AERON_MTU_LENGTH=8192` in the environment of the media driver packs more messages into one UDP packet. It suits the loopback interface used here, not a network with a normal 1500-byte MTU.

### Queues without Aeron

Aeron can be slower than the queues and hide the difference between them. `queue_benchmark` pushes messages of the same size straight into each queue and needs no media driver:

```
./build/queue_benchmark --consumer-core 9 --producer-cores 4,5,6,7
```

- `max/s`: messages read and checked per second while all producers push as fast as they can.
- `full`: failed pushes at that rate because the queue was full.
- `p50` to `max`: nanoseconds from just before `push` until the consumer has the message, while every producer sends `--rate` messages per second (default 200000).

It runs once with `Message` as in `aeron_subscriber`, and once with `std::string`, where allocating and freeing every message on the heap can hide the difference between the queues. The whole run takes about 50 s.

| Row              | Queue                    | The consumer takes                                |
| ---------------- | ------------------------ | ------------------------------------------------- |
| `lockfree pop`   | `mpsc::multiRingQueue`   | one message per call                              |
| `lockfree drain` | `mpsc::multiRingQueue`   | everything available per call                     |
| `mutex pop`      | `mpsc::mutexQueue`       | one message per call, one lock per message        |
| `mutex drain`    | `mpsc::mutexQueue`       | everything available per call, one lock per producer |

`./queue_benchmark.sh` runs the mutex queue first (`pop`, `drain`), then the lock-free one, at 1,000,000 messages per second and producer. Extra options are passed on.

Options: `--queue lockfree|mutex|both` (default `both`), `--seconds 3` (per phase), `--rate`, `--consumer-core`, `--producer-cores` (one producer per core, up to 4).

## Core isolation

`pthread_setaffinity_np` only says where a thread may run. It does not keep other processes, kernel threads or interrupts off that core. To get truly isolated cores, add kernel parameters in the GRUB configuration.

For the default layout (subscriber on `4, 5, 6, 7, 9, 11`, driver on `8, 10`), edit `/etc/default/grub`:

```
GRUB_CMDLINE_LINUX_DEFAULT="quiet splash isolcpus=4-11 nohz_full=4-11 rcu_nocbs=4-11"
```

- `isolcpus` removes the cores from the general scheduler, so only threads pinned to them run there.
- `nohz_full` stops the periodic scheduler tick on them while a single task is running.
- `rcu_nocbs` moves RCU callback processing to other cores.

Keep your existing parameters in that line and make sure at least one core (usually `0`) stays out of the lists for housekeeping. Apply the change and reboot:

```
sudo update-grub
sudo reboot
```

Check after the reboot:

```
cat /proc/cmdline
cat /sys/devices/system/cpu/isolated
```

If you change `mainLoopCoreID`, `brokerCoreID` or the driver's `CPUAffinity=`, update the lists to match. Isolated cores stay idle unless something is pinned to them, which is why the driver service and the subscriber must be pinned explicitly.

## Run the media driver

The programs need a running Aeron media driver. AeronFramework builds one (`aeron_driver`) and ships `daemonizer.sh`, which installs it as a systemd service. See [Run the driver as a daemon](https://github.com/MonsterPerformance/AeronFramework#run-the-driver-as-a-daemon) there.

## Layout

```
src/aeron_IPC_publisher.cpp  publisher for the IPC channel
src/aeron_UDP_publisher.cpp  publisher for one UDP port
src/aeron_publisher.hpp    what both publishers share: arguments, pinning, sending random messages
src/aeron_subscriber.cpp   subscriber: five channels -> mpsc::multiRingQueue -> stdout
src/aeron_common.hpp       pinThreadToCore()
src/message.hpp            Message: one cache line, up to 63 bytes of text
src/mpsc/mutexQueue.hpp    std::mutex queue with the multiRingQueue interface
tests/UDP_throughput_test.cpp  messages per second for 1-4 UDP clients
tests/IPC_throughput_test.cpp  messages per second for one IPC client
tests/throughput_test.hpp  the engine of both throughput tests
tests/queue_benchmark.cpp  the two queues without Aeron: throughput and latency
tests/test_common.hpp      pinning and option helpers shared by all tests
queue_benchmark.sh         queue_benchmark for mutex, then lock-free, at 1,000,000 messages/s per producer
docs/mutex_vs_lockfree.png the results graph
CMakeLists.txt             find_package(LockFreeQueue), find_package(Aeron)
```
