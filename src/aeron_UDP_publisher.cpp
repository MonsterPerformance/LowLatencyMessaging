#include "aeron_publisher.hpp"

// ./aeron_UDP_publisher <port> [core]
int main(int argc, char** argv)
{
    if (argc < 2 || 3 < argc)
    {
        std::cerr << "Usage: aeron_UDP_publisher <port> [core]" << std::endl;
        return 1;
    }

    try
    {
        const auto port{std::to_string(parseNumber(argv[1], "port", 1024, 65535))};
        if (3 == argc)
        {
            pinPublisher(argv[2]);
        }
        publish("aeron:udp?endpoint=127.0.0.1:" + port, port);
        return 0;
    }
    catch (const std::exception& e)
    {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
}
