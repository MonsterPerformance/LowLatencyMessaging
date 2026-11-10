#include "aeron_publisher.hpp"

// ./aeron_IPC_publisher [core]
int main(int argc, char** argv)
{
    if (2 < argc)
    {
        std::cerr << "Usage: aeron_IPC_publisher [core]" << std::endl;
        return 1;
    }

    try
    {
        if (2 == argc)
        {
            pinPublisher(argv[1]);
        }
        publish("aeron:ipc?endpoint=IPC", "IPC");
        return 0;
    }
    catch (const std::exception& e)
    {
        std::cerr << "Error: " << e.what() << std::endl;
        return 1;
    }
}
