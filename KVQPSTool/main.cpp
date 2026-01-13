#include <iostream>
#include <thread>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <vector>
#include <semaphore.h>
#include <mutex>
#include <unistd.h>
#include <string.h>
#include <condition_variable>
#include <sys/uio.h>
#include "RandomStringGenerator.hpp"
//extern "C"
//{
//#include"memPool.h"
//}



RandomStringGenerator strRandom16(1, 15);
RandomStringGenerator strRandom32(16, 31);
RandomStringGenerator strRandom64(32, 63);
RandomStringGenerator strRandom128(64, 127);
RandomStringGenerator strRandom256(128, 255);
RandomStringGenerator strRandom512(256, 511);
RandomStringGenerator strRandom1024(512, 1023);
RandomStringGenerator strRandom2048(1024, 2047);
RandomStringGenerator strRandom4096(2048, 4095);

RandomStringGenerator* strRandoms[] = { &strRandom16 ,&strRandom32 ,&strRandom64 ,&strRandom128 ,&strRandom256
,&strRandom512 ,&strRandom1024 ,&strRandom2048 ,&strRandom4096 };

std::mutex mutex;
std::condition_variable cv;
bool start = false;

void doWork(int fd, int count)
{
	std::unique_lock<std::mutex> locker(mutex);
	cv.wait(locker, [&]()
		{
			return start;
		});

	char buffer[1024] = {};
	iovec iodata[4] = {};
	iodata[0] = { (void*)("SET "),4 };
	for (size_t i = 0; i < count; i++)
	{
		uint pos = i % 9;
		std::string key = (*strRandoms[pos])();
		std::string value = (*strRandoms[pos])();

		iodata[1] = { (void*)(key.c_str()),key.size() };
		iodata[2] = { (void*)(" "),1 };
		iodata[3] = { (void*)(value.c_str()),value.size() };

		size_t res = writev(fd, iodata, 4);
		if (res <= 0)
		{
			std::cout << "writev error\n";
		}
		recv(fd, buffer, 1024, 0);
		if (strcmp("OK\r\n", buffer) != 0
			&& strcmp("EXIST\r\n", buffer) != 0)
		{
			std::cout << "Fail:" << buffer << '\n';
		}
		memset(buffer, 0, 1024);
	}

}

int main(int argc, char** argv)
{
	if (argc < 5)
	{
		std::cout << "argc error\n";
		return -1;
	}


	char* ip = argv[1];
	short port = static_cast<short>(atoi(argv[2]));
	int range = atoi(argv[3]);
	int count = atoi(argv[4]);

	if (count < range)
	{
		count = range;
	}
	sockaddr_in addr = { 0 };
	addr.sin_family = AF_INET;
	inet_aton(ip, &addr.sin_addr);

	std::vector<std::thread> workThreads;
	for (size_t i = 0; i < range; i++)
	{
		int fd = socket(AF_INET, SOCK_STREAM, 0);
		addr.sin_port = htons(port + i);
		if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(sockaddr_in)) != 0)
		{
			count--;
			continue;
		}

		workThreads.emplace_back(std::thread(&doWork, fd, count / range));
	}
	mutex.lock();
	start = true;
	mutex.unlock();
	cv.notify_all();

	Timer timer;
	for (std::thread& thread : workThreads)
	{
		if (thread.joinable())
		{
			thread.join();
		}
	}

	uint msTimes = timer.duration();
	if (msTimes == 0)
	{
		msTimes = 1;
	}
	std::cout << "Total number of requests:" << count << '\n';
	std::cout << "Duration:" << msTimes << "ms\n";
	std::cout << "QPS:" << count / msTimes / 1000 << "\n";
	return 0;
}