#include <iostream>
#include <thread>
#include <sys/socket.h>
#include <netinet/in.h>
#include <arpa/inet.h>
#include <vector>
#include <semaphore.h>
#include <mutex>
#include <vector>
#include <unistd.h>
#include <string.h>
#include <condition_variable>
#include <sys/uio.h>
#include "RandomStringGenerator.hpp"
extern "C"
{
#include"protocol.h"
}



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

void doWork(int fd, int count, int groupCount)
{
	std::unique_lock<std::mutex> locker(mutex);
	cv.wait(locker, [&]()
		{
			return start;
		});

	char buffer[1024] = {};
	for (size_t i = 0; i < count; i++)
	{
		uint pos = i % 9;
		std::string key = (*strRandoms[pos])();
		std::string value = (*strRandoms[pos])();

		Protocol cmdPro = {};
		cmdPro.cmdCount = 1;

		ProtocolCMD cmd = {};
		cmd.type = eCmdSet;
		cmd.keyLen = key.size();
		cmd.key = (char*)key.c_str();
		cmd.valueLen = value.size();
		cmd.vlaue = (char*)value.c_str();

		cmdPro.pCmd = &cmd;
		initProtocol(&cmdPro, 1);

		char* cmdMsg = nullptr;
		int cmdMsgLen = 0;
		serializeProtocol(&cmdPro, &cmdMsg, &cmdMsgLen);

		int sendPos = 0;
		while (!(sendPos == cmdMsgLen))
		{
			int res = send(fd, cmdMsg + sendPos, cmdMsgLen, 0);
			if (res <= 0)
			{
				std::cout << "send error\n";
				break;
			}
			sendPos += res;
		}
		std::vector<char> recvBuffer;
		while (true)
		{
			memset(buffer, 0, 1024);
			int res = recv(fd, buffer, 1024, 0);
			if (res <= 0)
			{
				std::cout << "recv error\n";
				break;
			}

			for (size_t i = 0; i < res; i++)
			{
				recvBuffer.push_back(buffer[i]);
			}
		}
		int recvLen = recvBuffer.size();
		char* recvMsg = (char*)malloc(recvLen);
		memset(recvMsg, 0, recvLen);
		for (size_t i = 0; i < recvLen; i++)
		{
			recvMsg[i] = recvBuffer[i];
		}
		{
			Protocol recvPro = {};
			int used = 0;
			analysisProtocol(recvMsg, recvLen, &recvPro, &used);
			if (recvPro.cmdCount != 0)
			{
				ProtocolCMD* cmd = recvPro.pCmd;
				cmd->type;
			}
		}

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

	struct timeval timeout;
	timeout.tv_sec = 3;
	timeout.tv_usec = 0;

	std::vector<std::thread> workThreads;
	for (size_t i = 0; i < 1; i++)
	{
		int fd = socket(AF_INET, SOCK_STREAM, 0);
		setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
		setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
		addr.sin_port = htons(port + i);
		if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(sockaddr_in)) != 0)
		{
			count--;
			continue;
		}

		workThreads.emplace_back(std::thread(&doWork, fd, 1/* count / range*/, 1));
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