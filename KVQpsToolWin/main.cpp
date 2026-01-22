#include <iostream>
#include <thread>
#include <vector>
#include <mutex>
#include <vector>
#include <string.h>
#include <condition_variable>
#include <ws2tcpip.h>
#include<map>
#include<set>
#include <jemalloc/jemalloc.h>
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

void doWork(SOCKET fd, int count, int groupCount)
{
	std::unique_lock<std::mutex> locker(mutex);
	cv.wait(locker, [&]()
		{
			return start;
		});

	std::mt19937 rng(987789);
	std::uniform_int_distribution<int> dist(0, 8);

	size_t size = count / groupCount;

	std::vector<ProtocolCMD> groupCmds;
	groupCmds.resize(groupCount);

	Protocol cmdPro = {};
	cmdPro.cmdCount = groupCount;

	char buffer[2048] = {};
	for (size_t i = 0; i < size; i++)
	{
		cmdPro = {};
		cmdPro.cmdCount = groupCount;
		//std::set<std::string> requestKeySet;
		for (size_t j = 0; j < groupCount; j++)
		{
			std::string key = (*strRandoms[dist(rng)])();
			std::string value = (*strRandoms[dist(rng)])();
			ProtocolCMD* cmd = &groupCmds[j];

			cmd->type = eCmdSet;
			cmd->keyLen = key.size();
			cmd->key = (char*)je_malloc(cmd->keyLen);
			memcpy(cmd->key, key.c_str(), cmd->keyLen);

			cmd->valueLen = value.size();
			cmd->vlaue = (char*)je_malloc(cmd->valueLen);
			memcpy(cmd->vlaue, value.c_str(), cmd->valueLen);

		}
		cmdPro.pCmd = &groupCmds[0];
		initProtocol(&cmdPro, groupCount);

		char* cmdMsg = nullptr;
		int cmdMsgLen = 0;
		serializeProtocol(&cmdPro, &cmdMsg, &cmdMsgLen);

		int sendPos = 0;
		while (!(sendPos == cmdMsgLen))
		{
			int res = send(fd, cmdMsg + sendPos, cmdMsgLen, 0);
			if (res < 0)
			{
				int err = WSAGetLastError();
				if (err != WSAEWOULDBLOCK)
				{
					exit(-12);
				}
				continue;
			}
			sendPos += res;
		}
		je_free(cmdMsg);
		cmdMsg = NULL;
		for (size_t j = 0; j < groupCount; j++)
		{
			ProtocolCMD* cmd = &groupCmds[j];
			je_free(cmd->key);
			je_free(cmd->vlaue);
		}

		std::vector<char> recvBuffer;
		while (true)
		{
			memset(buffer, 0, 2048);
			int res = recv(fd, buffer, 2048, 0);
			if (res < 0)
			{
				int err = WSAGetLastError();
				if (err != WSAEWOULDBLOCK)
				{
					exit(-11);
				}
			}
			if (res > 0)
			{
				for (size_t i = 0; i < res; i++)
				{
					recvBuffer.push_back(buffer[i]);
				}

				Protocol recvPro = {};
				int used = 0;
				if (analysisProtocol(recvBuffer.data(), recvBuffer.size(), &recvPro, &used) == 0)
				{
					if (recvPro.cmdCount != groupCount)
					{
						std::cout << "fail\n";
						continue;
					}
					for (size_t x = 0; x < recvPro.cmdCount; x++)
					{
						ProtocolCMD* cmd = recvPro.pCmd + x;
						if (cmd->type != CMDType::eCmdReply)
						{
							std::cout << "Types of errors:" << cmd->type << '\n';
							continue;
						}
						je_free(cmd->key);
						je_free(cmd->vlaue);
						je_free(cmd);
					}
					break;
				}
			}

			
		}

		if (i != 0
			&& i % 10000 == 0)
			std::cout << "current count:" << i << '\n';
	}

	closesocket(fd);
}

int main(int argc, char** argv)
{
	WSADATA wsa;
	WSAStartup(MAKEWORD(2, 2), &wsa);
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
	int ret = inet_pton(AF_INET, ip, &addr.sin_addr);

	int timeoutMs = 1;

	std::vector<std::thread> workThreads;
	for (size_t i = 0; i < range; i++)
	{
		SOCKET fd = socket(AF_INET, SOCK_STREAM, 0);
		addr.sin_port = htons(port + i);
		if (connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(sockaddr_in)) != 0)
		{
			count--;
			continue;
		}
		u_long mode = 1;
		int iResult = ioctlsocket(fd, FIONBIO, &mode);
		workThreads.emplace_back(std::thread(&doWork, fd, count / range, 1));
	}
	if (count == 0)
	{
		std::cout << "No valid connection\n";
		return -1;
	}

	mutex.lock();
	start = true;
	mutex.unlock();

	Timer timer;
	cv.notify_all();

	for (std::thread& thread : workThreads)
	{
		if (thread.joinable())
		{
			thread.join();
		}
	}

	size_t msTimes = timer.duration();
	if (msTimes == 0)
	{
		msTimes = 1;
	}
	std::cout << "Total number of requests:" << count << '\n';
	std::cout << "Duration:" << msTimes << "ms\n";
	std::cout << "QPS:" << count / ((double)msTimes / 1000) << "\n";
	return 0;
}