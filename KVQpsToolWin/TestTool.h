#pragma once
#include <ws2tcpip.h>
#include "RandomStringGenerator.hpp"

struct Protocol;
class TestTool
{
public:
	static void qpsTest(sockaddr_in serverAddr, int groupSize, size_t count);
	static void fullPersistentStorage(sockaddr_in serverAddr, size_t count);
	static void synchronization(sockaddr_in masterServerAddr, sockaddr_in slaveServerAddr, size_t count);



	static bool sendAll(SOCKET fd, const char* msg, int msgLen);
	static bool recvProtocol(SOCKET fd, Protocol& prot);
	static std::string toHexUpper(const std::string& input);

	//reqPr需要在外部初始化
	static bool request(SOCKET fd, const Protocol& reqPr, Protocol& replyPr);

	static RandomStringGenerator _strRandom16;
	static RandomStringGenerator _strRandom32;
	static RandomStringGenerator _strRandom64;
	static RandomStringGenerator _strRandom128;
	static RandomStringGenerator _strRandom256;
	static RandomStringGenerator _strRandom512;
	static RandomStringGenerator _strRandom1024;
	static RandomStringGenerator _strRandom2048;
	static RandomStringGenerator _strRandom4096;

	static RandomStringGenerator* _strRandoms[9];

};

