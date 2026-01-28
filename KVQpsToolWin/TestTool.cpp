#include "TestTool.h"
#include <iostream>
#include <map>
#include <sstream>
#include <jemalloc/jemalloc.h>
#include <iomanip>

extern "C"
{
#include"protocol.h"
}
#define SEED std::chrono::high_resolution_clock::now().time_since_epoch().count()
RandomStringGenerator TestTool::_strRandom16(1, 15);
RandomStringGenerator TestTool::_strRandom32(16, 31);
RandomStringGenerator TestTool::_strRandom64(32, 63);
RandomStringGenerator TestTool::_strRandom128(64, 127);
RandomStringGenerator TestTool::_strRandom256(128, 255);
RandomStringGenerator TestTool::_strRandom512(256, 511);
RandomStringGenerator TestTool::_strRandom1024(512, 1023);
RandomStringGenerator TestTool::_strRandom2048(1024, 2047);
RandomStringGenerator TestTool::_strRandom4096(2048, 4095);

RandomStringGenerator* TestTool::_strRandoms[9] = { &_strRandom16 ,&_strRandom32 ,&_strRandom64 ,&_strRandom128 ,&_strRandom256
	,&_strRandom512 ,&_strRandom1024 ,&_strRandom2048 ,&_strRandom4096 };


std::string TestTool::toHexUpper(const std::string& input)
{
	std::ostringstream oss;
	oss << std::uppercase << std::hex;

	for (unsigned char c : input) {
		oss << std::setw(2)
			<< std::setfill('0')
			<< static_cast<int>(c);
	}

	return oss.str();
}

bool TestTool::request(SOCKET fd, const Protocol& reqPr, Protocol& replyPr)
{
	char* cmdMsg = nullptr;
	int cmdMsgLen = 0;
	serializeProtocol(const_cast<Protocol*>(&reqPr), &cmdMsg, &cmdMsgLen);

	if (!sendAll(fd, cmdMsg, cmdMsgLen))
	{
		std::cout << "send fail\n";
		je_free(cmdMsg);
		return false;
	}
	je_free(cmdMsg);
	cmdMsg = NULL;

	//接收返回结果
	if (!recvProtocol(fd, replyPr))
	{
		std::cout << "recvProtocol fail\n";
		return false;
	}
	return true;
}

bool TestTool::sendAll(SOCKET fd, const char* msg, int msgLen)
{
	int sendPos = 0;
	while (!(sendPos == msgLen))
	{
		int res = send(fd, msg + sendPos, msgLen, 0);
		if (res <= 0)
		{
			if (res == 0)
			{
				return false;
			}
			int err = WSAGetLastError();
			if (err != WSAEWOULDBLOCK)
			{
				return false;
			}
			continue;
		}
		sendPos += res;
	}
	return true;
}

bool TestTool::recvProtocol(SOCKET fd, Protocol& prot)
{
	prot = {};
	char buffer[10240] = {};
	static std::vector<char> recvBuffer;
	while (true)
	{
		memset(buffer, 0, 10240);
		int res = recv(fd, buffer, 10240, 0);
		if (res <= 0)
		{
			if (res == 0)
			{
				return false;
			}
			int err = WSAGetLastError();
			if (err != WSAEWOULDBLOCK)
			{
				return false;
			}
			continue;
		}

		for (size_t i = 0; i < res; i++)
		{
			recvBuffer.push_back(buffer[i]);
		}

		int used = 0;
		if (analysisProtocol(recvBuffer.data(), recvBuffer.size(), &prot, &used) == 0)
		{
			recvBuffer.erase(recvBuffer.begin(), recvBuffer.begin() + used);
			return true;
		}
	}
	return true;
}

void TestTool::qpsTest(sockaddr_in serverAddr, int groupSize, size_t count)
{
	SOCKET fd = socket(AF_INET, SOCK_STREAM, 0);
	if (connect(fd, reinterpret_cast<sockaddr*>(&serverAddr), sizeof(sockaddr_in)) != 0)
	{
		std::cout << "connect fail" << std::endl;
		return;
	}
	u_long mode = 1;
	int iResult = ioctlsocket(fd, FIONBIO, &mode);

	std::mt19937 rng(static_cast<uint32_t>(SEED));
	std::uniform_int_distribution<int> dist(0, 8);

	char buffer[2048] = {};

	Protocol reqPro = {};

	ProtocolCMD* reqCmds = (ProtocolCMD*)je_malloc(sizeof(ProtocolCMD) * groupSize);

	auto freeCMDs = [&]()
		{
			for (size_t i = 0; i < groupSize; i++)
			{
				ProtocolCMD* cmd = &reqCmds[i];
				if (cmd->key != nullptr)
				{
					je_free(cmd->key);
					cmd->key = nullptr;
				}
				if (cmd->value != nullptr)
				{
					je_free(cmd->value);
					cmd->value = nullptr;
				}
			}
		};

	std::cout << "---start---\n\n";

	Timer timer;
	size_t successCount = 0;
	size_t failCount = 0;

	for (size_t i = 0; i < count; i++)
	{
		reqPro = {};
		freeCMDs();
		for (size_t j = 0; j < groupSize; j++)
		{
			std::string key = (*_strRandoms[dist(rng)])();
			std::string value = (*_strRandoms[dist(rng)])();

			ProtocolCMD* cmd = &reqCmds[j];

			cmd->type = eCmdSet;
			cmd->keyLen = key.size();
			cmd->key = (char*)je_malloc(cmd->keyLen);
			memcpy(cmd->key, key.c_str(), cmd->keyLen);

			cmd->valueLen = value.size();
			cmd->value = (char*)je_malloc(cmd->valueLen);
			memcpy(cmd->value, value.c_str(), cmd->valueLen);
		}

		reqPro.pCmd = reqCmds;
		initProtocol(&reqPro, groupSize);
		//请求
		Protocol recvPro = {};
		if (!request(fd, reqPro, recvPro))
		{
			std::cout << "request fail\n";
			freeCMDs();
			failCount++;
			continue;
		}

		if (recvPro.cmdCount != groupSize)
		{
			std::cout << "request result is incorrect\n";
			continue;
		}
		for (size_t j = 0; j < recvPro.cmdCount; j++)
		{
			ProtocolCMD* replyCmd = recvPro.pCmd + j;
			if (replyCmd->type == CMDType::eCmdReply)
			{
				std::string replyValue(replyCmd->value, replyCmd->valueLen);
				if (replyValue == "OK")
				{
					successCount++;
				}
				else
				{
					failCount++;
				}
			}
			else
			{
				failCount++;
			}
			je_free(replyCmd->key);
			je_free(replyCmd->value);
		}
		//连续数组
		je_free(recvPro.pCmd);
	}

	closesocket(fd);

	size_t msTimes = timer.duration();
	if (msTimes == 0)
	{
		msTimes = 1;
	}
	std::cout << "Total number of requests:" << count << '\n';
	std::cout << "Successful requests:" << successCount << '\n';
	std::cout << "Failed requests:" << failCount << '\n';
	std::cout << "Duration:" << msTimes << "ms\n";
	std::cout << "QPS:" << count / ((double)msTimes / 1000) << "\n";
}

void TestTool::fullPersistentStorage(sockaddr_in serverAddr, size_t count)
{
	auto connectServer = [&]()
		{
			SOCKET fd = socket(AF_INET, SOCK_STREAM, 0);
			if (connect(fd, reinterpret_cast<sockaddr*>(&serverAddr), sizeof(sockaddr_in)) != 0)
			{
				std::cout << "connect fail" << std::endl;
				return INVALID_SOCKET;
			}
			u_long mode = 1;
			int iResult = ioctlsocket(fd, FIONBIO, &mode);
			return fd;
		};

	SOCKET fd = connectServer();
	if (fd == INVALID_SOCKET)
	{
		return;
	}
	std::mt19937 rng(static_cast<uint32_t>(SEED));
	std::uniform_int_distribution<int> dist(0, 8);


	std::map<std::string, std::string> requestedMap;
	char buffer[2048] = {};

	Protocol reqPro = {};
	ProtocolCMD reqCmd = {};
	std::cout << "start\n";
	for (size_t i = 0; i < count; i++)
	{
		reqPro = {};
		reqCmd = {};

		std::string key = (*_strRandoms[dist(rng)])();
		std::string value = (*_strRandoms[dist(rng)])();

		reqCmd.type = eCmdSet;
		reqCmd.keyLen = key.size();
		reqCmd.key = (char*)je_malloc(reqCmd.keyLen);
		memcpy(reqCmd.key, key.c_str(), reqCmd.keyLen);

		reqCmd.valueLen = value.size();
		reqCmd.value = (char*)je_malloc(reqCmd.valueLen);
		memcpy(reqCmd.value, value.c_str(), reqCmd.valueLen);

		reqPro.pCmd = &reqCmd;
		initProtocol(&reqPro, 1);
		//请求
		Protocol recvPro = {};
		if (!request(fd, reqPro, recvPro))
		{
			std::cout << "request fail\n";
			je_free(reqCmd.key);
			je_free(reqCmd.value);
			closesocket(fd);
			return;
		}

		if (recvPro.cmdCount != 1)
		{
			std::cout << "request result is incorrect\n";
			continue;
		}
		ProtocolCMD* replyCmd = recvPro.pCmd;
		if (replyCmd->type == CMDType::eCmdReply)
		{
			std::string replyValue(replyCmd->value, replyCmd->valueLen);
			if (replyValue == "OK")
			{
				requestedMap[key] = value;
			}
			else
			{
				std::cout << "error in return value" << '\n';
			}
		}
		else
		{
			std::cout << "request result is incorrect" << '\n';
		}
		je_free(replyCmd->key);
		je_free(replyCmd->value);
		je_free(replyCmd);
	}

	{
		std::cout << "close KVStore\n";
		//关闭KV存储
		Protocol closePro = {};
		ProtocolCMD closeCmd = {};

		closeCmd.type = CMDType::eCmdClose;

		closePro.pCmd = &closeCmd;
		initProtocol(&closePro, 1);

		Protocol recvPro = {};
		if (!request(fd, closePro, recvPro))
		{
			je_free(reqCmd.key);
			je_free(reqCmd.value);
			closesocket(fd);
		}
	}

	std::cout << "Input any to continues:";
	std::cin.get();

	//重新连接
	fd = connectServer();
	if (fd == INVALID_SOCKET)
	{
		return;
	}

	Protocol verifyPro = {};
	ProtocolCMD verifyCmd = {};
	int failCount = 0;
	int successCount = 0;
	for (const auto& pair : requestedMap)
	{
		const std::string& key = pair.first;

		verifyCmd = {};
		verifyCmd.type = CMDType::eCmdGet;
		verifyCmd.keyLen = key.size();
		verifyCmd.key = (char*)je_malloc(verifyCmd.keyLen);
		memcpy(verifyCmd.key, key.c_str(), verifyCmd.keyLen);

		verifyPro.pCmd = &verifyCmd;
		initProtocol(&verifyPro, 1);

		Protocol replyPro = {};
		if (!request(fd, verifyPro, replyPro))
		{
			std::cout << "request fail\n";
			je_free(verifyCmd.key);
			closesocket(fd);
			return;
		}

		if (replyPro.cmdCount != 1)
		{
			std::cout << "request result is incorrect\n";
			continue;
		}
		ProtocolCMD* replyCmd = replyPro.pCmd;
		if (replyCmd->type == CMDType::eCmdReply)
		{
			std::string replyKey(replyCmd->key, replyCmd->keyLen);
			std::string replyValue(replyCmd->value, replyCmd->valueLen);

			if (replyKey == key
				&& requestedMap[key] == replyValue)
			{
				//std::cout << "pass =====>>:" << toHexUpper(key) << "\n\n";
				successCount++;
			}
			else
			{
				failCount++;
				std::cout << "not pass =====>>:" << toHexUpper(key) << "\n\n";
				std::cin.get();
			}
		}
		else
		{
			failCount++;
			std::cout << "request result is incorrect" << '\n';
		}
		je_free(replyCmd->key);
		je_free(replyCmd->value);
		je_free(replyCmd);
	}
	if (fd != INVALID_SOCKET)
		closesocket(fd);
	std::cout << "finish\n";
	std::cout << "fail number:" << failCount << "\n";
	std::cout << "success number:" << successCount << "\n";
}

void TestTool::synchronization(sockaddr_in masterServerAddr, sockaddr_in slaveServerAddr, size_t count)
{
	//连接主机Set数据
	SOCKET fd = socket(AF_INET, SOCK_STREAM, 0);
	if (connect(fd, reinterpret_cast<sockaddr*>(&masterServerAddr), sizeof(sockaddr_in)) != 0)
	{
		std::cout << "connect fail" << std::endl;
		return;
	}
	u_long mode = 1;
	int iResult = ioctlsocket(fd, FIONBIO, &mode);

	std::mt19937 rng(static_cast<uint32_t>(SEED));
	std::uniform_int_distribution<int> dist(0, 8);


	std::map<std::string, std::string> requestedMap;
	char buffer[2048] = {};

	Protocol reqPro = {};
	ProtocolCMD reqCmd = {};
	std::cout << "Set to master\n";
	for (size_t i = 0; i < count; i++)
	{
		reqPro = {};
		reqCmd = {};

		std::string key = (*_strRandoms[dist(rng)])();
		std::string value = (*_strRandoms[dist(rng)])();

		reqCmd.type = eCmdSet;
		reqCmd.keyLen = key.size();
		reqCmd.key = (char*)je_malloc(reqCmd.keyLen);
		memcpy(reqCmd.key, key.c_str(), reqCmd.keyLen);

		reqCmd.valueLen = value.size();
		reqCmd.value = (char*)je_malloc(reqCmd.valueLen);
		memcpy(reqCmd.value, value.c_str(), reqCmd.valueLen);

		reqPro.pCmd = &reqCmd;
		initProtocol(&reqPro, 1);
		//请求
		Protocol recvPro = {};
		if (!request(fd, reqPro, recvPro))
		{
			std::cout << "request fail\n";
			je_free(reqCmd.key);
			je_free(reqCmd.value);
			closesocket(fd);
			return;
		}

		if (recvPro.cmdCount != 1)
		{
			std::cout << "request result is incorrect\n";
			continue;
		}
		ProtocolCMD* replyCmd = recvPro.pCmd;
		if (replyCmd->type == CMDType::eCmdReply)
		{
			std::string replyValue(replyCmd->value, replyCmd->valueLen);
			if (replyValue == "OK")
			{
				requestedMap[key] = value;
			}
			else
			{
				std::cout << "error in return value" << '\n';
			}
		}
		else
		{
			std::cout << "request result is incorrect" << '\n';
		}
		je_free(replyCmd->key);
		je_free(replyCmd->value);
		je_free(replyCmd);
	}


	//从从机上读取
	std::cout << "Get from slave\n";
	closesocket(fd);

	fd = socket(AF_INET, SOCK_STREAM, 0);
	if (connect(fd, reinterpret_cast<sockaddr*>(&slaveServerAddr), sizeof(sockaddr_in)) != 0)
	{
		std::cout << "connect fail" << std::endl;
		return;
	}

	ioctlsocket(fd, FIONBIO, &mode);

	Protocol verifyPro = {};
	ProtocolCMD verifyCmd = {};
	int failCount = 0;
	int successCount = 0;
	for (const auto& pair : requestedMap)
	{
		const std::string& key = pair.first;

		verifyCmd = {};
		verifyCmd.type = CMDType::eCmdGet;
		verifyCmd.keyLen = key.size();
		verifyCmd.key = (char*)je_malloc(verifyCmd.keyLen);
		memcpy(verifyCmd.key, key.c_str(), verifyCmd.keyLen);

		verifyPro.pCmd = &verifyCmd;
		initProtocol(&verifyPro, 1);

		Protocol replyPro = {};
		if (!request(fd, verifyPro, replyPro))
		{
			std::cout << "request fail\n";
			je_free(verifyCmd.key);
			closesocket(fd);
			return;
		}

		if (replyPro.cmdCount != 1)
		{
			std::cout << "request result is incorrect\n";
			continue;
		}
		ProtocolCMD* replyCmd = replyPro.pCmd;
		if (replyCmd->type == CMDType::eCmdReply)
		{
			std::string replyKey(replyCmd->key, replyCmd->keyLen);
			std::string replyValue(replyCmd->value, replyCmd->valueLen);

			if (replyKey == key
				&& requestedMap[key] == replyValue)
			{
				//std::cout << "pass =====>>:" << toHexUpper(key) << "\n\n";
				successCount++;
			}
			else
			{
				failCount++;
				std::cout << "not pass =====>>:" << toHexUpper(key) << "\n\n";
				std::cin.get();
			}
		}
		else
		{
			failCount++;
			std::cout << "request result is incorrect" << '\n';
		}
		je_free(replyCmd->key);
		je_free(replyCmd->value);
		je_free(replyCmd);
	}
	if (fd != INVALID_SOCKET)
		closesocket(fd);

	std::cout << "finish\n";
	std::cout << "fail number:" << failCount << "\n";
	std::cout << "success number:" << successCount << "\n";
}
