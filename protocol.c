#include "protocol.h"
#include "base.h"
#include <stdio.h>
#include <string.h>

int g_header = 0xaabbeeff;
short g_versions = 1;
int g_protocolDescribeLen = 12;


int analysisProtocol(char* msg, int msgLen, Protocol* protocol, int* usedLen)
{
	if (msg == NULL
		|| protocol == NULL
		|| msgLen <= g_protocolDescribeLen)
	{
		return eLengthError;
	}
	*usedLen = 0;

	int header = *(int*)msg;
	if (header != g_header)
	{
		return eFormatError;
	}
	msg += sizeof(int);

	short versions = *(short*)msg;
	if (versions != g_versions)
	{
		return eFormatError;
	}
	msg += sizeof(short);

	short count = *(short*)msg;
	msg += sizeof(short);

	int cmdLen = *(int*)msg;
	msg += sizeof(int);

	if (msgLen - g_protocolDescribeLen < cmdLen)
	{
		return eLengthError;
	}

	protocol->header = header;
	protocol->versions = versions;
	protocol->cmdCount = count;
	protocol->cmdBinaryLen = cmdLen;

	ProtocolCMD* cmds = (ProtocolCMD*)malloc(sizeof(ProtocolCMD) * count);
	for (int i = 0; i < count; i++)
	{
		ProtocolCMD* cmd = cmds + i;
		memset(cmd, 0, sizeof(ProtocolCMD));

		cmd->type = *(uint8_t*)msg;
		msg += sizeof(uint8_t);

		cmd->keyLen = *(int*)msg;
		msg += sizeof(int);

		if (cmd->keyLen != 0)
		{
			cmd->key = (char*)malloc(cmd->keyLen);
			memcpy(cmd->key, msg, cmd->keyLen);
			msg += cmd->keyLen;
		}

		cmd->valueLen = *(int*)msg;
		msg += sizeof(int);

		if (cmd->valueLen != 0)
		{
			cmd->value = (char*)malloc(cmd->valueLen);
			memcpy(cmd->value, msg, cmd->valueLen);
			msg += cmd->valueLen;
		}
	}
	protocol->pCmd = cmds;
	*usedLen = cmdLen + g_protocolDescribeLen;
	return 0;
}

int serializeProtocol(Protocol* protocol, char** msg, int* msgLen)
{
	if (protocol == NULL
		|| msg == NULL)
	{
		return eFormatError;
	}

	*msgLen = g_protocolDescribeLen + protocol->cmdBinaryLen;
	char* binyMsg = (char*)malloc(*msgLen);
	*msg = binyMsg;

	*(int*)binyMsg = g_header;
	binyMsg += sizeof(int);

	*(short*)binyMsg = g_versions;
	binyMsg += sizeof(short);

	*(short*)binyMsg = protocol->cmdCount;
	binyMsg += sizeof(short);

	*(int*)binyMsg = protocol->cmdBinaryLen;
	binyMsg += sizeof(int);

	for (int i = 0; i < protocol->cmdCount; i++)
	{
		ProtocolCMD* cmd = protocol->pCmd + i;

		*(uint8_t*)binyMsg = cmd->type;
		binyMsg += sizeof(uint8_t);

		*(int*)binyMsg = cmd->keyLen;
		binyMsg += sizeof(int);

		memcpy(binyMsg, cmd->key, cmd->keyLen);
		binyMsg += cmd->keyLen;

		*(int*)binyMsg = cmd->valueLen;
		binyMsg += sizeof(int);

		memcpy(binyMsg, cmd->value, cmd->valueLen);
		binyMsg += cmd->valueLen;
	}

	return 0;
}

int initProtocol(Protocol* protocol, short cmdCount)
{
	if (protocol == NULL)
	{
		return eFormatError;
	}
	protocol->header = g_header;
	protocol->versions = g_versions;
	protocol->cmdCount = cmdCount;

	protocol->cmdBinaryLen = g_protocolDescribeLen;
	for (int i = 0; i < cmdCount; i++)
	{
		ProtocolCMD* cmd = protocol->pCmd + i;
		protocol->cmdBinaryLen += (9 + cmd->keyLen + cmd->valueLen);
	}

	return 0;
}

int serializeProtocolCMD(ProtocolCMD* cmd, char** msg, int* msgLen)
{
	if (cmd == NULL)
	{
		return eFormatError;
	}
	*msgLen = sizeof(int) + sizeof(cmd->type)
		+ sizeof(cmd->keyLen) + sizeof(cmd->valueLen)
		+ cmd->keyLen + cmd->valueLen;

	char* data = (char*)kvs_malloc(*msgLen);
	*msg = data;

	*(int*)data = *msgLen;
	data += sizeof(int);

	*(uint8_t*)data = cmd->type;
	data += sizeof(uint8_t);

	*(int*)data = cmd->keyLen;
	data += sizeof(int);

	*(int*)data = cmd->valueLen;
	data += sizeof(int);

	memcpy(data, cmd->key, cmd->keyLen);
	data += cmd->keyLen;

	memcpy(data, cmd->value, cmd->valueLen);

	return eNoError;
}

int analysisProtocolCMD(char* msg, int msgLen, ProtocolCMD* cmd)
{
	if (msg == NULL
		|| cmd == NULL
		|| msgLen <= 4)
	{
		return -1;
	}

	int dataLen = *(int*)msg;
	msg += sizeof(int);
	if (dataLen > msgLen)
	{
		return -1;
	}

	cmd->type = *(uint8_t*)msg;
	msg += sizeof(uint8_t);

	cmd->keyLen = *(int*)msg;
	msg += sizeof(int);

	cmd->valueLen = *(int*)msg;
	msg += sizeof(int);

	cmd->key = msg;
	msg += cmd->keyLen;

	cmd->value = msg;
	msg += cmd->valueLen;

	return dataLen;
}
