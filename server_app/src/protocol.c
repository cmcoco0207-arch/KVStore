#include "../include/protocol.h"
#include "../include/base.h"
#include <stdio.h>
#include <string.h>

int g_header = 0xaabbeeff;
short g_versions = 1;
int g_protocolDescribeLen = 12;

int serializeProtocolCMD(ProtocolCMD *cmd, char **msg, size_t *msgLen)
{
	if (cmd == NULL)
	{
		return eFormatError;
	}
	*msgLen = sizeof(size_t) + sizeof(cmd->type) + sizeof(cmd->keyLen) + sizeof(cmd->valueLen) + cmd->keyLen + cmd->valueLen;

	char *data = (char *)malloc(*msgLen);
	if (data == NULL)
		return eOprError;
	*msg = data;

	*(size_t *)data = (size_t)*msgLen;
	data += sizeof(size_t);

	*(uint8_t *)data = cmd->type;
	data += sizeof(uint8_t);

	*(int *)data = cmd->keyLen;
	data += sizeof(int);

	*(int *)data = cmd->valueLen;
	data += sizeof(int);

	memcpy(data, cmd->key, cmd->keyLen);
	data += cmd->keyLen;

	memcpy(data, cmd->value, cmd->valueLen);

	return eNoError;
}

int analysisProtocolCMD(char *msg, size_t msgLen, ProtocolCMD *cmd)
{
	if (msg == NULL || cmd == NULL || msgLen <= 8)
	{
		return -1;
	}

	size_t dataLen = *(size_t *)msg;
	msg += sizeof(size_t);
	if (dataLen > msgLen)
	{
		return -1;
	}

	cmd->type = *(uint8_t *)msg;
	msg += sizeof(uint8_t);

	cmd->keyLen = *(int *)msg;
	msg += sizeof(int);

	cmd->valueLen = *(int *)msg;
	msg += sizeof(int);

	cmd->key = msg;
	msg += cmd->keyLen;

	cmd->value = msg;
	msg += cmd->valueLen;

	return dataLen;
}
