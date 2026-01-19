#include "dispatcher.h"
#include "RBMap.h"
RBMap g_fdMsgCacheMap;

EventInputCB g_cb = NULL;

int msgInputCB(int key, CharP* msg, char** response, int* replyLen)
{
	*response = NULL;
	*replyLen = 0;
	if (g_cb == NULL)
	{
		return eFormatError;
	}

	if (msg->length == 0)
	{
		mapDel(&g_fdMsgCacheMap, key);
		return eFormatError;
	}

	CharP* cacheMsg = mapGetValue(&g_fdMsgCacheMap, key);
	int used = 0;
	Protocol prot = {};

	int dataLen = cacheMsg->length + msg->length;
	char* dataBuffer = NULL;
	if (cacheMsg->length == 0)
	{
		dataBuffer = msg->buffer;
	}
	else
	{
		dataBuffer = (char*)kvs_malloc(dataLen);
		memset(dataBuffer, 0, dataLen);
		memcpy(dataBuffer, cacheMsg->buffer, cacheMsg->length);
		memcpy(dataBuffer + cacheMsg->length, msg->buffer, msg->length);

		destroyChar(cacheMsg);
	}

	int res = analysisProtocol(dataBuffer, dataLen, &prot, &used);
	if (res == eFormatError)
	{
		kvs_free(dataBuffer);
		return eFormatError;
	}

	if (res == eLengthError)
	{
		cacheMsg->length = dataLen;
		cacheMsg->buffer = dataBuffer;
		dataBuffer = NULL;
	}
	if (used != msg->length)//有未解析的数据
	{
		size_t surplusLen = used - dataLen;
		char* newBuffer = (char*)kvs_malloc(surplusLen);
		memcpy(newBuffer, dataBuffer + used, surplusLen);
		cacheMsg->length = surplusLen;
		cacheMsg->buffer = newBuffer;
	}
	kvs_free(dataBuffer);

	//处理cmd

	ProtocolCMD* replyCmds = (ProtocolCMD*)kvs_malloc(sizeof(ProtocolCMD) * prot.cmdCount);
	for (int i = 0; i < prot.cmdCount; i++)
	{
		ProtocolCMD* cmd = prot.pCmd + i;
		CharP resMsg = g_cb(cmd);

		ProtocolCMD* reply = replyCmds + i;
		reply->type = eCmdReply;

		reply->keyLen = cmd->keyLen;
		reply->key = (char*)kvs_malloc(reply->keyLen);
		memcpy(reply->key, cmd->key, reply->keyLen);

		reply->valueLen = resMsg.length;
		reply->vlaue = resMsg.buffer;
	}

	Protocol resPro = {};
	resPro.pCmd = replyCmds;
	initProtocol(&resPro, prot.cmdCount);

	char* replyMsg = NULL;
	int len = 0;
	assert(serializeProtocol(&prot, &replyMsg, &len) == eNoError);

	*response = replyMsg;
	*replyLen = len;

	for (int i = 0; i < prot.cmdCount; i++)
	{
		ProtocolCMD* cmd = prot.pCmd + i;
		kvs_free(cmd->key);
		kvs_free(cmd->vlaue);
	}
	kvs_free(replyCmds);
	return eNoError;
}

void registerEventInputCB(EventInputCB cb)
{
	g_cb = cb;
}

void createDispatcher()
{
	mapCreate(&g_fdMsgCacheMap);

}

void destroyDispatcher()
{
	mapDestory(&g_fdMsgCacheMap);
}
