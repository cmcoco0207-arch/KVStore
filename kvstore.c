

#pragma once
#define _GNU_SOURCE
#include <dlfcn.h>
#include "kvstore.h"
#include "serialize.h"
#include "kvRbTree.h"
#include "kvHash.h"
#include "kvSkiplist.h"
#include"RBMap.h"
#include "dispatcher.h"
#include "distributed.h"

#if ENABLE_ARRAY
extern kvs_array_t global_array;
#endif
SyncTool g_sync;
FILE* g_modifiFile = NULL;
RBTree g_rbTree;
HashTable g_hash;
SkipList g_skipList;

SerializeBufferInfor* cbOprInfor = NULL;
int cbOprPos = -1;
void trCB(CharP* key, CharP* value)
{
	memcpy(&cbOprInfor->keys[cbOprPos], key, sizeof(CharP));
	memcpy(&cbOprInfor->values[cbOprPos], value, sizeof(CharP));
	cbOprPos++;
}

void exitKVStore()
{
	if (_config.workMode == eAllData)
	{
		time_t currentTime = { 0 };
		struct tm* info;
		time(&currentTime);
		info = localtime(&currentTime);
		char fileName[64] = {};
		strftime(fileName, sizeof(fileName), "./all_%Y%m%d_%H%M%S.kv.db", info);

		SerializeBufferInfor bufferInfor = {};
		bufferInfor.version = 1;
		switch (_config.structure)
		{
		case eArray:
		{
			bufferInfor.count = global_array.total;
			mallocBufferInfor(&bufferInfor);
			for (uint i = 0; i < bufferInfor.count; i++)
			{
				bufferInfor.keys[i].buffer = global_array.table[i].key.buffer;
				bufferInfor.keys[i].length = global_array.table[i].key.length;

				bufferInfor.values[i].buffer = global_array.table[i].value.buffer;
				bufferInfor.values[i].length = global_array.table[i].value.length;
			}
		}
		break;
		case eRbtree:
		{
			bufferInfor.count = (uint)rbTreeSize(&g_rbTree);
			mallocBufferInfor(&bufferInfor);

			cbOprInfor = &bufferInfor;
			cbOprPos = 0;
			rbTreeTraverse(&g_rbTree, &trCB);
			cbOprInfor = NULL;
			cbOprPos = 0;
		}
		break;
		case eHash:
		{
			bufferInfor.count = hashCount(&g_hash);
			mallocBufferInfor(&bufferInfor);

			cbOprInfor = &bufferInfor;
			cbOprPos = 0;
			hashTraverse(&g_hash, &trCB);
			cbOprInfor = NULL;
			cbOprPos = 0;
		}
		break;
		case eSkipList:
		{
			bufferInfor.count = skipListCount(&g_skipList);
			mallocBufferInfor(&bufferInfor);

			cbOprInfor = &bufferInfor;
			cbOprPos = 0;
			skipListTraverse(&g_skipList, &trCB);
			cbOprInfor = NULL;
			cbOprPos = 0;
		}
		break;
		default:
			break;
		}

		serializeArrayOut(fileName, &bufferInfor);
		freeBufferInfor(&bufferInfor);
	}
	else if (_config.workMode == eModifi)
	{
		fclose(g_modifiFile);
	}

	_exitKV = 1;
}

// SET Key Value
// tokens[0] : SET
// tokens[1] : Key
// tokens[2] : Value

static int kvSet(CharP* key, CharP* value)
{
	int res = -1;
	switch (_config.structure)
	{
	case eArray:
	{
		res = kvs_array_set(&global_array, key, value);
	}
	break;
	case eRbtree:
	{
		res = rbTreeSet(&g_rbTree, key, value);
		CharP* temp = rbTreeGet(&g_rbTree, key);
	}
	break;
	case eHash:
	{
		res = hashSet(&g_hash, key, value);
	}
	break;
	case eSkipList:
	{
		res = skipListSet(&g_skipList, key, value);
	}
	break;
	default:
		break;
	}
	return res;
}
static CharP* kvGet(CharP* key)
{
	switch (_config.structure)
	{
	case eArray:
	{
		return kvs_array_get(&global_array, key);
	}
	break;
	case eRbtree:
	{
		return rbTreeGet(&g_rbTree, key);
	}
	break;
	case eHash:
	{
		return hashGet(&g_hash, key);
	}
	break;
	case eSkipList:
	{
		return skipListGet(&g_skipList, key);
	}
	break;
	default:
		break;
	}
	return NULL;
}
static int kvDel(CharP* key)
{
	int res = -1;
	switch (_config.structure)
	{
	case eArray:
	{
		res = kvs_array_del(&global_array, key);
	}
	break;
	case eRbtree:
	{
		res = rbTreeDel(&g_rbTree, key);
	}
	break;
	case eHash:
	{
		res = hashDel(&g_hash, key);
	}
	break;
	case eSkipList:
	{
		res = skipListDel(&g_skipList, key);
	}
	break;
	default:
		break;
	}
	return res;
}
static int kvMod(CharP* key, CharP* value)
{
	int res = -1;
	switch (_config.structure)
	{
	case eArray:
	{
		res = kvs_array_mod(&global_array, key, value);
	}
	break;
	case eRbtree:
	{
		res = rbTreeMod(&g_rbTree, key, value);
	}
	break;
	case eHash:
	{
		res = hashMod(&g_hash, key, value);
	}
	break;
	case eSkipList:
	{
		res = skipListMod(&g_skipList, key, value);
	}
	break;
	default:
		break;
	}
	return res;
}
static int kvExist(CharP* key)
{
	switch (_config.structure)
	{
	case eArray:
	{
		return kvs_array_exist(&global_array, key);
	}
	break;
	case eRbtree:
	{
		return rbTreeExist(&g_rbTree, key);
	}
	break;
	case eHash:
	{
		return hashExist(&g_hash, key);
	}
	break;
	case eSkipList:
	{
		return skipListExist(&g_skipList, key);
	}
	break;
	default:
		break;
	}
	return -1;
}

static int doCMD(ProtocolCMD* cmd, CharP* reply)
{

	CharP res = {};

	CharP key = { .buffer = cmd->key,.length = cmd->keyLen };
	CharP value = { .buffer = cmd->value,.length = cmd->valueLen };
	int ret = -1;
	switch (cmd->type)
	{
	case eCmdSet:
	{
		ret = kvSet(&key, &value);
		if (ret == 0)
		{
			char* resMsg = "OK";
			res.length = strlen(resMsg);
			res.buffer = (char*)kvs_malloc(res.length);
			memcpy(res.buffer, resMsg, res.length);
		}
	}
	break;
	case eCmdGet:
	{
		CharP* result = kvGet(&key);
		if (result != NULL)
		{
			ret = 0;
			res.length = result->length;
			res.buffer = (char*)kvs_malloc(res.length);
			memcpy(res.buffer, result->buffer, res.length);
		}
	}
	break;
	case eCmdDel:
	{
		ret = kvDel(&key);
		if (ret == 0)
		{
			char* resMsg = "OK";
			res.length = strlen(resMsg);
			res.buffer = (char*)kvs_malloc(res.length);
			memcpy(res.buffer, resMsg, res.length);
		}
	}
	break;
	case eCmdMod:
	{
		ret = kvMod(&key, &value);
		if (ret == 0)
		{
			char* resMsg = "OK";
			res.length = strlen(resMsg);
			res.buffer = (char*)kvs_malloc(res.length);
			memcpy(res.buffer, resMsg, res.length);
		}
	}
	break;
	case eCmdExist:
	{
		ret = kvExist(&key);
		if (ret == 0)
		{
			char* resMsg = "EXIST";
			res.length = strlen(resMsg);
			res.buffer = (char*)kvs_malloc(res.length);
			memcpy(res.buffer, resMsg, res.length);
		}
	}
	break;
	case eCmdClose:
	{
		exitKVStore();
	}
	break;
	default:
	{
		printf("INVALID COMMAND");
	}
	break;
	}

	if (ret < 0)
	{
		return eOprError;
	}

	if (reply != NULL)
		*reply = res;
	return eNoError;
}

static int kvsEventCB(ProtocolCMD* cmd, CharP* reply)
{
	if (cmd == NULL
		|| reply == NULL)
	{
		return eOprError;
	}

	if (_config.grade == eMaster)//主机模式下需要将写操作同步给从机
	{
		pushCMD(&g_sync, cmd);
	}
	else if (_config.grade == eSlaver)//从机模式下，每当触发事件后要从主机中同步已发生的写操作
	{
		ProtocolCMD syncCMD = {};
		while (1)
		{
			if (popCMD(&g_sync, &syncCMD) != 0)
				break;
			CharP* res = NULL;
			doCMD(&syncCMD, res);
			destroyChar(res);
			memset(&syncCMD, 0, sizeof(ProtocolCMD));
		}
	}

	if (_config.workMode == eModifi
		&& (cmd->type == eCmdSet
			|| cmd->type == eCmdMod
			|| cmd->type == eCmdDel))
	{
		char* data = NULL;
		int len = 0;
		if (serializeProtocolCMD(cmd, &data, &len) != eNoError)
		{
			printf("serializeProtocolCMD fail\n");
		}
		else
		{
			fwrite(data, len, 1, g_modifiFile);
			kvs_free(data);
		}
	}
	return doCMD(cmd, reply);;
}
//
//int kvs_protocol(char* msg, int length, char* response) {  //
//	if (msg == NULL || length <= 0 || response == NULL) return -1;
//
//	//printf("recv %d : %s\n", length, msg);
//
//	char* tokens[KVS_MAX_TOKENS] = { 0 };
//
//	int count = kvs_split_token(msg, tokens);
//	if (count == -1) return -1;
//
//	//memcpy(response, msg, length);
//
//	return kvs_filter_protocol(tokens, count, response);
//}


static int init_kvengine(void) {

	if (_config.structure == eArray)
	{
		memset(&global_array, 0, sizeof(kvs_array_t));
		kvs_array_create(&global_array);
	}
	else if (_config.structure == eHash)
	{
		memset(&g_hash, 0, sizeof(HashTable));
		hashCreate(&g_hash);
	}
	else if (_config.structure == eRbtree)
	{
		memset(&g_rbTree, 0, sizeof(RBTree));
		rbTreeCreate(&g_rbTree);
	}
	else if (_config.structure == eSkipList)
	{
		memset(&g_skipList, 0, sizeof(RBTree));
		skipListCreate(&g_skipList);
	}

	if (_config.kvdb != NULL)
	{
		if (strncmp(_config.kvdb, "all", 3) == 0)
		{
			SerializeBufferInfor bufferInfor = {};
			serializeArrayIn(_config.kvdb, &bufferInfor);
			printf(_config.kvdb);
			printf("Load all kvengine:%d\n", bufferInfor.count);
			for (uint i = 0; i < bufferInfor.count; i++)
			{
				CharP* key = &bufferInfor.keys[i];
				CharP* value = &bufferInfor.values[i];

				kvSet(key, value);
			}
			freeBufferInfor(&bufferInfor);
		}
		else
		{
			printf("Load mod kvengine\n\n");

			FILE* fileP = fopen(_config.kvdb, "rb");

			if (fileP != NULL)
			{
				char* buffer = (char*)kvs_malloc(8192);
				int surplusSize = 0;
				while (1)
				{
					size_t nSize = fread(buffer + surplusSize, 1, 8192 - surplusSize, fileP);
					if (nSize == 0)
						break;
					int pos = 0;
					nSize += surplusSize;
					while (1)
					{
						ProtocolCMD cmd = {};
						int res = analysisProtocolCMD(buffer + pos, nSize - pos, &cmd);
						if (res == -1)
							break;
						CharP temp = {};
						doCMD(&cmd, &temp);
						destroyChar(&temp);
						pos += res;
					}
					surplusSize = nSize - pos;
					if (surplusSize != 0)
					{
						memcpy(buffer, buffer + pos, surplusSize);
						memset(buffer + surplusSize, 0, pos);
					}
				}

				kvs_free(buffer);
				fclose(fileP);
			}

		}
		printf("Load finish\n");
	}

	if (_config.workMode == eModifi)
	{
		time_t currentTime = { 0 };
		struct tm* info;
		time(&currentTime);
		info = localtime(&currentTime);
		char fileName[64] = {};
		strftime(fileName, sizeof(fileName), "./mod_%Y%m%d_%H%M%S.kv.db", info);

		g_modifiFile = fopen(fileName, "wb");
		if (g_modifiFile == NULL)
		{
			printf("fopen fail\n");
			exit(-1);
		}
	}

	memset(&g_sync, 0, sizeof(SyncTool));
	if (_config.grade == eMaster)
	{
		createMasterSyncTool(&g_sync, _config.mainPort);
	}
	else if (_config.grade == eSlaver)
	{
		createSlaverSyncTool(&g_sync, _config.mainIP, _config.mainPort);
	}

	startSyncTool(&g_sync);

	return 0;
}

static void dest_kvengine(void) {
	if (_config.structure == eArray)
	{
		kvs_array_destory(&global_array);
	}
	else if (_config.structure == eHash)
	{
		hashDestory(&g_hash);
	}
	else if (_config.structure == eRbtree)
	{
		rbTreeDestory(&g_rbTree);
	}
	else if (_config.structure == eSkipList)
	{
		skipListDestory(&g_skipList);
	}

	if (_config.kvdb != NULL)
	{
		free(_config.kvdb);
		_config.kvdb = NULL;
	}

	closeSyncTool(&g_sync);
}

static void initConfig(char* configFile)
{
	_config.startPort = 8000;
	_config.portCount = 100;
	_config.netMode = eRector;
	_config.structure = eSkipList;
	_config.workMode = eAllData;
	_config.grade = eSlaver;
	_config.kvdb = NULL;
	_config.mainIP = 0;
	_config.mainPort = 0;

	FILE* fileP = fopen(configFile, "r");
	if (fileP == NULL)
	{
		return;
	}
	char buffer[100];
	while (fgets(buffer, 100, fileP) != NULL)
	{
		char* key = strtok(buffer, " = ");
		char* value = strtok(NULL, " = ");
		if (key == NULL
			|| value == NULL)
		{
			continue;
		}
		if (value[strlen(value) - 1] == '\n')
			value[strlen(value) - 1] = 0;
		char* endP = NULL;
		int val = strtol(value, endP, 10);

		if (strcmp(key, "startPort") == 0)
		{
			_config.startPort = val;
		}
		else if (strcmp(key, "portCount") == 0)
		{
			_config.portCount = val;
		}
		else if (strcmp(key, "netMode") == 0)
		{
			_config.netMode = val;
		}
		else if (strcmp(key, "structure") == 0)
		{
			_config.structure = val;
		}
		else if (strcmp(key, "workMode") == 0)
		{
			_config.workMode = val;
		}
		else if (strcmp(key, "grade") == 0)
		{
			_config.grade = val;
		}
		else if (strcmp(key, "kvdb") == 0)
		{
			_config.kvdb = (char*)malloc(strlen(value));
			memcpy(_config.kvdb, value, strlen(value));
		}
		else if (strcmp(key, "mainIP") == 0)
		{
			inet_pton(AF_INET, value, &_config.mainIP);
		}
		else if (strcmp(key, "mainPort") == 0)
		{
			_config.mainPort = htons((short)val);
		}
	}
	fclose(fileP);
}

int main(int argc, char* argv[]) {
	if (argc != 2) return -1;

	void* handle = dlsym(RTLD_DEFAULT, "malloc_stats_print");
	if (handle != NULL) {
		printf("SUCCESS: jemalloc is loaded!\n");;
	}
	else {
		printf("FAILURE: Standard malloc is being used.\n");
	}
	creatMemPool(&kv_memPool, 10000);
	initConfig(argv[1]);

	int port = _config.startPort;

	init_kvengine();

	registerEventInputCB(kvsEventCB);
#if (NETWORK_SELECT == NETWORK_REACTOR)
	reactor_start(port, msgInputCB);  //
#elif (NETWORK_SELECT == NETWORK_PROACTOR)
	ntyco_start(port, kvs_protocol);
#elif (NETWORK_SELECT == NETWORK_NTYCO)
	proactor_start(port, kvs_protocol);
#endif

	dest_kvengine();
	destroyMemPool(&kv_memPool);

}


