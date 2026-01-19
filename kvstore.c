


#include <time.h>
#include "kvstore.h"
#include "base.h"
#include "serialize.h"
#include "kvRbTree.h"
#include "kvHash.h"
#include "kvSkiplist.h"
#include"RBMap.h"
#include "dispatcher.h"

#if ENABLE_ARRAY
extern kvs_array_t global_array;
#endif


RBTree g_rbTree;
HashTable g_hash;
SkipList g_skipList;

RBTree g_rbTreeMod;


const char* command[] = {
	"SET", "GET", "DEL", "MOD", "EXIST",
	"KVCLOSE"
};

enum {
	KVS_CMD_START = 0,
	// array
	KVS_CMD_SET = KVS_CMD_START,
	KVS_CMD_GET,
	KVS_CMD_DEL,
	KVS_CMD_MOD,
	KVS_CMD_EXIST,
	// rbtree
	//KVS_CMD_RSET,
	//KVS_CMD_RGET,
	//KVS_CMD_RDEL,
	//KVS_CMD_RMOD,
	//KVS_CMD_REXIST,
	//// hash
	//KVS_CMD_HSET,
	//KVS_CMD_HGET,
	//KVS_CMD_HDEL,
	//KVS_CMD_HMOD,
	//KVS_CMD_HEXIST,

	//Control CMD
	KVS_CMD_CLOSE,

	KVS_CMD_COUNT,
};

SerializeBufferInfor* cbOprInfor = NULL;
int cbOprPos = -1;
void trCB(CharP* key, CharP* value)
{
	memcpy(&cbOprInfor->keys[cbOprPos], key, sizeof(CharP));
	memcpy(&cbOprInfor->values[cbOprPos], value, sizeof(CharP));
	cbOprPos++;
}

int kvs_split_token(char* msg, char* tokens[]) {

	if (msg == NULL || tokens == NULL) return -1;

	int idx = 0;
	char* token = strtok(msg, " ");

	while (token != NULL) {
		//printf("idx: %d, %s\n", idx, token);

		tokens[idx++] = token;
		token = strtok(NULL, " ");
	}

	return idx;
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
			mallocBufferInfor(bufferInfor.count);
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
			bufferInfor.count = (uint)rbTreeSize(&g_rbTreeMod);
			mallocBufferInfor(bufferInfor.count);

			cbOprInfor = &bufferInfor;
			cbOprPos = 0;
			rbTreeTraverse(&g_rbTree, &trCB);
			cbOprInfor = NULL;
			cbOprPos = 0;
			uint pos = 0;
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
			uint pos = 0;
		}
		break;
		case eSkipList:
		{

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
		time_t currentTime = { 0 };
		struct tm* info;
		time(&currentTime);
		info = localtime(&currentTime);
		char fileName[64] = {};
		strftime(fileName, sizeof(fileName), "./mod_%Y%m%d_%H%M%S.kv.db", info);

		SerializeBufferInfor bufferInfor = {};
		bufferInfor.version = 1;
		bufferInfor.count = (uint)rbTreeSize(&g_rbTreeMod);
		mallocBufferInfor(&bufferInfor);

		cbOprInfor = &bufferInfor;
		cbOprPos = 0;
		rbTreeTraverse(&g_rbTreeMod, &trCB);
		cbOprInfor = NULL;
		cbOprPos = 0;
		uint pos = 0;

		serializeArrayOut(fileName, &bufferInfor);
		freeBufferInfor(&bufferInfor);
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
	if (_config.workMode == eModifi)
	{
		hashSet(&g_hash, key, value);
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
	if (_config.workMode == eModifi)
	{
		CharP* value = (CharP*)kvs_malloc(sizeof(CharP));
		value->buffer = NULL;
		value->length = 0;
		hashSet(&g_rbTreeMod, key, value);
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
	if (_config.workMode == eModifi)
	{
		rbTreeSet(&g_rbTreeMod, key, value);
		rbTreeMod(&g_rbTreeMod, key, value);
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

int kvs_filter_protocol(char** tokens, int count, char* response) {

	if (tokens[0] == NULL || count == 0 || response == NULL) return -1;

	int cmd = KVS_CMD_START;
	for (cmd = KVS_CMD_START; cmd < KVS_CMD_COUNT; cmd++) {
		if (strcmp(tokens[0], command[cmd]) == 0) {
			break;
		}
	}

	int length = 0;
	int ret = 0;
	char* key = tokens[1];
	char* value = tokens[2];

	switch (cmd) {
	case KVS_CMD_CLOSE:
	{
		exitKVStore();
	}
	break;
	case KVS_CMD_SET:
	{
		int ret = kvSet(key, value);
		if (ret < 0) {
			length = sprintf(response, "ERROR\r\n");
		}
		else if (ret == 0) {
			length = sprintf(response, "OK\r\n");
		}
		else {
			length = sprintf(response, "EXIST\r\n");
		}
	}
	break;
	case KVS_CMD_GET:
	{
		char* result = kvGet(key);
		if (result == NULL) {
			length = sprintf(response, "NO EXIST\r\n");
		}
		else {
			length = sprintf(response, "%s\r\n", result);
		}
	}
	break;
	case KVS_CMD_DEL:
	{
		ret = kvDel(key);
		if (ret < 0) {
			length = sprintf(response, "ERROR\r\n");
		}
		else if (ret == 0) {
			length = sprintf(response, "OK\r\n");
		}
		else {
			length = sprintf(response, "NO EXIST\r\n");
		}
	}
	break;
	case KVS_CMD_MOD:
	{
		ret = kvMod(key, value);
		if (ret < 0) {
			length = sprintf(response, "ERROR\r\n");
		}
		else if (ret == 0) {
			length = sprintf(response, "OK\r\n");
		}
		else {
			length = sprintf(response, "NO EXIST\r\n");
		}
	}
	break;
	case KVS_CMD_EXIST:
	{
		ret = kvExist(key);
		if (ret == 0) {
			length = sprintf(response, "EXIST\r\n");
		}
		else {
			length = sprintf(response, "NO EXIST\r\n");
		}
	}
	break;
	default:length = sprintf(response, "INVALID COMMAND\r\n");;
	}

	return length;
}


/*
 * msg: request message
 * length: length of request message
 * response: need to send
 * @return : length of response
 */

CharP kvsEventCB(ProtocolCMD* cmd)
{

}

int kvs_protocol(char* msg, int length, char* response) {  //
	if (msg == NULL || length <= 0 || response == NULL) return -1;

	//printf("recv %d : %s\n", length, msg);

	char* tokens[KVS_MAX_TOKENS] = { 0 };

	int count = kvs_split_token(msg, tokens);
	if (count == -1) return -1;

	//memcpy(response, msg, length);

	return kvs_filter_protocol(tokens, count, response);
}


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
		skipListCreate(&g_rbTree);
	}

	if (_config.workMode == eModifi)
	{
		memset(&g_rbTreeMod, 0, sizeof(RBTree));
		rbTreeCreate(&g_rbTreeMod);
	}
	if (_config.kvdb != NULL)
	{
		SerializeBufferInfor bufferInfor = {};
		serializeArrayIn(_config.kvdb, &bufferInfor);
		for (uint i = 0; i < bufferInfor.count; i++)
		{
			char* key = bufferInfor.keys[i].buffer;
			char* value = bufferInfor.values[i].buffer;

			kvSet(key, value);
		}
		freeBufferInfor(&bufferInfor);
	}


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
	if (_config.workMode == eModifi)
	{
		rbTreeDestory(&g_rbTreeMod);
	}
	if (_config.kvdb != NULL)
	{
		free(_config.kvdb);
		_config.kvdb = NULL;
	}
}

static void initConfig(char* configFile)
{
	_config.startPort = 8000;
	_config.portCount = 100;
	_config.netMode = eRector;
	_config.structure = eRbtree;
	_config.workMode = eAllData;
	_config.grade = eMaster;
	_config.kvdb = NULL;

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
	}
	fclose(fileP);
}

int main(int argc, char* argv[]) {
	if (argc != 2) return -1;

	creatMemPool(&kv_memPool, 1000);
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


