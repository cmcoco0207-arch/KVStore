



#include "kvstore.h"
#include "base.h"
#include "serialize.h"
#include "memPool.h"
#include <time.h>

#if ENABLE_ARRAY
extern kvs_array_t global_array;
#endif

#if ENABLE_RBTREE
extern kvs_rbtree_t global_rbtree;
#endif

#if ENABLE_HASH
extern kvs_hash_t global_hash;
#endif

extern kvs_hash_t kvs_mod_hash;

MemPool kv_memPool;

void* kvs_malloc(size_t size) {
	return mallocFromMemPool(&kv_memPool, size);
}

void kvs_free(void* ptr) {
	return freeFromMemPool(&kv_memPool, ptr);
}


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



const char* response[] = {

};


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
				bufferInfor.keys[i].buffer = global_array.table[i].key;
				bufferInfor.keys[i].length = strlen(bufferInfor.keys[i].buffer);

				bufferInfor.values[i].buffer = global_array.table[i].value;
				bufferInfor.values[i].length = strlen(bufferInfor.values[i].buffer);
			}
		}
		break;
		case eRbtree:
		{
			//bufferInfor.count = global_rbtree;
			mallocBufferInfor(bufferInfor.count);
		}
		break;
		case eHash:
		{
			bufferInfor.count = global_hash.count;
			mallocBufferInfor(&bufferInfor);
			uint pos = 0;
			for (uint i = 0; i < global_hash.max_slots; i++)
			{
				hashnode_t* hashNode = global_hash.nodes[i];
				if (hashNode == NULL
					|| hashNode->key == NULL)
				{
					continue;
				}

				bufferInfor.keys[pos].buffer = hashNode->key;
				bufferInfor.keys[pos].length = strlen(bufferInfor.keys[pos].buffer);

				bufferInfor.values[pos].buffer = hashNode->value;
				bufferInfor.values[pos].length = strlen(bufferInfor.values[pos].buffer);
				pos++;
				if (pos == bufferInfor.count)
				{
					break;
				}
			}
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
		bufferInfor.count = kvs_mod_hash.count;
		mallocBufferInfor(&bufferInfor);
		uint pos = 0;
		for (uint i = 0; i < kvs_mod_hash.max_slots; i++)
		{
			hashnode_t* hashNode = kvs_mod_hash.nodes[i];
			if (hashNode == NULL
				|| hashNode->key == NULL)
			{
				continue;
			}

			bufferInfor.keys[pos].buffer = hashNode->key;
			bufferInfor.keys[pos].length = strlen(bufferInfor.keys[pos].buffer);

			bufferInfor.values[pos].buffer = hashNode->value;
			bufferInfor.values[pos].length = strlen(bufferInfor.values[pos].buffer);
			pos++;
			if (pos == bufferInfor.count)
			{
				break;
			}
		}
		serializeArrayOut(fileName, &bufferInfor);
		freeBufferInfor(&bufferInfor);
	}

	_exitKV = 1;
}

// SET Key Value
// tokens[0] : SET
// tokens[1] : Key
// tokens[2] : Value

int kvSet(char* key, char* value)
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
		res = kvs_rbtree_set(&global_rbtree, key, value);
	}
	break;
	case eHash:
	{
		res = kvs_hash_set(&global_hash, key, value);
	}
	break;
	case eSkipList:
	{

	}
	break;
	default:
		break;
	}
	if (_config.workMode == eModifi)
	{
		kvs_hash_set(&kvs_mod_hash, key, value);
	}
	return res;
}
char* kvGet(char* key)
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
		return kvs_rbtree_get(&global_rbtree, key);
	}
	break;
	case eHash:
	{
		return kvs_hash_get(&global_hash, key);
	}
	break;
	case eSkipList:
	{

	}
	break;
	default:
		break;
	}
	return NULL;
}
int kvDel(char* key)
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
		res = kvs_rbtree_del(&global_rbtree, key);
	}
	break;
	case eHash:
	{
		res = kvs_hash_del(&global_hash, key);
	}
	break;
	case eSkipList:
	{

	}
	break;
	default:
		break;
	}
	if (_config.workMode == eModifi)
	{
		char* value = (char*)malloc(1);
		*value = 0;
		kvs_hash_set(&kvs_mod_hash, key, value);
	}
	return res;
}
int kvMod(char* key, char* value)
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
		res = kvs_rbtree_mod(&global_rbtree, key, value);
	}
	break;
	case eHash:
	{
		res = kvs_hash_mod(&global_hash, key, value);
	}
	break;
	case eSkipList:
	{

	}
	break;
	default:
		break;
	}
	if (_config.workMode == eModifi)
	{
		kvs_hash_set(&kvs_mod_hash, key, value);
		kvs_hash_mod(&kvs_mod_hash, key, value);
	}
	return res;
}
int kvExist(char* key)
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
		return kvs_rbtree_exist(&global_rbtree, key);
	}
	break;
	case eHash:
	{
		return kvs_hash_exist(&global_hash, key);
	}
	break;
	case eSkipList:
	{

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

int kvs_protocol(char* msg, int length, char* response) {  //

	// SET Key Value
	// GET Key
	// DEL Key
	if (msg == NULL || length <= 0 || response == NULL) return -1;

	//printf("recv %d : %s\n", length, msg);

	char* tokens[KVS_MAX_TOKENS] = { 0 };

	int count = kvs_split_token(msg, tokens);
	if (count == -1) return -1;

	//memcpy(response, msg, length);

	return kvs_filter_protocol(tokens, count, response);
}


int init_kvengine(void) {

	if (_config.structure == eArray)
	{
		memset(&global_array, 0, sizeof(kvs_array_t));
		kvs_array_create(&global_array);
	}
	else if (_config.structure == eHash)
	{
		memset(&global_hash, 0, sizeof(kvs_hash_t));
		kvs_hash_create(&global_hash);
	}
	else if (_config.structure == eRbtree)
	{
		memset(&global_rbtree, 0, sizeof(kvs_rbtree_t));
		kvs_rbtree_create(&global_rbtree);
	}
	if (_config.workMode == eModifi)
	{
		memset(&kvs_mod_hash, 0, sizeof(kvs_hash_t));
		kvs_hash_create(&kvs_mod_hash);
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
	creatMemPool(&kv_memPool, 1000100 / 9);
	return 0;
}

void dest_kvengine(void) {
	if (_config.structure == eArray)
	{
		kvs_array_destory(&global_array);
	}
	else if (_config.structure == eHash)
	{
		kvs_hash_destory(&global_hash);
	}
	else if (_config.structure == eRbtree)
	{
		kvs_rbtree_destory(&global_rbtree);
	}
	if (_config.workMode == eModifi)
	{
		kvs_hash_destory(&kvs_mod_hash);
	}
	if (_config.kvdb != NULL)
	{
		free(_config.kvdb);
		_config.kvdb = NULL;
	}
	destroyMemPool(&kv_memPool);
}

void initConfig(char* configFile)
{
	_config.startPort = 8000;
	_config.portCount = 100;
	_config.netMode = eRector;
	_config.structure = eHash;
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

	initConfig(argv[1]);

	int port = _config.startPort;

	init_kvengine();


#if (NETWORK_SELECT == NETWORK_REACTOR)
	reactor_start(port, kvs_protocol);  //
#elif (NETWORK_SELECT == NETWORK_PROACTOR)
	ntyco_start(port, kvs_protocol);
#elif (NETWORK_SELECT == NETWORK_NTYCO)
	proactor_start(port, kvs_protocol);
#endif

	dest_kvengine();

}


