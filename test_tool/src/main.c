#define _GNU_SOURCE
#include "test.h"

#include <ctype.h>
#include <errno.h>
#include <inttypes.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define SYNC_SLAVE_LIST_BUFFER_SIZE 4096

static char* trimWhitespace(char* text)
{
	while (isspace((unsigned char)*text))
		text++;

	char* end = text + strlen(text);
	while (end > text && isspace((unsigned char)end[-1]))
		end--;
	*end = '\0';
	return text;
}

// 极简 ini 解析：在 [section] 段查找 key，值（去首尾空白）写入 out，成功返回 1
static int iniGetStr(const char* path, const char* section, const char* key,
	char* out, size_t outLen)
{
	FILE* fp = fopen(path, "r");
	if (fp == NULL)
		return 0;

	char line[SYNC_SLAVE_LIST_BUFFER_SIZE];
	int inSection = 0;
	int found = 0;
	while (fgets(line, sizeof(line), fp) != NULL)
	{
		char* s = line;
		while (*s == ' ' || *s == '\t')
			s++;

		// 去掉行尾空白与换行
		size_t n = strlen(s);
		while (n > 0 && (s[n - 1] == '\n' || s[n - 1] == '\r'
			|| s[n - 1] == ' ' || s[n - 1] == '\t'))
			s[--n] = '\0';

		if (*s == '\0' || *s == ';' || *s == '#')
			continue;

		// 段头 [section]
		if (*s == '[')
		{
			char* end = strchr(s, ']');
			if (end == NULL)
				continue;
			*end = '\0';
			inSection = (strcmp(s + 1, section) == 0);
			continue;
		}

		if (!inSection)
			continue;

		char* eq = strchr(s, '=');
		if (eq == NULL)
			continue;
		*eq = '\0';

		// key 去尾部空白
		char* k = s;
		size_t kn = strlen(k);
		while (kn > 0 && (k[kn - 1] == ' ' || k[kn - 1] == '\t'))
			k[--kn] = '\0';

		// value 去头部空白
		char* v = eq + 1;
		while (*v == ' ' || *v == '\t')
			v++;

		// 当前配置格式不支持引号，分号和井号之后均视为行内注释。
		char* comment = strpbrk(v, ";#");
		if (comment != NULL)
			*comment = '\0';
		v = trimWhitespace(v);

		if (strcmp(k, key) == 0)
		{
			strncpy(out, v, outLen - 1);
			out[outLen - 1] = '\0';
			found = 1;
			break;
		}
	}

	fclose(fp);
	return found;
}

static int iniGetInt(const char* path, const char* section, const char* key, int def)
{
	char buf[64] = {};
	if (iniGetStr(path, section, key, buf, sizeof(buf)))
		return atoi(buf);
	return def;
}

// Value 大小使用严格的正整数字节数，拒绝负数、单位后缀和溢出。
static int iniGetSize(const char* path, const char* key, size_t def, size_t* out)
{
	char buffer[64] = {};
	*out = def;
	if (!iniGetStr(path, "common", key, buffer, sizeof(buffer)))
		return 1;
	if (!isdigit((unsigned char)buffer[0]))
		return 0;
	char* end = NULL;
	errno = 0;
	uintmax_t value = strtoumax(buffer, &end, 10);
	if (errno == ERANGE || *end != '\0' || value == 0 || value > SIZE_MAX)
		return 0;
	*out = (size_t)value;
	return 1;
}

// 每次运行仅创建一份公共池，选中的测试借用，退出后由入口统一释放。
static int prepareTestPool(TestDataPool* pool, size_t keyCount,
                          size_t valueMinSize, size_t valueMaxSize, size_t valueSeed)
{
	puts("[准备测试数据]");
	fflush(stdout);
	if (testDataPoolInit(pool, keyCount, valueMinSize, valueMaxSize, valueSeed) != 0)
	{
		testDataPoolFree(pool);
		fprintf(stderr, "数据预处理失败：无法创建公共 Key/Value 池\n");
		return -1;
	}
	return 0;
}

static struct sockaddr_in makeAddr(const char* ip, short port)
{
	struct sockaddr_in addr = {};
	addr.sin_family = AF_INET;
	inet_pton(AF_INET, ip, &addr.sin_addr.s_addr);
	addr.sin_port = htons(port);
	return addr;
}

static int makeCheckedAddr(const char* ip, long port,
	struct sockaddr_in* addr)
{
	if (ip == NULL || *ip == '\0' || port <= 0 || port > 65535)
		return 0;

	struct sockaddr_in parsed = {};
	parsed.sin_family = AF_INET;
	if (inet_pton(AF_INET, ip, &parsed.sin_addr) != 1)
		return 0;
	parsed.sin_port = htons((unsigned short)port);
	*addr = parsed;
	return 1;
}

static int parseSlaveEndpoint(const char* endpoint, struct sockaddr_in* addr)
{
	char endpointCopy[128] = {};
	size_t endpointLen = strlen(endpoint);
	if (endpointLen >= sizeof(endpointCopy))
		return 0;
	memcpy(endpointCopy, endpoint, endpointLen + 1);

	char* text = trimWhitespace(endpointCopy);
	char* colon = strrchr(text, ':');
	if (colon == NULL || colon == text || strchr(text, ':') != colon)
		return 0;

	*colon = '\0';
	char* ip = trimWhitespace(text);
	char* portText = trimWhitespace(colon + 1);
	if (*portText == '\0')
		return 0;

	errno = 0;
	char* end = NULL;
	long port = strtol(portText, &end, 10);
	if (errno != 0 || end == portText || *trimWhitespace(end) != '\0')
		return 0;

	return makeCheckedAddr(ip, port, addr);
}

static int parseSlaveList(const char* list, struct sockaddr_in** addrs,
	size_t* count)
{
	*addrs = NULL;
	*count = 0;

	char* copy = strdup(list);
	if (copy == NULL)
		return 0;

	size_t capacity = 4;
	struct sockaddr_in* parsed =
		(struct sockaddr_in*)calloc(capacity, sizeof(*parsed));
	if (parsed == NULL)
	{
		free(copy);
		return 0;
	}

	char* cursor = copy;
	while (1)
	{
		char* comma = strchr(cursor, ',');
		if (comma != NULL)
			*comma = '\0';

		char* endpoint = trimWhitespace(cursor);
		if (*endpoint == '\0')
			goto fail;

		if (*count == capacity)
		{
			size_t newCapacity = capacity * 2;
			struct sockaddr_in* enlarged = (struct sockaddr_in*)realloc(
				parsed, newCapacity * sizeof(*parsed));
			if (enlarged == NULL)
				goto fail;
			parsed = enlarged;
			capacity = newCapacity;
		}

		if (!parseSlaveEndpoint(endpoint, &parsed[*count]))
		{
			printf("invalid sync slave endpoint: %s\n", endpoint);
			goto fail;
		}
		(*count)++;

		if (comma == NULL)
			break;
		cursor = comma + 1;
	}

	free(copy);
	*addrs = parsed;
	return *count > 0;

fail:
	free(parsed);
	free(copy);
	*count = 0;
	return 0;
}

static int sameEndpoint(const struct sockaddr_in* left,
	const struct sockaddr_in* right)
{
	return left->sin_addr.s_addr == right->sin_addr.s_addr &&
		left->sin_port == right->sin_port;
}

static int validateSyncTopology(const struct sockaddr_in* master,
	const struct sockaddr_in* slaves, size_t slaveCount)
{
	for (size_t i = 0; i < slaveCount; i++)
	{
		if (sameEndpoint(master, &slaves[i]))
		{
			printf("sync slave %zu must not be the master endpoint\n", i + 1);
			return 0;
		}

		for (size_t j = 0; j < i; j++)
		{
			if (sameEndpoint(&slaves[j], &slaves[i]))
			{
				printf("duplicate sync slave endpoints: %zu and %zu\n",
					j + 1, i + 1);
				return 0;
			}
		}
	}
	return 1;
}

// 入参：配置文件路径。各测试参数从 ini 的对应 section 读取
int main(int argc, char** argv)
{
	if (argc < 2)
	{
		printf("usage: %s <config.ini>\n", argv[0]);
		return -1;
	}
	const char* ini = argv[1];

	int mode = iniGetInt(ini, "common", "mode", -1);
	size_t valueMinSize = TEST_DEFAULT_VALUE_MIN_SIZE;
	size_t valueMaxSize = TEST_DEFAULT_VALUE_MAX_SIZE;
	if ((mode >= 1 && mode <= 3) &&
		(!iniGetSize(ini, "valueMinSize", TEST_DEFAULT_VALUE_MIN_SIZE, &valueMinSize) ||
		 !iniGetSize(ini, "valueMaxSize", TEST_DEFAULT_VALUE_MAX_SIZE, &valueMaxSize) ||
		 valueMinSize > valueMaxSize || valueMaxSize > SIZE_MAX / TEST_VALUE_POOL_SIZE - TEST_VALUE_FRAME_OVERHEAD))
	{
		fprintf(stderr, "invalid [common] valueMinSize/valueMaxSize: use positive integer bytes, "
			"valueMinSize <= valueMaxSize, valueMaxSize <= %zu\n",
			SIZE_MAX / TEST_VALUE_POOL_SIZE - TEST_VALUE_FRAME_OVERHEAD);
		return -1;
	}


	size_t valueSeed;
	if (!iniGetSize(ini, "valueSeed", 0, &valueSeed))
	{
		fprintf(stderr, "invalid [common] valueSeed (use a positive integer or omit)\n");
		return -1;
	}

	// 兼容只有 [memory] batchSize 的旧配置，公共配置优先。
	size_t batchSize;
	int legacyBatch = iniGetInt(ini, "memory", "batchSize", 10);
	if (!iniGetSize(ini, "batchSize", (size_t)legacyBatch, &batchSize) ||
	    batchSize < 1 || batchSize > 1024)
	{
		fprintf(stderr, "invalid [common] batchSize (1..1024)\n");
		return -1;
	}

	if (mode == 1) // 内存压力测试
	{
		char ip[64] = {};
		iniGetStr(ini, "memory", "ip", ip, sizeof(ip));
		short port = (short)iniGetInt(ini, "memory", "port", 0);
		size_t startCount = (size_t)iniGetInt(ini, "memory", "startCount", 0);
		size_t requestCount = (size_t)iniGetInt(ini, "memory", "requestCount", 0);
		struct sockaddr_in addr = makeAddr(ip, port);
		size_t mixedSetCount = requestCount / 5 * 3;
		size_t remainder = requestCount % 5;
		mixedSetCount += remainder < 3 ? remainder : 3;
		if (mixedSetCount > SIZE_MAX - startCount)
		{
			fprintf(stderr, "memory key count overflow\n");
			return -1;
		}
		TestDataPool pool = {};
		if (prepareTestPool(&pool, startCount + mixedSetCount, valueMinSize, valueMaxSize, valueSeed) != 0)
			return -1;
		int result = memoryTest(&addr, startCount, requestCount, (unsigned)batchSize, &pool);
		testDataPoolFree(&pool);
		return result;
	}
	else if (mode == 2) // 持久化测试
	{
		char ip[64] = {};
		iniGetStr(ini, "store", "ip", ip, sizeof(ip));
		short port = (short)iniGetInt(ini, "store", "port", 0);
		int count = iniGetInt(ini, "store", "count", 0);
		if (count <= 0)
		{
			fprintf(stderr, "invalid [store] count (must be positive)\n");
			return -1;
		}

		struct sockaddr_in addr = makeAddr(ip, port);
		TestDataPool pool = {};
		if (prepareTestPool(&pool, (size_t)count, valueMinSize, valueMaxSize, valueSeed) != 0)
			return -1;
		int result = storeTest(&addr, (size_t)count, (unsigned)batchSize, &pool);
		testDataPoolFree(&pool);
		return result;
	}
	else if (mode == 3) // 主从同步测试
	{
		char mip[64] = {};
		iniGetStr(ini, "sync", "masterIp", mip, sizeof(mip));
		int mport = iniGetInt(ini, "sync", "masterPort", 0);
		size_t fullCount = (size_t)iniGetInt(ini, "sync", "fullCount", 0);
		size_t incrCount = (size_t)iniGetInt(ini, "sync", "incrCount", 0);
		size_t steadyCount = (size_t)iniGetInt(ini, "sync", "steadyCount", 0);

		struct sockaddr_in maddr = {};
		if (!makeCheckedAddr(mip, mport, &maddr))
		{
			printf("invalid sync master address: %s:%d\n", mip, mport);
			return -1;
		}

		struct sockaddr_in* saddrs = NULL;
		size_t slaveCount = 0;
		char slaveList[SYNC_SLAVE_LIST_BUFFER_SIZE] = {};
		if (iniGetStr(ini, "sync", "slaves", slaveList,
			sizeof(slaveList)))
		{
			if (!parseSlaveList(slaveList, &saddrs, &slaveCount))
			{
				printf("sync.slaves must use ip:port[, ip:port...] format\n");
				return -1;
			}
		}
		else
		{
			// 兼容旧配置，建议迁移到 slaves = ip:port, ip:port。
			int legacySlaveCount =
				iniGetInt(ini, "sync", "slaveCount", 0);
			if (legacySlaveCount <= 0)
			{
				printf("sync.slaves is required\n");
				return -1;
			}

			slaveCount = (size_t)legacySlaveCount;
			saddrs = (struct sockaddr_in*)calloc(slaveCount,
				sizeof(*saddrs));
			if (saddrs == NULL)
			{
				printf("alloc slave addrs fail\n");
				return -1;
			}

			printf("WARN: slaveIpN/slavePortN is deprecated; "
				"use sync.slaves instead\n");
			for (size_t i = 0; i < slaveCount; i++)
			{
				char sip[64] = {};
				char ipKey[32] = {};
				char portKey[32] = {};
				snprintf(ipKey, sizeof(ipKey), "slaveIp%zu", i + 1);
				snprintf(portKey, sizeof(portKey), "slavePort%zu", i + 1);
				iniGetStr(ini, "sync", ipKey, sip, sizeof(sip));
				int sport = iniGetInt(ini, "sync", portKey, 0);
				if (!makeCheckedAddr(sip, sport, &saddrs[i]))
				{
					printf("invalid legacy sync slave address %zu: %s:%d\n",
						i + 1, sip, sport);
					free(saddrs);
					return -1;
				}
			}
		}

		if (!validateSyncTopology(&maddr, saddrs, slaveCount))
		{
			free(saddrs);
			return -1;
		}

		if (incrCount == 0 || steadyCount == 0 || incrCount > SIZE_MAX - fullCount ||
			steadyCount > SIZE_MAX - fullCount - incrCount ||
			fullCount + incrCount + steadyCount > SIZE_MAX - 2)
		{
			fprintf(stderr, "invalid sync counts or key count overflow\n");
			free(saddrs);
			return -1;
		}
		TestDataPool pool = {};
		if (prepareTestPool(&pool, fullCount + incrCount + steadyCount + 2,
		                    valueMinSize, valueMaxSize, valueSeed) != 0)
		{
			free(saddrs);
			return -1;
		}
		int result = syncTest(&maddr, saddrs, slaveCount, fullCount, incrCount,
		                      steadyCount, (unsigned)batchSize, &pool);
		testDataPoolFree(&pool);
		free(saddrs);
		return result;
	}
	else
	{
		printf("unknown mode: %d (config: %s)\n", mode, ini);
		return -1;
	}

	return 0;
}
