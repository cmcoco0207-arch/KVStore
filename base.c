#include "base.h"
#define __USE_POSIX199309
#include <time.h>
#include <string.h>
Configuration _config = {};
int _exitKV = 0;
MemPool kv_memPool = {};

void* kvs_malloc(size_t size) {
	//return mallocFromMemPool(&kv_memPool, size);
	return malloc(size);
}

void kvs_free(void* ptr) {
	//return freeFromMemPool(&kv_memPool, ptr);
	return free(ptr);
}

void createChar(CharP* p, uint len)
{
	if (p == NULL)
		return;
	p->length = len;
	p->buffer = (char*)kvs_malloc(len);
}

void destroyChar(CharP* p)
{
	if (p == NULL
		|| p->buffer == NULL)
		return;
	kvs_free(p->buffer);
	p->buffer = NULL;
	p->length = 0;
}

int copyChar(CharP* des, CharP* src)
{
	if (des == NULL
		|| src == NULL)
	{
		return 0;
	}

	destroyChar(des);
	createChar(des, src->length);
	if (des->buffer == NULL)
		return -1;

	memcpy(des->buffer, src->buffer, src->length);
	return 0;
}

int isSameChar(CharP* a, CharP* b)
{
	if (a == NULL
		|| b == NULL
		|| a->length != b->length)
	{
		return -1;
	}
	return memcmp(a->buffer, b->buffer, a->length);
}

double getTimesMs()
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1000000.0;
}
