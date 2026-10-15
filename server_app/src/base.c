#include "../include/base.h"
#include <time.h>
#include <string.h>
Configuration _config = {};
int _exitKV = 0;
MemPool kv_memPool = {};

#define JEMALLOC

void* kvs_malloc(size_t size) {

return malloc(size);

#ifdef JEMALLOC
	return malloc(size);
#endif // JEMALLOC
	return mallocFromMemPool(&kv_memPool, size);
}

void kvs_free(void* ptr) {
	return free(ptr);

#ifdef JEMALLOC
	return free(ptr);
#endif // JEMALLOC
	return freeFromMemPool(&kv_memPool, ptr);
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

void appendChar(CharP* des,const CharP* p)
{
	if (des == NULL
		|| p == NULL)
		return;

	size_t len = des->length + p->length;
	char* buffer = (char*)kvs_malloc(len);

	memcpy(buffer, des->buffer, des->length);
	memcpy(buffer + des->length, p->buffer, p->length);

	destroyChar(des);
	des->buffer = buffer;
	des->length = len;
}

double getTimesMs()
{
	struct timespec ts;
	clock_gettime(CLOCK_MONOTONIC, &ts);
	return (double)ts.tv_sec * 1000.0 + (double)ts.tv_nsec / 1000000.0;
}
