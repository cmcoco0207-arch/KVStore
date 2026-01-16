#include "base.h"
Configuration _config = {};
int _exitKV = 0;
MemPool kv_memPool = {};

void* kvs_malloc(size_t size) {
	return mallocFromMemPool(&kv_memPool, size);
}

void kvs_free(void* ptr) {
	return freeFromMemPool(&kv_memPool, ptr);
}
