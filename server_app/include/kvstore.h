#pragma once

#include <stdio.h>
#include <string.h>
#include <stdlib.h>
#include <assert.h>
#include <stddef.h>
#include <arpa/inet.h>
#include "base.h"

#define NETWORK_REACTOR 	0
#define NETWORK_PROACTOR	1
#define NETWORK_NTYCO		2

#define NETWORK_SELECT		NETWORK_REACTOR



#define KVS_MAX_TOKENS		128

#define ENABLE_ARRAY		1
#define ENABLE_RBTREE		1
#define ENABLE_HASH			1


typedef int (*msg_handler)(int key, CharP* msg, char** response, int* replyLen);


extern int reactor_init(unsigned short port, msg_handler handler);
extern int reactor_run(void);
extern int reactor_watch_read_fd(int fd, int (*callback)(int));
//extern int proactor_start(unsigned short port, msg_handler handler);
//extern int ntyco_start(unsigned short port, msg_handler handler);


typedef struct kvs_array_item_s {
	CharP key;
	CharP value;
} kvs_array_item_t;

#define KVS_ARRAY_SIZE		1024

typedef struct kvs_array_s {
	kvs_array_item_t *table;
	int idx;
	int total;
} kvs_array_t;

int kvs_array_create(kvs_array_t *inst);
void kvs_array_destory(kvs_array_t *inst);

int kvs_array_set(kvs_array_t *inst, CharP*key, CharP*value);
CharP* kvs_array_get(kvs_array_t *inst, CharP*key);
int kvs_array_del(kvs_array_t *inst, CharP*key);
int kvs_array_mod(kvs_array_t *inst, CharP*key, CharP*value);
int kvs_array_exist(kvs_array_t *inst, CharP*key);






