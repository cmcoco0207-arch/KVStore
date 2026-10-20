#include "../include/kvSkiplist.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static int compare(CharP* a, CharP* b) {
	if (a->length < b->length) return -1;
	if (a->length > b->length) return 1;
	return memcmp(a->buffer, b->buffer, a->length);
}

static int randomLevel() {
	int level = 1;
	while ((rand() & 0xFFFF) < (0.25 * 0xFFFF)) level++;
	return (level < SL_MAX_LEVEL) ? level : SL_MAX_LEVEL;
}

static SKNode* createNode(int level, CharP* k, CharP* v) {
	SKNode* n = (SKNode*)kvs_malloc(sizeof(SKNode) + level * sizeof(SKNode*));
	if (!n) return NULL;
	memset(n, 0, sizeof(SKNode) + level * sizeof(SKNode*));
	if (k) {
		copyChar(&n->key, k);
	}
	else {
		n->key.buffer = NULL;
		n->key.length = 0;
	}

	if (v) {
		copyChar(&n->value, v);
	}
	else {
		n->value.buffer = NULL; n->value.length = 0;
	}
	return n;
}

static void freeNode(SKNode* n) {
	if (n) {
		destroyChar(&n->key);
		destroyChar(&n->value);
		kvs_free(n);
	}
}

int skipListCreate(SkipList* sl) {
	sl->level = 1;
	sl->count = 0;

	sl->header = createNode(SL_MAX_LEVEL, NULL, NULL);
	for (int i = 0; i < SL_MAX_LEVEL; i++) {
		sl->header->forward[i] = NULL;
	}
	return eNoError;
}

int skipListSet(SkipList* sl, CharP* key, CharP* value) {
	SKNode* update[SL_MAX_LEVEL] = {};
	SKNode* curr = sl->header;

	for (int i = sl->level - 1; i >= 0; i--) {
		while (curr->forward[i] && compare(&curr->forward[i]->key, key) < 0)
			curr = curr->forward[i];
		update[i] = curr;
	}
	curr = curr->forward[0];

	if (curr && compare(&curr->key, key) == 0) {
		return skipListMod(sl, key, value);
	}

	int lvl = randomLevel();
	if (lvl > sl->level) {
		for (int i = sl->level; i < lvl; i++) update[i] = sl->header;
		sl->level = lvl;
	}

	SKNode* newNode = createNode(lvl, key, value);
	for (int i = 0; i < lvl; i++) {
		newNode->forward[i] = update[i]->forward[i];
		update[i]->forward[i] = newNode;
	}
	sl->count++;
	return eNoError;
}

CharP* skipListGet(SkipList* sl, CharP* key) {
	SKNode* curr = sl->header;
	for (int i = sl->level - 1; i >= 0; i--) {
		while (curr->forward[i] && compare(&curr->forward[i]->key, key) < 0)
			curr = curr->forward[i];
	}
	curr = curr->forward[0];
	if (curr && compare(&curr->key, key) == 0) return &curr->value;
	return NULL;
}

int skipListMod(SkipList* sl, CharP* key, CharP* value) {
	SKNode* curr = sl->header;
	for (int i = sl->level - 1; i >= 0; i--) {
		while (curr->forward[i] && compare(&curr->forward[i]->key, key) < 0)
			curr = curr->forward[i];
	}
	curr = curr->forward[0];
	if (curr && compare(&curr->key, key) == 0) {
		char* new_v = (char*)kvs_malloc(value->length);
		if (!new_v) return -1;
		curr->value.buffer = new_v;
		memcpy(curr->value.buffer, value->buffer, value->length);
		curr->value.length = value->length;
		return eNoError;
	}
	return eNotExist;
}

int skipListDel(SkipList* sl, CharP* key) {
	SKNode* update[SL_MAX_LEVEL] = {};
	SKNode* curr = sl->header;
	for (int i = sl->level - 1; i >= 0; i--) {
		while (curr->forward[i] && compare(&curr->forward[i]->key, key) < 0)
			curr = curr->forward[i];
		update[i] = curr;
	}
	curr = curr->forward[0];
	if (curr && compare(&curr->key, key) == 0) {
		for (int i = 0; i < sl->level; i++) {
			if (update[i]->forward[i] != curr) break;
			update[i]->forward[i] = curr->forward[i];
		}
		freeNode(curr);
		while (sl->level > 1 && sl->header->forward[sl->level - 1] == NULL)
			sl->level--;
		sl->count--;
		return eNoError;
	}
	return eNotExist;
}

int skipListExist(SkipList* sl, CharP* key) {
	return skipListGet(sl, key) != NULL ? eNoError : eNotExist;
}

int skipListCount(SkipList* sl) {
	return sl->count;
}

void skipListTraverse(SkipList* sl, void(*pFun)(CharP*, CharP*)) {
	SKNode* curr = sl->header->forward[0];
	while (curr) {
		pFun(&curr->key, &curr->value);
		curr = curr->forward[0];
	}
}

void skipListDestory(SkipList* sl) {
	SKNode* curr = sl->header->forward[0], * next;
	while (curr) {
		next = curr->forward[0];
		freeNode(curr);
		curr = next;
	}
	kvs_free(sl->header); // �ͷ��ڱ�
}
