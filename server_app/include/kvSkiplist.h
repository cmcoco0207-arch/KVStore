#pragma once
#include "base.h"

#define SL_MAX_LEVEL 16
#define SL_P 0.25

typedef struct SKNode {
	CharP key;
	CharP value;
	struct SKNode* forward[];
} SKNode;

typedef struct {
	int level;              
	int count;              
	SKNode* header;          
} SkipList;


int skipListCreate(SkipList* sl);
void skipListDestory(SkipList* sl);
int skipListSet(SkipList* sl, CharP* key, CharP* value);
CharP* skipListGet(SkipList* sl, CharP* key);
int skipListMod(SkipList* sl, CharP* key, CharP* value);
int skipListDel(SkipList* sl, CharP* key);
int skipListExist(SkipList* sl, CharP* key);
int skipListCount(SkipList* sl);
void skipListTraverse(SkipList* sl, void(*pFun)(CharP*, CharP*));
