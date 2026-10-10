#pragma once
#include "base.h"
#include "tree.h"

typedef struct MapNode
{
	int key;
	CharP value;
	size_t capacity;

	RB_ENTRY(MapNode) entry;
}MapNode;

RB_HEAD(RBMap, MapNode);
RB_PROTOTYPE(RBMap, MapNode, entry, nodeCmp);

typedef struct RBMap RBMap;

void mapCreate(RBMap* inst);
void mapDestory(RBMap* inst);
MapNode* mapGetNode(RBMap* inst, int key);
CharP* mapGetValue(RBMap* inst, int key);
void mapDel(RBMap* inst, int key);
