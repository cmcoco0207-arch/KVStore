#include "../include/RBMap.h"

static int nodeCmp(MapNode* a, MapNode* b)
{
	return (a->key > b->key) - (a->key < b->key);
}

RB_GENERATE(RBMap, MapNode, entry, nodeCmp);

void mapCreate(RBMap* inst)
{
	RB_INIT(inst);
}

void mapDestory(RBMap* inst)
{
	MapNode* obj = NULL, * next = NULL;
	for (obj = RB_MIN(RBMap, inst); obj != NULL; obj = next) {
		next = RB_NEXT(RBMap, inst, obj);
		RB_REMOVE(RBMap, inst, obj);
		destroyChar(&obj->value);
		kvs_free(obj);
	}
}

MapNode* mapGetNode(RBMap* inst, int key)
{
	MapNode temp = {};
	temp.key = key;
	MapNode* res = RB_FIND(RBMap, inst, &temp);
	if (res == NULL)
	{
		res = (MapNode*)kvs_malloc(sizeof(MapNode));
		if (res == NULL)
			return NULL;
		memset(res, 0, sizeof(MapNode));
		res->key = key;
		res->value.buffer = NULL;
		RB_INSERT(RBMap, inst, res);
	}
	return res;
}

CharP* mapGetValue(RBMap* inst, int key)
{
	MapNode* node = mapGetNode(inst, key);
	return node == NULL ? NULL : &node->value;
}

void mapDel(RBMap* inst, int key)
{
	MapNode temp = {};
	temp.key = key;
	MapNode* res = RB_FIND(RBMap, inst, &temp);
	if (res) {
		RB_REMOVE(RBMap, inst, res);
		destroyChar(&res->value);
		kvs_free(res);
	}
}
