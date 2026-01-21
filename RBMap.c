#include "RBMap.h"

static int nodeCmp(MapNode* a, MapNode* b)
{
	return a->key < b->key;
}

RB_GENERATE(RBMap, MapNode, entry, nodeCmp);

void mapCreate(RBMap* inst)
{
	RB_INIT(inst);
}

void mapDestory(RBMap* inst)
{
	MapNode* obj = NULL, * next = NULL;
	for (obj = RB_MIN(RBTree, inst); obj != NULL; obj = next) {
		next = RB_NEXT(RBTree, inst, obj);
		RB_REMOVE(RBTree, inst, obj);
		destroyChar(&obj->value);
		kvs_free(obj);
	}
}

CharP* mapGetValue(RBMap* inst, int key)
{
	MapNode temp = {};
	temp.key = key;
	MapNode* res = RB_FIND(RBMap, inst, &temp);
	if (res == NULL)
	{
		res = (MapNode*)kvs_malloc(sizeof(MapNode));
		memset(res, 0, sizeof(MapNode));
		res->key = key;
		res->value.buffer = NULL;
		RB_INSERT(RBMap, inst, res);
	}
	return &res->value;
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
