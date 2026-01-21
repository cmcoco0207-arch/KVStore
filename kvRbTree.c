#include "kvRbTree.h"

static int nodeCmp(RBTreeNode* a, RBTreeNode* b)
{
	if (a->key.length < b->key.length)
		return -1;
	if (a->key.length > b->key.length)
		return 1;
	return memcmp(a->key.buffer, b->key.buffer, a->key.length);
}

RB_GENERATE(RBTree, RBTreeNode, entry, nodeCmp);

static void freeRBNode(RBTreeNode* node)
{
	if (node != NULL)
	{
		destroyChar(&node->key);
		destroyChar(&node->value);
		kvs_free(node);
	}
}

void rbTreeCreate(RBTree* inst)
{
	RB_INIT(inst);
}

void rbTreeDestory(RBTree* inst)
{
	RBTreeNode* obj = NULL, * next = NULL;
	for (obj = RB_MIN(RBTree, inst); obj != NULL; obj = next) {
		next = RB_NEXT(RBTree, inst, obj);
		RB_REMOVE(RBTree, inst, obj);
		freeRBNode(obj);
	}
}

int rbTreeSet(RBTree* inst, CharP* key, CharP* value)
{
	RBTreeNode temp = {};
	temp.key = *key;
	RBTreeNode* res = RB_FIND(RBTree, inst, &temp);

	if (res) {
		return rbTreeMod(inst, key, value);
	}
	else {
		RBTreeNode* newNode = (RBTreeNode*)kvs_malloc(sizeof(RBTreeNode));
		if (newNode == NULL)
			return eOprError;
		memset(newNode, 0, sizeof(RBTreeNode));
		copyChar(&newNode->key, key);
		copyChar(&newNode->value, value);
		int size = rbTreeSize(inst);
		RB_INSERT(RBTree, inst, newNode);
		return 0;
	}
}

CharP* rbTreeGet(RBTree* inst, CharP* key)
{
	RBTreeNode temp = {};
	temp.key = *key;
	RBTreeNode* res = RB_FIND(RBTree, inst, &temp);
	return res ? &(res->value) : NULL;
}

int rbTreeDel(RBTree* inst, CharP* key)
{
	RBTreeNode temp;
	temp.key = *key;
	RBTreeNode* res = RB_FIND(RBTree, inst, &temp);
	if (res) {
		RB_REMOVE(RBTree, inst, res);
		freeRBNode(res);
		return 0;
	}
	return -1;
}

int rbTreeMod(RBTree* inst, CharP* key, CharP* value)
{
	RBTreeNode temp = {};
	temp.key = *key;
	RBTreeNode* res = RB_FIND(RBTree, inst, &temp);
	if (res != NULL) {

		if (copyChar(&res->value, value) != 0)
			return eOprError;
		return eNoError;
	}
	return eNotExist;
}

int rbTreeExist(RBTree* inst, CharP* key)
{
	RBTreeNode temp = {};
	temp.key = *key;
	if (RB_FIND(RBTree, inst, &temp) != NULL)
	{
		return eNoError;
	}
	return eNotExist;
}

int rbTreeSize(RBTree* inst)
{
	int count = 0;
	RBTreeNode* var = NULL;
	RB_FOREACH(var, RBTree, inst) {
		count++;
	}
	return count;
}

void rbTreeTraverse(RBTree* inst, void(*pFun)(CharP*, CharP*))
{
	RBTreeNode* var;
	RB_FOREACH(var, RBTree, inst) {
		pFun(&(var->key), &(var->value));
	}
}

