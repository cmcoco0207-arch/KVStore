#pragma once

#include "base.h"
#include "tree.h"

typedef struct RBTreeNode
{
	CharP key;
	CharP value;

	RB_ENTRY(RBTreeNode) entry;
}RBTreeNode;

RB_HEAD(RBTree, RBTreeNode);
RB_PROTOTYPE(RBTree, RBTreeNode, entry, nodeCmp);

typedef struct RBTree RBTree;

void rbTreeCreate(RBTree* inst);
void rbTreeDestory(RBTree* inst);
int rbTreeSet(RBTree* inst, CharP* key, CharP* value);
CharP* rbTreeGet(RBTree* inst, CharP* key);
int rbTreeDel(RBTree* inst, CharP* key);
int rbTreeMod(RBTree* inst, CharP* key, CharP* value);
int rbTreeExist(RBTree* inst, CharP* key);
int rbTreeSize(RBTree* inst);
void rbTreeTraverse(RBTree*, void(*pFun)(CharP*, CharP*));

