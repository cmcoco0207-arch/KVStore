#pragma once
#include "uthash.h"
#include "base.h"

typedef struct HashNode {
	CharP key;
	CharP value;
	UT_hash_handle hh;//强制要求hh
} HashNode;

typedef struct HashTable {
	HashNode* root;
} HashTable;

int hashCreate(HashTable* hash);
void hashDestory(HashTable* hash);
int hashSet(HashTable* hash, CharP* key, CharP* value);
CharP* hashGet(HashTable* hash, CharP* key);
int hashMod(HashTable* hash, CharP* key, CharP* value);
int hashDel(HashTable* hash, CharP* key);
int hashExist(HashTable* hash, CharP* key);
int hashCount(HashTable* hash);
void hashTraverse(HashTable* hash, void(*pFun)(CharP*, CharP*));

