#include "../include/kvHash.h"
#include "base.h"

int hashCreate(HashTable *hash) {
  if (!hash)
    return eOprError;
  hash->root = NULL;
  return eNoError;
}

void hashDestory(HashTable *hash) {
  HashNode *s = NULL, *tmp = NULL;
  HASH_ITER(hh, hash->root, s, tmp) {
    HASH_DEL(hash->root, s);
    destroyChar(&s->key);
    destroyChar(&s->value);
    kvs_free(s);
  }
  hash->root = NULL;
}

int hashSet(HashTable *hash, CharP *key, CharP *value) {
  HashNode *s = NULL;
  HASH_FIND(hh, hash->root, key->buffer, key->length, s);

  if (s == NULL) {

    s = (HashNode *)kvs_malloc(sizeof(HashNode));
    if (!s)
      return eOprError;
    memset(s, 0, sizeof(HashNode));
    if (copyChar(&s->key, key) != 0 || copyChar(&s->value, value) != 0) {
      return eOprError;
    }

    HASH_ADD_KEYPTR(hh, hash->root, s->key.buffer, s->key.length, s);
    return 0;
  } else {
    return hashMod(hash, key, value);
  }
}

CharP *hashGet(HashTable *hash, CharP *key) {
  HashNode *s = NULL;
  HASH_FIND(hh, hash->root, key->buffer, key->length, s);
  return s ? &(s->value) : NULL;
}

int hashMod(HashTable *hash, CharP *key, CharP *value) {
  HashNode *s = NULL;
  HASH_FIND(hh, hash->root, key->buffer, key->length, s);
  if (s != NULL) {

    if (copyChar(&s->value, value) != 0) {
      return eOprError;
    }
    return eNoError;
  }
  return eNotExist;
}

int hashDel(HashTable *hash, CharP *key) {
  HashNode *s = NULL;
  HASH_FIND(hh, hash->root, key->buffer, key->length, s);
  if (s != NULL) {
    HASH_DEL(hash->root, s);
    destroyChar(&s->key);
    destroyChar(&s->value);
    kvs_free(s);
    return 0;
  }
  return -1;
}

int hashExist(HashTable *hash, CharP *key) {
  HashNode *s = NULL;
  HASH_FIND(hh, hash->root, key->buffer, key->length, s);
  if (s != NULL) {
    return eNoError;
  }

  return eNotExist;
}

int hashCount(HashTable *hash) {
  if (!hash || !hash->root)
    return 0;
  return HASH_COUNT(hash->root);
}

void hashTraverse(HashTable *hash, void (*pFun)(CharP *, CharP *)) {
  HashNode *s = NULL, *tmp = NULL;
  HASH_ITER(hh, hash->root, s, tmp) { pFun(&(s->key), &(s->value)); }
}
