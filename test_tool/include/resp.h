#pragma once
#include <stddef.h>

typedef enum {
  eInvaild = 0,
  eBulkString = 36, //$
  eArr = 42,        //*
  eString = 43,     //+
  eError = 45,      //-
  eIntegers = 58    //:
} RespDataType;

typedef struct
{
  size_t dataLen;
  char *data;
} BulkStringData;

typedef struct
{
  size_t dataLen;
  char *data;
} StringData;

typedef struct
{
  BulkStringData errType;
  BulkStringData errInfor;
} ErrorData;

typedef struct
{
  int value;
} IntegersData;

struct Resp;

typedef struct
{
  size_t count;
  struct Resp *contents;
} ArrayData;

typedef struct Resp {
  RespDataType type;
  union {
    StringData strData;
    ErrorData errData;
    IntegersData intData;
    BulkStringData binStrData;
    ArrayData arrData;
  } data;
} Resp;

typedef void *(*MallocCB)(size_t);
typedef void (*FreeCB)(void *);

void setMallocOpr(MallocCB malloccCB, FreeCB freeCB);

int analysisResp(char *msg, size_t msgLen, Resp *resp, size_t *usedLen);
int serializeResp(Resp *resp, char **msg, size_t *msgLen);

// 0:analysisResp 1:serializeResp
void freeResp(Resp *resp, int mode);

// 用 C 字符串/整数构造回复 Resp，动态字段一律堆分配（与 freeResp(,1) 配对释放）
void respSetString(Resp *resp, const char *str);
void respSetError(Resp *resp, const char *errType, const char *errInfor);
void respSetInteger(Resp *resp, int value);
void respSetBulk(Resp *resp, const char *data, size_t len);
