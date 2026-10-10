#include "../include/resp.h"
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#define NPOS ((size_t)-1)

MallocCB g_mallocCB = malloc;
FreeCB g_freeCB = free;

static void *_malloc(size_t size) { return g_mallocCB(size); }
static void _free(void *p) { g_freeCB(p); }
static size_t findCRLF(char *msg, size_t msgLen) {
  if (msg == NULL)
    return NPOS;

  for (size_t i = 0; i < msgLen; i++) {
    if (msg[i] == '\r' && (i + 1) < msgLen && msg[i + 1] == '\n')
      return i;
  }

  return NPOS;
}

static size_t findSpace(char *msg, size_t msgLen) {
  if (msg == NULL)
    return NPOS;

  for (size_t i = 0; i < msgLen; i++) {
    if (msg[i] == ' ')
      return i;
  }

  return NPOS;
}

static char *intToChar(size_t value) {
  int len = snprintf(NULL, 0, "%zu", value);
  if (len < 0)
    return NULL;
  char *str = (char *)_malloc((size_t)len + 1);
  snprintf(str, len + 1, "%zu", value);
  return str;
}

static int encodeEString(StringData *data, char **msg, size_t *msgLen,
                         size_t *usedLen) {
  size_t pos = findCRLF(*msg, *msgLen);
  if (pos == NPOS)
    return -1;
  data->data = *msg;
  data->dataLen = pos;
  *msg += pos + 2;
  *msgLen -= pos + 2;
  *usedLen += pos + 2;
  return 0;
}
static int decodeEString(StringData *data, char **msg, size_t *msgLen) {
  *msgLen = data->dataLen + 3;
  char *buffer = (char *)_malloc(*msgLen);
  memset(buffer, 0, *msgLen);
  *msg = buffer;

  *buffer = eString;
  buffer++;
  memcpy(buffer, data->data, data->dataLen);
  buffer += data->dataLen;
  *buffer = '\r';
  buffer++;
  *buffer = '\n';
  return 0;
}

static int encodeBulkString(BulkStringData *data, char **msg, size_t *msgLen,
                            size_t *usedLen) {
  size_t pos = findCRLF(*msg, *msgLen);
  if (pos == NPOS)
    return -1;
  data->dataLen = atoi(*msg);
  *msg += pos + 2;
  *msgLen -= pos + 2;
  if (data->dataLen == NPOS) {
    *usedLen += pos + 2;
    return 0;
  }

  if (data->dataLen + 2 > *msgLen) {
    return -1;
  }

  data->data = *msg;
  *msg += data->dataLen;
  *msgLen -= data->dataLen;
  if (*msgLen < 2)
    return -1;

  if ((*msg)[0] != '\r' || (*msg)[1] != '\n') {
    return -1;
  }
  *msgLen -= 2;
  *msg += 2;
  *usedLen += pos + data->dataLen + 4;
  return 0;
}
static int decodeBulkString(BulkStringData *data, char **msg, size_t *msgLen) {
  char *sizeStr = intToChar(data->dataLen);
  size_t sizeStrLen = strlen(sizeStr);

  if (data->dataLen == NPOS) {
    *msgLen = sizeStrLen + 3;
    char *buffer = (char *)_malloc(*msgLen);
    memset(buffer, 0, *msgLen);
    *msg = buffer;
    *buffer = eBulkString;
    buffer++;
    memcpy(buffer, sizeStr, sizeStrLen);
    _free(sizeStr);
    buffer += sizeStrLen;
    *buffer = '\r';
    buffer++;
    *buffer = '\n';
  } else {
    *msgLen = data->dataLen + 5 + sizeStrLen;
    char *buffer = (char *)_malloc(*msgLen);
    memset(buffer, 0, *msgLen);
    *msg = buffer;

    *buffer = eBulkString;
    buffer++;
    memcpy(buffer, sizeStr, sizeStrLen);
    _free(sizeStr);
    buffer += sizeStrLen;
    *buffer = '\r';
    buffer++;
    *buffer = '\n';
    buffer++;

    memcpy(buffer, data->data, data->dataLen);
    buffer += data->dataLen;
    *buffer = '\r';
    buffer++;
    *buffer = '\n';
  }

  return 0;
}

static int encodeIntegers(IntegersData *data, char **msg, size_t *msgLen,
                          size_t *usedLen) {
  size_t pos = findCRLF(*msg, *msgLen);
  if (pos == NPOS)
    return -1;
  data->value = atoi(*msg);
  *msg += pos + 2;
  *msgLen -= pos + 2;
  *usedLen += pos + 2;

  return 0;
}

static int decodeIntegers(IntegersData *data, char **msg, size_t *msgLen) {
  char *sizeStr = intToChar(data->value);
  size_t sizeStrLen = strlen(sizeStr);
  *msgLen = sizeStrLen + 3;
  char *buffer = (char *)_malloc(*msgLen);
  memset(buffer, 0, *msgLen);
  *msg = buffer;

  *buffer = eIntegers;
  buffer++;
  memcpy(buffer, sizeStr, sizeStrLen);
  _free(sizeStr);
  buffer += sizeStrLen;

  *buffer = '\r';
  buffer++;
  *buffer = '\n';
  return 0;
}

static int encodeError(ErrorData *data, char **msg, size_t *msgLen,
                       size_t *usedLen) {
  size_t pos = findSpace(*msg, *msgLen);
  if (pos == NPOS)
    return -1;

  data->errType.data = *msg;
  data->errType.dataLen = pos;

  *msg += pos + 1;
  *msgLen -= pos + 1;
  *usedLen += pos + 1;

  pos = findCRLF(*msg, *msgLen);
  if (pos == NPOS) {
    *msgLen += pos + 1;
    *usedLen -= pos + 1;
    return -1;
  }

  data->errInfor.data = *msg;
  data->errInfor.dataLen = pos;

  *msg += pos + 2;
  *msgLen -= pos + 2;
  *usedLen += pos + 2;

  return 0;
}

static int decodeError(ErrorData *data, char **msg, size_t *msgLen) {
  *msgLen = data->errType.dataLen + data->errInfor.dataLen + 4;
  char *buffer = (char *)_malloc(*msgLen);
  memset(buffer, 0, *msgLen);
  *msg = buffer;

  *buffer = eError;
  buffer++;

  memcpy(buffer, data->errType.data, data->errType.dataLen);
  buffer += data->errType.dataLen;

  *buffer = ' ';
  buffer++;

  memcpy(buffer, data->errInfor.data, data->errInfor.dataLen);
  buffer += data->errInfor.dataLen;

  *buffer = '\r';
  buffer++;
  *buffer = '\n';

  return 0;
}

static int encodeArray(ArrayData *data, char **msg, size_t *msgLen,
                       size_t *usedLen) {
  size_t pos = findCRLF(*msg, *msgLen);
  if (pos == NPOS)
    return -1;
  int elemCount = atoi(*msg);
  *msg += pos + 2;
  *msgLen -= pos + 2;
  *usedLen += pos + 2;

  if (elemCount < 0) {
    data->count = 0;
    data->contents = NULL;
    return 0;
  }

  data->count = elemCount;
  data->contents = _malloc(sizeof(Resp) * elemCount);
  int res = 0;
  for (int i = 0; i < elemCount; i++) {
    if (*msgLen <= sizeof(uint8_t)) {
      res = -1;
      break;
    }

    Resp *arrResp = data->contents + i;
    arrResp->type = *(uint8_t *)*msg;
    *msg += sizeof(uint8_t);
    *usedLen += sizeof(uint8_t);
    *msgLen -= sizeof(uint8_t);

    switch (arrResp->type) {
    case eString:
      res = encodeEString(&arrResp->data.strData, msg, msgLen, usedLen);
      break;
    case eBulkString:
      res = encodeBulkString(&arrResp->data.binStrData, msg, msgLen, usedLen);
      break;
    case eIntegers:
      res = encodeIntegers(&arrResp->data.intData, msg, msgLen, usedLen);
      break;
    case eError:
      res = encodeError(&arrResp->data.errData, msg, msgLen, usedLen);
      break;
    case eArr:
      res = encodeArray(&arrResp->data.arrData, msg, msgLen, usedLen);
      break;
    default:
      res = -1;
      break;
    }
    if (res < 0)
      break;
  }
  if (res < 0) {
    _free(data->contents);
    memset(data, 0, sizeof(ArrayData));
    return res;
  }
  return 0;
}

static int decodeArray(ArrayData *data, char **msg, size_t *msgLen) {
  char *arraySizeStr = intToChar(data->count);
  size_t sizeStrLen = strlen(arraySizeStr);

  size_t arrayHeaderLen = sizeStrLen + 3;

  char *arrayBuffer = (char *)_malloc(arrayHeaderLen);
  memset(arrayBuffer, 0, arrayHeaderLen);

  char *p = arrayBuffer;
  *p = eArr;
  p++;

  memcpy(p, arraySizeStr, sizeStrLen);
  _free(arraySizeStr);
  p += sizeStrLen;
  *p = '\r';
  p++;
  *p = '\n';

  size_t exitLen = arrayHeaderLen;
  for (size_t i = 0; i < data->count; i++) {
    Resp *resp = data->contents + i;
    char *dataBuffer = NULL;
    size_t bufferLen = 0;
    int res = 0;
    switch (resp->type) {
    case eString:
      res = decodeEString(&resp->data.strData, &dataBuffer, &bufferLen);
      break;
    case eBulkString:
      res = decodeBulkString(&resp->data.binStrData, &dataBuffer, &bufferLen);
      break;
    case eArr:
      res = decodeArray(&resp->data.arrData, &dataBuffer, &bufferLen);
      break;
    case eIntegers:
      res = decodeIntegers(&resp->data.intData, &dataBuffer, &bufferLen);
      break;
    case eError:
      res = decodeError(&resp->data.errData, &dataBuffer, &bufferLen);
      break;
    default: {
      _free(arrayBuffer);
      return -1;
    } break;
    }
    if (res != 0)
      return -1;

    char *tempBuffer = (char *)_malloc(exitLen + bufferLen);
    memset(tempBuffer, 0, exitLen + bufferLen);

    memcpy(tempBuffer, arrayBuffer, exitLen);
    _free(arrayBuffer);
    memcpy(tempBuffer + exitLen, dataBuffer, bufferLen);
    _free(dataBuffer);
    arrayBuffer = tempBuffer;
    exitLen += bufferLen;
  }
  *msg = arrayBuffer;
  *msgLen = exitLen;
  return 0;
}
void setMallocOpr(MallocCB mallocCB, FreeCB freeCB) {
  g_mallocCB = mallocCB;
  g_freeCB = freeCB;
}

static char *dupBuffer(const char *src, size_t len) {
  char *buffer = (char *)_malloc(len);
  memcpy(buffer, src, len);
  return buffer;
}

void respSetString(Resp *resp, const char *str) {
  size_t len = strlen(str);
  resp->type = eString;
  resp->data.strData.data = dupBuffer(str, len);
  resp->data.strData.dataLen = len;
}

void respSetError(Resp *resp, const char *errType, const char *errInfor) {
  size_t typeLen = strlen(errType);
  size_t inforLen = strlen(errInfor);
  resp->type = eError;
  resp->data.errData.errType.data = dupBuffer(errType, typeLen);
  resp->data.errData.errType.dataLen = typeLen;
  resp->data.errData.errInfor.data = dupBuffer(errInfor, inforLen);
  resp->data.errData.errInfor.dataLen = inforLen;
}

void respSetInteger(Resp *resp, int value) {
  resp->type = eIntegers;
  resp->data.intData.value = value;
}

void respSetBulk(Resp *resp, const char *data, size_t len) {
  resp->type = eBulkString;
  resp->data.binStrData.data = dupBuffer(data, len);
  resp->data.binStrData.dataLen = len;
}

int analysisResp(char *msg, size_t msgLen, Resp *resp, size_t *usedLen) {
  if (msg == NULL || msgLen == 0 || resp == NULL || usedLen == NULL) {
    return -1;
  }

  size_t uLen = *usedLen;

  resp->type = *(uint8_t *)msg;
  msg += sizeof(uint8_t);
  uLen += sizeof(uint8_t);
  msgLen -= sizeof(uint8_t);

  int ret = 0;
  switch (resp->type) {
  case eString:
    ret = encodeEString(&resp->data.strData, &msg, &msgLen, &uLen);
    break;
  case eBulkString:
    ret = encodeBulkString(&resp->data.binStrData, &msg, &msgLen, &uLen);
    break;
  case eArr:
    ret = encodeArray(&resp->data.arrData, &msg, &msgLen, &uLen);
    break;
  case eIntegers:
    ret = encodeIntegers(&resp->data.intData, &msg, &msgLen, &uLen);
    break;
  case eError:
    ret = encodeError(&resp->data.errData, &msg, &msgLen, &uLen);
    break;
  default:
    return -2;
    break;
  }
  if (ret == 0)
    *usedLen = uLen;
  return ret;
}

int serializeResp(Resp *resp, char **msg, size_t *msgLen) {
  if (resp == NULL || msg == NULL || msgLen == NULL)
    return -1;

  switch (resp->type) {
  case eString:
    return decodeEString(&resp->data.strData, msg, msgLen);
    break;
  case eBulkString:
    return decodeBulkString(&resp->data.binStrData, msg, msgLen);
    break;
  case eArr:
    return decodeArray(&resp->data.arrData, msg, msgLen);
    break;
  case eIntegers:
    return decodeIntegers(&resp->data.intData, msg, msgLen);
    break;
  case eError:
    return decodeError(&resp->data.errData, msg, msgLen);
    break;
  default:
    return -1;
    break;
  }
}

static void freeBulkString(BulkStringData *data) {
  if (data->data != NULL)
    _free(data->data);
  data->data = NULL;
  data->dataLen = 0;
}

static void freeEString(StringData *data) {
  _free(data->data);
  data->data = NULL;
  data->dataLen = 0;
}

static void freeError(ErrorData *data) {
  freeBulkString(&data->errType);
  freeBulkString(&data->errInfor);
}

static void freeArray(ArrayData *data) {
  for (size_t i = 0; i < data->count; i++) {
    Resp *resp = data->contents + i;
    switch (resp->type) {
    case eString:
      freeEString(&resp->data.strData);
      break;
    case eBulkString:
      freeBulkString(&resp->data.binStrData);
      break;
    case eArr:
      freeArray(&resp->data.arrData);
      break;
    case eIntegers:
      break;
    case eError:
      freeError(&resp->data.errData);
      break;
    default:
      break;
    }
  }
  _free(data->contents);
  data->contents = NULL;
  data->count = 0;
}

void freeResp(Resp *resp, int mode) {
  if (resp == NULL)
    return;

  if (mode == 0) {
    if (resp->type == eArr) {
      _free(resp->data.arrData.contents);
      resp->data.arrData.contents = NULL;
      resp->data.arrData.count = 0;
    }
  } else if (mode == 1) {
    switch (resp->type) {
    case eString:
      freeEString(&resp->data.strData);
      break;
    case eBulkString:
      freeBulkString(&resp->data.binStrData);
      break;
    case eArr:
      freeArray(&resp->data.arrData);
      break;
    case eIntegers:
      break;
    case eError:
      freeError(&resp->data.errData);
      break;
    default:
      return;
      break;
    }
  }
  resp->type = eInvaild;
}
