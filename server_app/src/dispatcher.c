#include "../include/dispatcher.h"
#include "../include/RBMap.h"
#include "../common/kvlog.h"
// #include "defer.h"
#include <limits.h>
#include <strings.h>

RBMap g_fdMsgCacheMap;

EventInputCB g_cb = NULL;

// 半包缓存按容量翻倍，只在扩容时搬迁历史数据，避免大请求每次收包都全量复制。
static int appendCacheMessage(MapNode *node, const CharP *msg) {
  if (node == NULL || msg == NULL
      || msg->length > (size_t)-1 - node->value.length) {
    return -1;
  }

  size_t required = node->value.length + msg->length;
  if (required > node->capacity) {
    size_t newCapacity = node->capacity == 0 ? 4096 : node->capacity;
    while (newCapacity < required) {
      if (newCapacity > (size_t)-1 / 2) {
        newCapacity = required;
        break;
      }
      newCapacity *= 2;
    }

    char *newBuffer = (char *)kvs_malloc(newCapacity);
    if (newBuffer == NULL)
      return -1;

    if (node->value.length != 0) {
      memcpy(newBuffer, node->value.buffer, node->value.length);
    }
    kvs_free(node->value.buffer);
    node->value.buffer = newBuffer;
    node->capacity = newCapacity;
  }

  memcpy(node->value.buffer + node->value.length,
         msg->buffer, msg->length);
  node->value.length = required;
  return 0;
}

// 只借用字符串字节；长度和指针按实际 RESP 类型读取。
static CharP commandArgument(const Resp *arg) {
  if (arg->type == eBulkString)
    return (CharP){.buffer = arg->data.binStrData.data, .length = arg->data.binStrData.dataLen};
  return (CharP){.buffer = arg->data.strData.data, .length = arg->data.strData.dataLen};
}

int respToCMD(Resp *resp, ProtocolCMD *cmd) {
  if (resp == NULL || cmd == NULL || resp->type != eArr)
    return -1;

  size_t count = resp->data.arrData.count;
  const Resp *args = resp->data.arrData.contents;
  if (!count || !args)
    return eFormatError;
  for (size_t i = 0; i < count; ++i) {
    if (args[i].type != eBulkString && args[i].type != eString)
      return eFormatError;
  }

  CharP verb = commandArgument(&args[0]);
  cmd->type = eNone;
  for (size_t i = 0; i < sizeof(CmdStrList) / sizeof(CmdStrList[0]); ++i) {
    const char *name = CmdStrList[i]._commandStr;
    size_t len = strlen(name);
    if (verb.buffer && verb.length >= len && strncasecmp(verb.buffer, name, len) == 0) {
      cmd->type = CmdStrList[i]._type;
      break;
    }
  }

  size_t expected;
  switch (cmd->type) {
  case eCmdSet:
  case eCmdPSync:
  case eCmdReplicaOf:
    expected = 3;
    break;
  case eCmdGet:
  case eCmdDel:
  case eCmdExist:
  case eCmdSyncHandshake:
  case eCmdSyncReplyHandshake:
  case eCmdSyncStream:
    expected = 2;
    break;
  case eNone:
    return -2;
  default:
    return 0;
  }
  if (count != expected)
    return eFormatError;

  CharP key = commandArgument(&args[1]);
  if (key.length > INT_MAX)
    return eFormatError;
  cmd->key = key.buffer;
  cmd->keyLen = (int)key.length;
  if (count == 3) {
    CharP value = commandArgument(&args[2]);
    if (value.length > INT_MAX)
      return eFormatError;
    cmd->value = value.buffer;
    cmd->valueLen = (int)value.length;
  }
  return 0;
}

static int appendReply(CharP *batch, size_t *capacity, CharP *reply) {
  if (reply->length > (size_t)INT_MAX - batch->length)
    return eOprError;

  if (batch->buffer == NULL) {
    // 第一条回复直接作为整批的缓冲区。
    *batch = *reply;
    *capacity = batch->length;
    *reply = (CharP){0};
    return eNoError;
  }

  size_t required = batch->length + reply->length;
  if (required > *capacity) {
    size_t newCapacity = *capacity > INT_MAX / 2 ? INT_MAX : *capacity * 2;
    if (newCapacity < required)
      newCapacity = required;
    char *buffer = kvs_malloc(newCapacity);
    if (buffer == NULL)
      return eOprError;
    memcpy(buffer, batch->buffer, batch->length);
    kvs_free(batch->buffer);
    batch->buffer = buffer;
    *capacity = newCapacity;
  }
  memcpy(batch->buffer + batch->length, reply->buffer, reply->length);
  batch->length = required;
  return eNoError;
}

int msgInputCB(int key, CharP *msg, char **response, int *replyLen) {
  *response = NULL;
  *replyLen = 0;
  if (g_cb == NULL) {
    return eFormatError;
  }

  if (msg->length == 0) {
    mapDel(&g_fdMsgCacheMap, key);
    return eFormatError;
  }

  // 获取缓存中的数据
  MapNode *cacheNode = mapGetNode(&g_fdMsgCacheMap, key);
  if (appendCacheMessage(cacheNode, msg) != 0)
    return eOprError;

  CharP *cacheMsg = &cacheNode->value;
  size_t dataLen = cacheMsg->length;
  char *dataBuffer = cacheMsg->buffer;

  size_t used = 0;
  CharP replyMsg = {};
  size_t replyCapacity = 0;
  while (1) {
    Resp resp = {};
    size_t offset = used;
    int res = analysisResp(dataBuffer + offset, dataLen - offset, &resp, &used);
    if (res != eNoError) {
      if (res == -2) { // buffer不合法
        LOG_ERROR("invalid RESP fd=%d offset=%zu buffered_bytes=%zu first_byte=0x%02x dropping=%zu",
                  key, offset, dataLen, (unsigned char)dataBuffer[offset],
                  dataLen - offset);
        used = dataLen;
      }
      break;
    }

    ProtocolCMD cmd = {};
    Resp replyResp = {};

    if (respToCMD(&resp, &cmd) < 0) {
      // 协议级错误：无法解析成命令
      respSetError(&replyResp, "ERR", "unknown command");
    } else {
      // 业务执行 + 回复塑形全部交给 kvstore，dispatcher 只拿回 Resp
      cmd.fd = key;
      g_cb(&cmd, &replyResp);
    }
    freeResp(&resp, 0);
    if (replyResp.type == eInvaild) {
      continue;
    }

    CharP pChar = {};
    res = serializeResp(&replyResp, &pChar.buffer, &pChar.length);
    freeResp(&replyResp, 1);
    if (res == eNoError)
      res = appendReply(&replyMsg, &replyCapacity, &pChar);
    destroyChar(&pChar);
    if (res != eNoError) {
      LOG_ERROR("pipeline reply failed fd=%d input_offset=%zu", key, offset);
      destroyChar(&replyMsg);
      return eOprError;
    }
  }

  // 已消费的数据原地移除，保留容量供同一连接后续请求复用。
  if (dataLen >= used) {
    // 缓存未解析完的数据
    size_t surplusLen = dataLen - used;
    if (surplusLen != 0 && used != 0)
      memmove(dataBuffer, dataBuffer + used, surplusLen);
    cacheMsg->length = surplusLen;
  }

  *response = replyMsg.buffer;
  *replyLen = (int)replyMsg.length;
  return eNoError;
}

void registerEventInputCB(EventInputCB cb) { g_cb = cb; }

void createDispatcher() { mapCreate(&g_fdMsgCacheMap); }

void destroyDispatcher() { mapDestory(&g_fdMsgCacheMap); }
