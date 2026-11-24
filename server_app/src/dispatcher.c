#include "../include/dispatcher.h"
#include "../include/RBMap.h"
#include "../common/kvlog.h"
// #include "defer.h"
#include <strings.h>

RBMap g_fdMsgCacheMap;

EventInputCB g_cb = NULL;

typedef struct {
  size_t size;
  CharP *args;
} RespArg;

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

int respToCMD(Resp *resp, ProtocolCMD *cmd) {
  if (resp == NULL || cmd == NULL || resp->type != eArr)
    return -1;

  RespArg arg = {};
  arg.size = resp->data.arrData.count;
  arg.args = (CharP *)kvs_malloc(sizeof(CharP) * arg.size);

  for (size_t i = 0; i < arg.size; i++) {
    Resp *tempObj = resp->data.arrData.contents + i;
    CharP *tempArg = arg.args + i;

    if (tempObj->type == eBulkString) {
      tempArg->buffer = tempObj->data.binStrData.data;
      tempArg->length = tempObj->data.binStrData.dataLen;
    } else if (tempObj->type == eString) {
      tempArg->buffer = tempObj->data.strData.data;
      tempArg->length = tempObj->data.strData.dataLen;
    } else {
      kvs_free(arg.args);
      arg.args = NULL;
      return eFormatError;
    }
  }

  // 解析命令：在命令表 cmdStr 中按命令名查找对应类型（忽略大小写）
  CharP *cmdType = arg.args;
  cmd->type = eNone;
  for (size_t i = 0; i < sizeof(CmdStrList) / sizeof(CmdStrList[0]); i++) {
    const char *name = CmdStrList[i]._commandStr;
    if (strncasecmp(cmdType->buffer, name, strlen(name)) == 0) {
      cmd->type = CmdStrList[i]._type;
      break;
    }
  }

  switch (cmd->type) {
  case eCmdSet:
    if (arg.size != 3) {
      kvs_free(arg.args);
      arg.args = NULL;
      return eFormatError;
    }
    cmd->key = (arg.args + 1)->buffer;
    cmd->keyLen = (arg.args + 1)->length;
    cmd->value = (arg.args + 2)->buffer;
    cmd->valueLen = (arg.args + 2)->length;
    break;
  case eCmdGet:
  case eCmdDel:
  case eCmdExist:
    if (arg.size != 2) {
      kvs_free(arg.args);
      arg.args = NULL;
      return eFormatError;
    }
    cmd->key = (arg.args + 1)->buffer;
    cmd->keyLen = (arg.args + 1)->length;
    break;
  case eCmdReplicaOf: {
    if (arg.size != 3) {
      kvs_free(arg.args);
      arg.args = NULL;
      return eFormatError;
    }

    // key 主机IP 主机端口
    cmd->key = (arg.args + 1)->buffer;
    cmd->keyLen = (arg.args + 1)->length;
    cmd->value = (arg.args + 2)->buffer;
    cmd->valueLen = (arg.args + 2)->length;

  } break;
  case eCmdSyncHandshake:{
    if (arg.size != 2) {
      kvs_free(arg.args);
      arg.args = NULL;
      return eFormatError;
    }
    // 工作端口
    cmd->key = (arg.args + 1)->buffer;
    cmd->keyLen = (arg.args + 1)->length;
  }break;
  case eCmdSyncReplyHandshake: {
    if (arg.size != 2) {
      kvs_free(arg.args);
      arg.args = NULL;
      return eFormatError;
    }
    // 分配个从机的Key
    cmd->key = (arg.args + 1)->buffer;
    cmd->keyLen = (arg.args + 1)->length;
  } break;
  case eCmdPSync:
  case eCmdPSyncDisconnect:
  case eCmdPSyncOffset: {
    if (arg.size != 2) {
      kvs_free(arg.args);
      arg.args = NULL;
      return eFormatError;
    }
    // 从机 Handle
    cmd->key = (arg.args + 1)->buffer;
    cmd->keyLen = (arg.args + 1)->length;
  } break;
  case eNone: {
    // 未匹配到任何命令
    kvs_free(arg.args);
    arg.args = NULL;
    return -2;
  }
  default:
    // 无额外参数的命令
    break;
  }
  kvs_free(arg.args);
  arg.args = NULL;
  return 0;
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
    assert(res == eNoError);
    appendChar(&replyMsg, &pChar);
    destroyChar(&pChar);
    freeResp(&replyResp, 1);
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
  *replyLen = replyMsg.length;
  return eNoError;
}

void registerEventInputCB(EventInputCB cb) { g_cb = cb; }

void createDispatcher() { mapCreate(&g_fdMsgCacheMap); }

void destroyDispatcher() { mapDestory(&g_fdMsgCacheMap); }
