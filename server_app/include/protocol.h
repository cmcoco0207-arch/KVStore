#pragma once
#include "command.h"
#include <stddef.h>

typedef enum Error {
  eFormatError = -100,
  eLengthError,
  eNestedArray,
  eUnKnownCMD
} Error;

typedef struct ProtocolCMD {
  CommandType type; // uint8_t
  int fd;           // 请求来源的fd
  int keyLen;
  char *key;
  int valueLen;
  char *value;
} ProtocolCMD;
typedef struct Protocol {
  int header;
  short versions;
  short cmdCount;
  int cmdBinaryLen;
  ProtocolCMD *pCmd;
} Protocol;

int serializeProtocolCMD(ProtocolCMD *cmd, char **msg, size_t *msgLen);

// return used len
int analysisProtocolCMD(char *msg, size_t msgLen, ProtocolCMD *cmd);