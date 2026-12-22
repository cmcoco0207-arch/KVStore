#pragma once

#define EventSize 8192
#define MaxKeyLen 4096
#define VALUE_OVERSIZED_FLAG 0xFFFFFFFFu

typedef struct SyncEvent {
  unsigned int type;
  unsigned int keyLen;
  unsigned int valueLen;
  // 紧跟 key 字节，然后是内联 value（超大 value 只写标记）。
} SyncEvent;
