#pragma once

#define EXIT_OK              0
#define EXIT_ARGUMENT        1
#define EXIT_SOURCE_OPEN     2
#define EXIT_SOURCE_READ     3
#define EXIT_TARGET_OPEN     4
#define EXIT_TARGET_WRITE    5
#define EXIT_TARGET_COMMIT   6
#define EXIT_RDMA_INIT       7
#define EXIT_LISTEN          8
#define EXIT_ACCEPT          9
#define EXIT_CONNECT        10
#define EXIT_SEND           11
#define EXIT_RECEIVE        12
#define EXIT_PROTOCOL       13
#define EXIT_FINAL_ACK      14
#define EXIT_MEMORY         15
#define EXIT_RDMA_CLEANUP   16
#define EXIT_SNAPSHOT_LIMIT 17 // 快照超过单次 WRITE 或 MR 的长度上限
#define EXIT_SNAPSHOT_MR    18 // 注册快照 MR 或查询设备能力失败
#define EXIT_SNAPSHOT_WRITE 19 // 投递或完成整文件 WRITE 失败
