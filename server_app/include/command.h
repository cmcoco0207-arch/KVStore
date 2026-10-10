/*
 * KVStore 支持的命令列表
 *
 * 单一数据源：每个命令的 (枚举, 字符串) 只在 COMMAND_LIST 里写一次，
 * 下面的枚举 CommandType 和命令表 cmdStr 都由它自动生成，
 * 效果相当于一张编译期的 命令名 -> 类型 映射表。
 * 新增命令时只需在这里加一行。
 */
#define SETCMD "SET"
#define GETCMD "GET"
#define DELCMD "DEL"
#define EXISTCMD "EXIST"
#define FLUSHALLCMD "FLUSHALL"
#define SHUTDOWNCMD "SHUTDOWN"
#define BGSAVECMD "BGSAVE"
#define DBSIZECMD "DBSIZE"
#define RUNAOFCMD "RUNAOF"
#define AOFSTATUSCMD "AOFSTATUS"
#define CLOSEAOFCMD "CLOSEAOF"
#define REPLICAOFCMD "REPLICAOF"
#define PSYNCRDBCMD "PSYNCRDB"
#define PSYNOFFSETCMD "PSYNOFFSET"
#define PSYNHANDSHAKECMD "PSYNHANDSHAKE"
#define PSYNREPLYHANDSHAKECMD "PSYNREPLYHANDSHAKE"
#define PSYNDISCONNECTCMD "PSYNDISCONNECT"

#define COMMAND_LIST(X)                                                                               \
  X(eCmdSet, SETCMD)             /*SET <Key> <Value>*/                                                \
  X(eCmdGet, GETCMD)             /*GET <Key>*/                                                        \
  X(eCmdDel, DELCMD)             /*DEL <Key>*/                                                        \
  X(eCmdExist, EXISTCMD)         /*EXIST <Key>*/                                                      \
  X(eCmdFlushAll, FLUSHALLCMD)   /*FLUSHALL  清理数据*/                                               \
  X(eCmdShutdown, SHUTDOWNCMD)   /*SHUTDOWN*/                                                         \
  X(eCmdBGSave, BGSAVECMD)       /* BGSAVE 触发异步的RDB */                                           \
  X(eCmdDBSize, DBSIZECMD)       /*DBSIZE*/                                                           \
  X(eCmdRunAOF, RUNAOFCMD)       /*RUNAOF*/                                                           \
  X(eCmdAOFStatus, AOFSTATUSCMD) /*AOFSTATUS*/                                                        \
  X(eCmdCloseAOF, CLOSEAOFCMD)   /*CLOSEAOF*/                                                         \
  /*主从同步相关命令*/                                                                                \
  X(eCmdReplicaOf, REPLICAOFCMD)                   /* REPLICAOF <主机IP> <主机端口> 切换至从机模式 */ \
  X(eCmdPSync, PSYNCRDBCMD)                        /* PSYNCRDB <从机Handle> 全量同步命令 */           \
  X(eCmdPSyncOffset, PSYNOFFSETCMD)                /* PSYNOFFSET <从机Handle> 增量同步偏移量命令 */   \
  X(eCmdSyncHandshake, PSYNHANDSHAKECMD)           /* PSYNHANDSHAKE <从机端口> 从机请求主机并握手 */  \
  X(eCmdPSyncDisconnect, PSYNDISCONNECTCMD)        /* PSYNDISCONNECT <从机Handle> 从机断联握手 */      \
  X(eCmdSyncReplyHandshake, PSYNREPLYHANDSHAKECMD) /* PSYNREPLYHANDSHAKE <从机Handle> 主机回复握手 */

typedef enum CommandType {
  eNone = 0,
#define X(type, str) type,
  COMMAND_LIST(X)
#undef X
} CommandType;

typedef struct Command {
  CommandType _type;
  char *_commandStr;
} Command;

static Command CmdStrList[] = {
#define X(type, str) {type, str},
    COMMAND_LIST(X)
#undef X
};
