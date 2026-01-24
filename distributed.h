#pragma onec
#include <pthread.h>
#include "base.h"
#include "protocol.h"


#define SL_MAX_LEVEL 16
#define SL_P 0.25

typedef struct CMDNode {

	ProtocolCMD cmd;
	struct CMDNode* next;
} CMDSKNode;

typedef struct
{
	//ÉÚ±ø²»´æÊý¾Ý
	CMDSKNode* header;
	CMDSKNode* tail;
} CMDNodeQueue;


typedef struct SyncTool
{
	Distributed mode;

	int fd;//server fd or client fd
	int clFd[1024];

	pthread_mutex_t mutex;
	pthread_t threadID;
	CMDNodeQueue cmdQueue;
	int flage;
}SyncTool;


void createMasterSyncTool(SyncTool* tool, short port);
void createSlaverSyncTool(SyncTool* tool, int ip, short port);

void startSyncTool(SyncTool* tool);
void closeSyncTool(SyncTool* tool);
int pushCMD(SyncTool* tool, ProtocolCMD* cmd);
int popCMD(SyncTool* tool, ProtocolCMD* cmd);