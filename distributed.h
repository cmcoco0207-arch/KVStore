#pragma onec
#include "base.h"
#include "protocol.h"
#include <pthread.h>


#define SL_MAX_LEVEL 16
#define SL_P 0.25

typedef struct CMDNode {

	ProtocolCMD cmd;
	struct CMDNode* next;
} CMDSKNode;

typedef struct
{
	CMDSKNode* header;
	CMDSKNode* tail;
} CMDNodeQueue;

typedef struct SyncTool
{
	Distributed mode;

	int ip;
	short port;

	int fd;
	int clFd[1024];

	pthread_mutex_t mutex;
	pthread_t threadID;
	CMDNodeQueue cmdQueue;
	int flage;
}SyncTool;


void createMasterSyncTool(SyncTool* tool, short port);
//void createSlaverSyncTool(SyncTool* tool, int ip, short port);

void startSyncTool(SyncTool* tool);
void closeSyncTool(SyncTool* tool);
void pushCMD(SyncTool* tool, ProtocolCMD* cmd);