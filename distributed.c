#include "distributed.h"
#include "memPool.h"

#include <sys/socket.h>
#include <netinet/in.h>


static void* doRun(void* arg)
{
	SyncTool* tool = (SyncTool*)arg;
	int flage = tool->flage;
	while (flage)
	{
		CMDSKNode* node = NULL;
		pthread_mutex_lock(&tool->mutex);
		flage = tool->flage;
		if (tool->cmdQueue.header->next != NULL)
		{
			node = tool->cmdQueue.header->next;
			tool->cmdQueue.header->next = node->next;
		}
		pthread_mutex_unlock(&tool->mutex);

		if (node == NULL)
		{
			continue;
		}


	}
}


void createMasterSyncTool(SyncTool* tool, short port)
{
	int fd = sock(AF_INET, SOCK_STREAM, 0);
	tool->fd = fd;

	int opt = 1;
	setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

	struct sockaddr_in servaddr;
	servaddr.sin_family = AF_INET;
	servaddr.sin_addr.s_addr = 0;
	servaddr.sin_port = port;

	int res = bind(fd, (struct sockaddr*)&servaddr, sizeof(struct sockaddr));
	res = listen(fd, 10);

	tool->cmdQueue.header = (CMDSKNode*)kvs_malloc(sizeof(CMDSKNode));
	memset(&tool->cmdQueue.header, 0, sizeof(CMDSKNode));
	tool->cmdQueue.tail = (CMDSKNode*)kvs_malloc(sizeof(CMDSKNode));
	memset(&tool->cmdQueue.tail, 0, sizeof(CMDSKNode));


	pthread_mutex_init(&tool->mutex, NULL);
}

void startSyncTool(SyncTool* tool)
{
	

	tool->flage = 1;
	pthread_create(&tool->threadID, NULL, doRun, tool);
}

void closeSyncTool(SyncTool* tool)
{
	pthread_mutex_lock(&tool->mutex);
	tool->flage = 0;
	pthread_mutex_unlock(&tool->mutex);

	pthread_join(tool->threadID, NULL);
	pthread_mutex_destroy(&tool->mutex);
}

void pushCMD(SyncTool* tool, ProtocolCMD* cmd)
{
	CMDSKNode* newNode = (CMDSKNode*)kvs_malloc(sizeof(CMDSKNode));
	memset(newNode, 0, sizeof(CMDSKNode));
	newNode->cmd.type = cmd->type;
	newNode->cmd.keyLen = cmd->keyLen;
	newNode->cmd.valueLen = cmd->valueLen;
	newNode->cmd.key = (char*)kvs_malloc(sizeof(cmd->keyLen));
	memcpy(newNode->cmd.key, cmd->key, cmd->keyLen);
	newNode->cmd.vlaue = (char*)kvs_malloc(sizeof(cmd->valueLen));
	memcpy(newNode->cmd.vlaue, cmd->vlaue, cmd->valueLen);

	pthread_mutex_lock(&tool->mutex);
	tool->cmdQueue.tail->next = newNode;
	pthread_mutex_unlock(&tool->mutex);
}
