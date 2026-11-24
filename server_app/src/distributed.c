#include "kvlog.h"
#include "../include/distributed.h"

#include <sys/socket.h>
#include <netinet/in.h>
#include <fcntl.h>
#include <errno.h>

//static void* _malloc(MemPool* pool, size_t size)
//{
//	return mallocFromMemPool(pool, size);
//}
//static void _free(MemPool* pool, void* p)
//{
//	freeFromMemPool(pool, p);
//}
static void setNoBlock(int fd)
{
	int flags = fcntl(fd, F_GETFL, 0);
	fcntl(fd, F_SETFL, flags | O_NONBLOCK);
}
static void freeNode(CMDSKNode* node)
{
	if (node == NULL)
		return;

	if (node->cmd.key != NULL)
		free(node->cmd.key);

	if (node->cmd.value != NULL)
		free(node->cmd.value);

	free(node);
}
static void queuePush(CMDNodeQueue* queue, CMDSKNode* node)
{
	if (queue == NULL)
		return;

	if (queue->tail->next != NULL)
		queue->tail->next->next = node;
	queue->tail->next = node;
	if (queue->header->next == NULL)
		queue->header->next = node;
}
static CMDSKNode* queuePop(CMDNodeQueue* queue)
{
	if (queue == NULL)
		return NULL;

	CMDSKNode* node = queue->header->next;
	if (node != NULL)
		queue->header->next = node->next;
	if (queue->tail->next == node)
		queue->tail->next = NULL;
	return node;
}

static void* doRunMaster(void* arg)
{
	SyncTool* tool = (SyncTool*)arg;
	int flage = 1;
	while (flage)
	{
		CMDSKNode* node = NULL;
		pthread_mutex_lock(&tool->mutex);
		flage = tool->flage;
		node = queuePop(&tool->cmdQueue);
		pthread_mutex_unlock(&tool->mutex);

		int clFd = accept(tool->fd, NULL, NULL);
		if (clFd > 0)
		{
			if (clFd >= 1024)
			{
				close(clFd);
			}
			else
			{
				tool->clFd[clFd] = clFd;
				setNoBlock(clFd);
			}
		}

		if (node == NULL)
		{
			continue;
		}

		for (int i = 0; i < 1024; i++)
		{
			if (tool->clFd[i] == -1)
			{
				continue;
			}

			/*	Protocol resPro = {};
				resPro.pCmd = &node->cmd;
				initProtocol(&resPro, 1);

				char* msg = NULL;
				int len = 0;
				{
					int res = serializeProtocol(&resPro, &msg, &len);
					assert(res == eNoError);
				}

				int sendLen = 0;
				while (!(sendLen == len))
				{
					int res = send(i, msg + sendLen, len - sendLen, MSG_NOSIGNAL);
					if (res <= 0)
					{
						tool->clFd[i] = -1;
						break;
					}
					sendLen += res;
				}*/

		}

		freeNode(node);
		node = NULL;
	}
}

static void* doRunSlaver(void* arg)
{
	SyncTool* tool = (SyncTool*)arg;
	int flage = 1;
	char* msg = NULL;
	int msgLen = 0;
	char buffer[2048] = {};
	while (flage)
	{
		pthread_mutex_lock(&tool->mutex);
		flage = tool->flage;
		pthread_mutex_unlock(&tool->mutex);

		while (1)
		{
			memset(buffer, 0, 2048);
			int res = recv(tool->fd, buffer, 2048, MSG_NOSIGNAL);
			if (res < 0)
			{
				if (errno == EAGAIN
					|| errno == EWOULDBLOCK)
				{
					break;
				}
				flage = 0;
				if (msg != NULL)
				{
					free(msg);
					msgLen = 0;
				}
				break;
			}
			else if (res == 0)
			{
				flage = 0;
				if (msg != NULL)
				{
					free(msg);
					msgLen = 0;
				}
				break;
			}

			char* temp = (char*)malloc(res + msgLen);
			if (msg != NULL)
			{
				memcpy(temp, msg, msgLen);
				free(msg);

				memcpy(temp + msgLen, buffer, res);
				msgLen = res + msgLen;
			}
			else
			{
				memcpy(temp, buffer, res);
				msgLen = res;
			}
			msg = temp;

			while (1)
			{
				/*int used = 0;
				Protocol prot = {};
				res = analysisProtocol(msg, msgLen, &prot, &used);
				if (res != eNoError)
					break;
				for (int i = 0; i < prot.cmdCount; i++)
				{
					CMDSKNode* newNode = (CMDSKNode*)malloc(sizeof(CMDSKNode));
					memset(newNode, 0, sizeof(CMDSKNode));

					newNode->cmd = *(prot.pCmd + i);

					pthread_mutex_lock(&tool->mutex);
					queuePush(&tool->cmdQueue, newNode);
					pthread_mutex_unlock(&tool->mutex);
				}
				int subLen = msgLen - used;
				if (subLen == 0)
				{
					free(msg);
					msg = NULL;
					msgLen = 0;
				}
				else
				{
					memcpy(msg, msg + used, subLen);
					msgLen = subLen;
				}*/
			}
		}

	}
}


void createMasterSyncTool(SyncTool* tool, short port)
{
	if (tool == NULL)
		return;
	tool->mode = eMaster;

	int fd = socket(AF_INET, SOCK_STREAM, 0);
	tool->fd = fd;
	int opt = 1;
	setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
	setNoBlock(fd);

	struct sockaddr_in servaddr = {};
	servaddr.sin_family = AF_INET;
	servaddr.sin_addr.s_addr = 0;
	servaddr.sin_port = port;

	int res = bind(fd, (struct sockaddr*)&servaddr, sizeof(struct sockaddr));
	res = listen(fd, 10);

	tool->cmdQueue.header = (CMDSKNode*)malloc(sizeof(CMDSKNode));
	tool->cmdQueue.tail = (CMDSKNode*)malloc(sizeof(CMDSKNode));
	tool->cmdQueue.header->next = NULL;
	tool->cmdQueue.tail->next = NULL;

	memset(&tool->clFd, -1, sizeof(tool->clFd));

	pthread_mutex_init(&tool->mutex, NULL);
}

void createSlaverSyncTool(SyncTool* tool, int ip, short port)
{
	if (tool == NULL)
		return;
	tool->mode = eSlaver;

	tool->cmdQueue.header = (CMDSKNode*)malloc(sizeof(CMDSKNode));
	tool->cmdQueue.tail = (CMDSKNode*)malloc(sizeof(CMDSKNode));
	tool->cmdQueue.header->next = NULL;
	tool->cmdQueue.tail->next = NULL;

	pthread_mutex_init(&tool->mutex, NULL);

	int fd = socket(AF_INET, SOCK_STREAM, 0);
	tool->fd = fd;

	struct sockaddr_in servaddr = {};
	servaddr.sin_family = AF_INET;
	servaddr.sin_addr.s_addr = ip;
	servaddr.sin_port = port;

	int res = connect(fd, (struct sockaddr*)&servaddr, sizeof(struct sockaddr));
	if (res != 0)
	{
		LOG_ERROR("connect master failed: %s", strerror(errno));
		return;
	}

	setNoBlock(fd);


}

void startSyncTool(SyncTool* tool)
{
	tool->flage = 1;
	if (tool->mode == eMaster)
		pthread_create(&tool->threadID, NULL, doRunMaster, tool);
	else
		pthread_create(&tool->threadID, NULL, doRunSlaver, tool);

}

void closeSyncTool(SyncTool* tool)
{
	if (tool == NULL)
		return;

	pthread_mutex_lock(&tool->mutex);
	tool->flage = 0;
	pthread_mutex_unlock(&tool->mutex);

	pthread_join(tool->threadID, NULL);
	pthread_mutex_destroy(&tool->mutex);

	if (tool->mode == eMaster)
	{
		for (int i = 0; i < 1024; i++)
		{
			if (tool->clFd[i] != -1)
			{
				close(i);
			}
		}
		close(tool->fd);
	}


	while (1)
	{
		CMDSKNode* node = tool->cmdQueue.header->next;
		if (node == NULL)
		{
			break;
		}
		tool->cmdQueue.header->next = node->next;

		freeNode(node);
	}

	free(tool->cmdQueue.header);
	free(tool->cmdQueue.tail);

}

int pushCMD(SyncTool* tool, ProtocolCMD* cmd)
{
	if (tool->mode == eSlaver)
	{
		return -1;
	}
	if (tool == NULL
		|| cmd == NULL)
	{
		return -1;
	}
	CMDSKNode* newNode = (CMDSKNode*)malloc(sizeof(CMDSKNode));
	memset(newNode, 0, sizeof(CMDSKNode));
	newNode->cmd.type = cmd->type;
	newNode->cmd.keyLen = cmd->keyLen;
	newNode->cmd.valueLen = cmd->valueLen;

	newNode->cmd.key = (char*)malloc(cmd->keyLen);
	memcpy(newNode->cmd.key, cmd->key, cmd->keyLen);
	newNode->cmd.value = (char*)malloc(cmd->valueLen);
	memcpy(newNode->cmd.value, cmd->value, cmd->valueLen);

	pthread_mutex_lock(&tool->mutex);
	queuePush(&tool->cmdQueue, newNode);
	pthread_mutex_unlock(&tool->mutex);

	return 0;
}

int popCMD(SyncTool* tool, ProtocolCMD* cmd)
{
	if (tool->mode == eMaster)
	{
		return -1;
	}

	if (tool == NULL)
	{
		return -1;
	}
	pthread_mutex_lock(&tool->mutex);
	CMDSKNode* newNode = queuePop(&tool->cmdQueue);
	pthread_mutex_unlock(&tool->mutex);
	if (newNode == NULL)
	{
		return -1;
	}
	*cmd = newNode->cmd;

	free(newNode);
	return 0;
}
