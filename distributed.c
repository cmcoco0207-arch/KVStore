#include "distributed.h"
#include "memPool.h"

#include <sys/socket.h>
#include <netinet/in.h>
#include <fcntl.h>
#include <errno.h>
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
		kvs_free(node->cmd.key);

	if (node->cmd.value != NULL)
		kvs_free(node->cmd.value);

	kvs_free(node);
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
		if (tool->cmdQueue.header->next != NULL)
		{
			node = tool->cmdQueue.header->next;
			tool->cmdQueue.header->next = node->next;
		}
		pthread_mutex_unlock(&tool->mutex);

		int clFd = accept(tool->fd, NULL, NULL);
		if (clFd == 0)
		{
			tool->clFd[clFd] = clFd;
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

			Protocol resPro = {};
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
				int res = send(i, msg + sendLen, len - sendLen, 0);
				if (res <= 0)
				{
					tool->clFd[i] = -1;
					break;
				}
				sendLen += res;
			}

		}

		freeNode(node);
		node = NULL;
	}
}

static void* doRunSlaver(void* arg)
{
	SyncTool* tool = (SyncTool*)arg;
	int flage = 1;

	char buffer[2048] = {};
	while (flage)
	{
		pthread_mutex_lock(&tool->mutex);
		flage = tool->flage;
		pthread_mutex_unlock(&tool->mutex);

		memeset(buffer, 0, 2048);
		char* msg = NULL;
		int msgLen = 0;
		while (1)
		{
			int res = recv(tool->fd, buffer, 2048, 0);
			if (res < 0)
			{
				if (errno == EAGAIN 
					|| errno == EWOULDBLOCK)
				{
					continue;
				}
				flage = 0;
				break;
			}
			else if (res == 0)
			{
				flage = 0;
				break;
			}

			char* temp = (char*)kvs_malloc(res + msgLen);
			if (msg != NULL)
			{
				memcpy(temp, msg, msgLen);
				kvs_free(temp);

				memcpy(temp + msgLen, buffer, res);
				msgLen = res + msgLen;
			}
			else
			{
				memcpy(temp, buffer, res);
				msgLen = res;
			}
			msg = temp;

			int used = 0;
			Protocol prot = {};
			int res = analysisProtocol(msg, msgLen, &prot, &used);
			if (res == eFormatError)
			{
				for (int i = 0; i < prot.cmdCount; i++)
				{
					CMDSKNode* newNode = (CMDSKNode*)kvs_malloc(sizeof(CMDSKNode));
					memset(newNode, 0, sizeof(CMDSKNode));

					pthread_mutex_lock(&tool->mutex);
					if (tool->cmdQueue.header->next != NULL)
						newNode->next = tool->cmdQueue.header->next;

					tool->cmdQueue.header->next = newNode;
					pthread_mutex_unlock(&tool->mutex);
				}

				break;
			}
		}

	}
}


void createMasterSyncTool(SyncTool* tool, short port)
{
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

	tool->cmdQueue.header = (CMDSKNode*)kvs_malloc(sizeof(CMDSKNode));
	memset(&tool->cmdQueue.header, 0, sizeof(CMDSKNode));
	tool->cmdQueue.tail = (CMDSKNode*)kvs_malloc(sizeof(CMDSKNode));
	memset(&tool->cmdQueue.tail, 0, sizeof(CMDSKNode));

	memset(&tool->clFd, -1, 1024);

	pthread_mutex_init(&tool->mutex, NULL);
}

void createSlaverSyncTool(SyncTool* tool, int ip, short port)
{
	if (tool == NULL)
		return;

	tool->cmdQueue.header = (CMDSKNode*)kvs_malloc(sizeof(CMDSKNode));
	memset(&tool->cmdQueue.header, 0, sizeof(CMDSKNode));
	tool->cmdQueue.tail = (CMDSKNode*)kvs_malloc(sizeof(CMDSKNode));
	memset(&tool->cmdQueue.tail, 0, sizeof(CMDSKNode));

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

	freeNode(tool->cmdQueue.header);
	freeNode(tool->cmdQueue.tail);

}

void pushCMD(SyncTool* tool, ProtocolCMD* cmd)
{
	if (tool->mode == eSlaver)
	{
		return;
	}
	if (tool == NULL
		|| cmd == NULL)
	{
		return;
	}
	CMDSKNode* newNode = (CMDSKNode*)kvs_malloc(sizeof(CMDSKNode));
	memset(newNode, 0, sizeof(CMDSKNode));
	newNode->cmd.type = cmd->type;
	newNode->cmd.keyLen = cmd->keyLen;
	newNode->cmd.valueLen = cmd->valueLen;
	newNode->cmd.key = (char*)kvs_malloc(sizeof(cmd->keyLen));
	memcpy(newNode->cmd.key, cmd->key, cmd->keyLen);
	newNode->cmd.value = (char*)kvs_malloc(sizeof(cmd->valueLen));
	memcpy(newNode->cmd.value, cmd->value, cmd->valueLen);

	pthread_mutex_lock(&tool->mutex);
	tool->cmdQueue.tail->next = newNode;
	pthread_mutex_unlock(&tool->mutex);
}

void popCMD(SyncTool* tool, ProtocolCMD** cmd)
{
	if (tool->mode == eMaster)
	{
		return;
	}

	if (tool == NULL)
	{
		return;
	}
	CMDSKNode* newNode = NULL;
	pthread_mutex_lock(&tool->mutex);
	newNode = tool->cmdQueue.header->next;
	if (newNode == NULL)
	{
		pthread_mutex_unlock(&tool->mutex);
		return;
	}
	tool->cmdQueue.header->next = newNode->next;
	pthread_mutex_unlock(&tool->mutex);

}
