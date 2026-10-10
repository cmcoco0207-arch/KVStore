#include "../include/aof.h"

#include <pthread.h>

#define URingQueueSize 128

// 向上对齐为2的次幂
static size_t alignUpper(size_t n)
{
	if (n == 0)
		return 1;
	n--;
	n |= n >> 1;
	n |= n >> 2;
	n |= n >> 4;
	n |= n >> 8;
	n |= n >> 16;
	n |= n >> 32;
	return n + 1;
}

static int initQueue(AOFQueue *queue, size_t capacity)
{
	if (capacity < 2 || (capacity & (capacity - 1)) != 0)
		return -1;

	queue->capacity = capacity;
	queue->mask = capacity - 1;
	queue->buffer = (AOFLog *)malloc(sizeof(AOFLog) * capacity);
	if (!queue->buffer)
		return -1;

	atomic_init(&queue->tail, 0);
	atomic_init(&queue->head, 0);

	return 0;
}

static void destroyQueue(AOFQueue *queue)
{
	if (queue->buffer)
	{
		free(queue->buffer);
		queue->buffer = NULL;
	}
}

static int queueEnqueue(AOFQueue *queue, AOFLog *data)
{
	size_t current_tail = atomic_load_explicit(&queue->tail, memory_order_relaxed);
	size_t current_head = atomic_load_explicit(&queue->head, memory_order_acquire);

	if (current_tail - current_head >= queue->capacity)
		return -1;

	queue->buffer[current_tail & queue->mask] = *data;

	atomic_store_explicit(&queue->tail, current_tail + 1, memory_order_release);
	return 0;
}

static int queueDequeue(AOFQueue *queue, AOFLog *data)
{
	size_t current_head = atomic_load_explicit(&queue->head, memory_order_relaxed);
	size_t current_tail = atomic_load_explicit(&queue->tail, memory_order_acquire);

	if (current_head == current_tail)
		return -1;

	*data = queue->buffer[current_head & queue->mask];

	atomic_store_explicit(&queue->head, current_head + 1, memory_order_release);

	return 0;
}

static void *doRun(void *arg)
{
	AOFTool *aofTool = (AOFTool *)arg;
	AOFLog log = {};
	int exit = 0;
	struct io_uring_sqe *sqe = NULL;
	struct io_uring_cqe *cqe = NULL;
	unsigned head = 0;
	int ret = 0;
	unsigned cqeCount = 0;
	int usedCount = 0;
	while (1)
	{
		while (usedCount < URingQueueSize && queueDequeue(&aofTool->aofQueue, &log) == 0)
		{
			sqe = NULL;
			do
			{
				sqe = io_uring_get_sqe(&aofTool->ring);
			} while (sqe == NULL);

			io_uring_prep_write(sqe, aofTool->logFd, log.buffer, (unsigned int)log.size, (__u64)-1);
			sqe->flags |= IOSQE_IO_LINK;
			sqe->user_data = (unsigned long long)log.buffer;

			// free(log.buffer);
			usedCount++;
		}
		int submitted = io_uring_submit(&aofTool->ring);

		while (submitted != 0)
		{
			ret = io_uring_wait_cqe(&aofTool->ring, &cqe);
			if (ret < 0)
			{
				if (ret == -EINTR)
					continue;
				printf("io_uring_wait_cqe error\n");
				break;
			}
			cqeCount = 0;
			io_uring_for_each_cqe(&aofTool->ring, head, cqe)
			{
				if (cqe->res < 0)
					printf("Log writing failed:%s\n", strerror(-cqe->res));
				else
				{
					cqeCount++;
					free((void*)cqe->user_data);
				}
			}
			io_uring_cq_advance(&aofTool->ring, cqeCount);
			usedCount -= cqeCount;
			break;
		}

		if (exit == 1)
		{
			int waitCount = usedCount;
			while (usedCount != 0)
			{
				ret = io_uring_wait_cqe(&aofTool->ring, &cqe);
				if (ret < 0)
				{
					if (ret == -EINTR)
						continue;
					printf("io_uring_wait_cqe error\n");
					break;
				}
				io_uring_for_each_cqe(&aofTool->ring, head, cqe)
				{
					if (cqe->res < 0)
						printf("Log writing failed:%s\n", strerror(-cqe->res));
					else
					{
						free((void *)cqe->user_data);
						usedCount--;
					}
				}
			}
			io_uring_cq_advance(&aofTool->ring, waitCount);
			break;
		}

		pthread_mutex_lock(&aofTool->mutex);
		while (aofTool->flag == 0)
			pthread_cond_wait(&aofTool->cond, &aofTool->mutex);
		if (aofTool->flag == 1)
			aofTool->flag = 0;
		else if (aofTool->flag == 2)
			exit = 1;
		pthread_mutex_unlock(&aofTool->mutex);
	}
	printf("AOF tool exit\n");
	return NULL;
}

int creatAOFTool(AOFTool *aofTool, char *fileName, size_t queueSize)
{
	memset(aofTool, 0, sizeof(AOFTool));

	if (initQueue(&aofTool->aofQueue, alignUpper(queueSize)) != 0)
	{
		printf("Failed to initialize the AOF queue\n");
		return -1;
	}
	if (io_uring_queue_init(URingQueueSize, &aofTool->ring, 0) != 0)
	{
		destroyQueue(&aofTool->aofQueue);
		printf("Failed to initialize the AOF io_uring\n");
		return -1;
	}
	aofTool->logFd = open(fileName, O_WRONLY | O_CREAT | O_APPEND, 0755);
	if (aofTool->logFd < 0)
	{
		destroyQueue(&aofTool->aofQueue);
		io_uring_queue_exit(&aofTool->ring);
		printf("Failed to open the AOF log file\n");
		return -1;
	}

	pthread_cond_init(&aofTool->cond, NULL);
	pthread_mutex_init(&aofTool->mutex, NULL);

	pthread_create(&aofTool->thread, NULL, doRun, (void *)aofTool); // �Դ��ڴ�դ��

	return 0;
}

void destroyAOFTool(AOFTool *aofTool)
{
	pthread_mutex_lock(&aofTool->mutex);
	aofTool->flag = 2;
	pthread_cond_broadcast(&aofTool->cond);
	pthread_mutex_unlock(&aofTool->mutex);

	pthread_join(aofTool->thread, NULL);
	destroyQueue(&aofTool->aofQueue);
	io_uring_queue_exit(&aofTool->ring);
	close(aofTool->logFd);
	pthread_cond_destroy(&aofTool->cond);
	pthread_mutex_destroy(&aofTool->mutex);
}

void appendLog(AOFTool *aofTool, AOFLog *log)
{
	/*AOFLog data = {};
	data.size = log->size;
	data.buffer = (char*)malloc(data.size);
	memcpy(data.buffer, log->buffer, data.size);*/
	queueEnqueue(&aofTool->aofQueue, log);

	pthread_mutex_lock(&aofTool->mutex);
	aofTool->flag = 1;
	pthread_cond_signal(&aofTool->cond);
	pthread_mutex_unlock(&aofTool->mutex);
}
