#include "kvlog.h"
#include "../include/aof.h"

#include <errno.h>
#include <pthread.h>
#include <sys/uio.h>
#include <unistd.h>

#define URingQueueSize 128
#define AOF_BATCH_MAX_LOGS 32
#define AOF_BATCH_MAX_BYTES (256 * 1024)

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

static int writeBatch(AOFTool *aofTool, const AOFLog *logs, size_t count)
{
	struct iovec iov[AOF_BATCH_MAX_LOGS];
	for (size_t i = 0; i < count; i++) {
		iov[i].iov_base = logs[i].buffer;
		iov[i].iov_len = logs[i].size;
	}

	size_t first = 0;
	while (first < count)
	{
		while (first < count && iov[first].iov_len == 0)
			first++;
		if (first == count)
			break;

		struct io_uring_sqe *sqe = io_uring_get_sqe(&aofTool->ring);
		if (sqe == NULL)
			return -EIO;
		io_uring_prep_writev(sqe, aofTool->logFd, &iov[first],
		                     (unsigned int)(count - first), (__u64)-1);
		int submitted = io_uring_submit(&aofTool->ring);
		if (submitted != 1)
			return submitted < 0 ? submitted : -EIO;

		struct io_uring_cqe *cqe = NULL;
		int result;
		do {
			result = io_uring_wait_cqe(&aofTool->ring, &cqe);
		} while (result == -EINTR);
		if (result < 0)
			return result;
		result = cqe->res;
		io_uring_cqe_seen(&aofTool->ring, cqe);
		if (result <= 0)
			return result < 0 ? result : -EIO;

		size_t written = (size_t)result;
		while (written > 0 && first < count) {
			if (written < iov[first].iov_len) {
				iov[first].iov_base = (char *)iov[first].iov_base + written;
				iov[first].iov_len -= written;
				written = 0;
			} else {
				written -= iov[first].iov_len;
				first++;
			}
		}
		if (written != 0)
			return -EIO;
	}
	return 0;
}

static void *doRun(void *arg)
{
	AOFTool *aofTool = (AOFTool *)arg;
	for (;;)
	{
		AOFLog logs[AOF_BATCH_MAX_LOGS] = {};
		size_t count = 0;
		size_t bytes = 0;
		pthread_mutex_lock(&aofTool->mutex);
		while (atomic_load_explicit(&aofTool->aofQueue.head, memory_order_relaxed) ==
		       atomic_load_explicit(&aofTool->aofQueue.tail, memory_order_relaxed) &&
		       aofTool->flag != 2)
			pthread_cond_wait(&aofTool->cond, &aofTool->mutex);
		while (count < AOF_BATCH_MAX_LOGS) {
			size_t head = atomic_load_explicit(&aofTool->aofQueue.head,
			                                   memory_order_relaxed);
			size_t tail = atomic_load_explicit(&aofTool->aofQueue.tail,
			                                   memory_order_relaxed);
			if (head == tail)
				break;
			AOFLog *next = &aofTool->aofQueue.buffer[head & aofTool->aofQueue.mask];
			if (count > 0 && next->size > AOF_BATCH_MAX_BYTES - bytes)
				break;
			if (queueDequeue(&aofTool->aofQueue, &logs[count]) != 0)
				break;
			bytes += logs[count++].size;
			if (bytes >= AOF_BATCH_MAX_BYTES)
				break;
		}
		if (count == 0)
		{
			pthread_mutex_unlock(&aofTool->mutex);
			break;
		}
		pthread_cond_broadcast(&aofTool->cond);
		pthread_mutex_unlock(&aofTool->mutex);

		int result = writeBatch(aofTool, logs, count);
		for (size_t i = 0; i < count; i++)
			kvs_free(logs[i].buffer);
		if (result != 0)
		{
			LOG_ERROR("AOF write failed: %s", strerror(-result));
			pthread_mutex_lock(&aofTool->mutex);
			aofTool->failed = 1;
			aofTool->flag = 2;
			AOFLog log = {};
			while (queueDequeue(&aofTool->aofQueue, &log) == 0)
				kvs_free(log.buffer);
			pthread_cond_broadcast(&aofTool->cond);
			pthread_mutex_unlock(&aofTool->mutex);
			break;
		}
	}
	return NULL;
}

int creatAOFTool(AOFTool *aofTool, char *fileName, size_t queueSize)
{
	memset(aofTool, 0, sizeof(AOFTool));

	if (initQueue(&aofTool->aofQueue, alignUpper(queueSize)) != 0)
	{
		LOG_ERROR("Failed to initialize the AOF queue");
		return -1;
	}
	if (io_uring_queue_init(URingQueueSize, &aofTool->ring, 0) != 0)
	{
		destroyQueue(&aofTool->aofQueue);
		LOG_ERROR("Failed to initialize the AOF io_uring");
		return -1;
	}
	aofTool->logFd = open(fileName, O_WRONLY | O_CREAT | O_APPEND, 0644);
	if (aofTool->logFd < 0)
	{
		destroyQueue(&aofTool->aofQueue);
		io_uring_queue_exit(&aofTool->ring);
		LOG_ERROR("Failed to open the AOF log file");
		return -1;
	}

	pthread_cond_init(&aofTool->cond, NULL);
	pthread_mutex_init(&aofTool->mutex, NULL);

	if (pthread_create(&aofTool->thread, NULL, doRun, (void *)aofTool) != 0)
	{
		pthread_mutex_destroy(&aofTool->mutex);
		pthread_cond_destroy(&aofTool->cond);
		close(aofTool->logFd);
		io_uring_queue_exit(&aofTool->ring);
		destroyQueue(&aofTool->aofQueue);
		return -1;
	}

	return 0;
}

int destroyAOFTool(AOFTool *aofTool)
{
	pthread_mutex_lock(&aofTool->mutex);
	aofTool->flag = 2;
	pthread_cond_broadcast(&aofTool->cond);
	pthread_mutex_unlock(&aofTool->mutex);

	pthread_join(aofTool->thread, NULL);
	int failed = aofTool->failed;
	if (fsync(aofTool->logFd) != 0) {
		LOG_ERROR("AOF fsync failed: %s", strerror(errno));
		failed = 1;
	}
	destroyQueue(&aofTool->aofQueue);
	io_uring_queue_exit(&aofTool->ring);
	close(aofTool->logFd);
	pthread_cond_destroy(&aofTool->cond);
	pthread_mutex_destroy(&aofTool->mutex);
	return failed ? -1 : 0;
}

int appendLog(AOFTool *aofTool, AOFLog *log)
{
	pthread_mutex_lock(&aofTool->mutex);
	while (!aofTool->failed && aofTool->flag != 2 &&
	       queueEnqueue(&aofTool->aofQueue, log) != 0)
		pthread_cond_wait(&aofTool->cond, &aofTool->mutex);
	if (aofTool->failed || aofTool->flag == 2)
	{
		pthread_mutex_unlock(&aofTool->mutex);
		return -1;
	}
	pthread_cond_signal(&aofTool->cond);
	pthread_mutex_unlock(&aofTool->mutex);
	return 0;
}
