#include "../include/test_perf.h"

#include <limits.h>
#include <pthread.h>
#include <time.h>

#define PERF_KEY_SIZE 64
#define PERF_MAX_CLIENTS 64U
#define PERF_MAX_PIPELINE 1024U
#define PERF_MAX_VALUE_BYTES (1024U * 1024U)
#define PERF_MAX_WORKING_SET (256U * 1024U * 1024U)

typedef struct {
  pthread_mutex_t mutex;
  pthread_cond_t cond;
  size_t ready;
  int released;
  int abort;
} PerfGate;

typedef struct {
  struct sockaddr_in *addr;
  const TestPerfConfig *config;
  PerfGate *gate;
  const char *prefix;
  const char *phase;
  CMDType type;
  size_t first;
  size_t end;
  size_t completed;
  unsigned clientNumber;
  TestErrorReport errors;
} PerfWorker;

static double elapsedSeconds(const struct timespec *start,
                             const struct timespec *end) {
  return (double)(end->tv_sec - start->tv_sec) +
         (double)(end->tv_nsec - start->tv_nsec) / 1000000000.0;
}

// 固定种子，按 key 重建 Value；写入和读取阶段无需存储整个数据集。
static void fillValue(char *data, size_t length, size_t index) {
  uint64_t state = UINT64_C(0x9E3779B97F4A7C15) ^ (uint64_t)index;
  for (size_t i = 0; i < length; i++) {
    state ^= state << 13;
    state ^= state >> 7;
    state ^= state << 17;
    data[i] = (char)state;
  }
}

int testPerfConfigValid(const TestPerfConfig *config) {
  if (config == NULL || config->count == 0)
    return 1;
  if (config->count > INT_MAX ||
      config->clients == 0 || config->clients > PERF_MAX_CLIENTS ||
      config->pipeline == 0 || config->pipeline > PERF_MAX_PIPELINE ||
      config->valueBytes == 0 || config->valueBytes > PERF_MAX_VALUE_BYTES)
    return 0;
  return (size_t)config->clients * config->pipeline <=
         PERF_MAX_WORKING_SET / config->valueBytes;
}

static void workerReadyAndWait(PerfWorker *worker) {
  PerfGate *gate = worker->gate;
  pthread_mutex_lock(&gate->mutex);
  gate->ready++;
  pthread_cond_broadcast(&gate->cond);
  while (!gate->released)
    pthread_cond_wait(&gate->cond, &gate->mutex);
  pthread_mutex_unlock(&gate->mutex);
}

static void *runPerfWorker(void *arg) {
  PerfWorker *worker = arg;
  const TestPerfConfig *config = worker->config;
  CMD *cmds = calloc(config->pipeline, sizeof(*cmds));
  char (*keys)[PERF_KEY_SIZE] = calloc(config->pipeline, sizeof(*keys));
  char *values = worker->type == DelType ? NULL :
                 malloc((size_t)config->pipeline * config->valueBytes);
  int fd = -1;
  if (cmds == NULL || keys == NULL ||
      (worker->type != DelType && values == NULL)) {
    testReportObserved(&worker->errors, "准备客户端缓冲区",
                       "分配命令、key 和 Value 缓冲区成功", "内存分配失败");
  } else if ((fd = creatConnectedFd(worker->addr)) == -1) {
    testReportObserved(&worker->errors, "连接服务端", "TCP 连接成功",
                       strerror(errno));
  }
  workerReadyAndWait(worker);
  if (worker->gate->abort || worker->errors.count != 0)
    goto done;

  for (size_t offset = worker->first; offset < worker->end;) {
    size_t count = worker->end - offset;
    if (count > config->pipeline)
      count = config->pipeline;
    int built = 1;
    for (size_t j = 0; j < count; j++) {
      size_t index = offset + j;
      int keyLen = snprintf(keys[j], sizeof(keys[j]), "%s:%zu",
                            worker->prefix, index);
      if (keyLen <= 0 || (size_t)keyLen >= sizeof(keys[j])) {
        built = 0;
        break;
      }
      cmds[j] = (CMD){.type = worker->type,
                      .key = {.data = keys[j], .len = (size_t)keyLen}};
      if (worker->type != DelType) {
        char *value = values + j * config->valueBytes;
        fillValue(value, config->valueBytes, index);
        cmds[j].value = (CharP){.data = value, .len = config->valueBytes};
      }
    }
    if (!built) {
      testReportObserved(&worker->errors, "构造压测命令",
                         "key 长度小于 64 字节", "key 格式化失败");
      break;
    }
    if (testRunBatch(fd, cmds, (int)count, worker->phase,
                     (offset - worker->first) / config->pipeline + 1,
                     &worker->errors) != 0)
      break;
    worker->completed += count;
    offset += count;
  }

done:
  if (fd != -1)
    close(fd);
  free(values);
  free(keys);
  free(cmds);
  return NULL;
}

int testRunPerfPhase(struct sockaddr_in *addr, const TestPerfConfig *config,
                     const char *keyPrefix, CMDType type, const char *phase,
                     TestPerfResult *result, TestErrorReport *errors) {
  *result = (TestPerfResult){};
  if (!testPerfConfigValid(config) || config == NULL || config->count == 0 ||
      (type != SetType && type != GetType && type != DelType)) {
    testReportObserved(errors, phase, "有效的压测配置和命令类型",
                       "压测配置无效或操作数为 0");
    return -1;
  }

  pthread_t *threads = calloc(config->clients, sizeof(*threads));
  PerfWorker *workers = calloc(config->clients, sizeof(*workers));
  if (threads == NULL || workers == NULL) {
    testReportObserved(errors, phase, "可分配并发客户端状态",
                       "内存分配失败");
    free(threads);
    free(workers);
    return -1;
  }
  PerfGate gate = {};
  pthread_mutex_init(&gate.mutex, NULL);
  pthread_cond_init(&gate.cond, NULL);
  size_t created = 0;
  int createError = 0;
  for (unsigned i = 0; i < config->clients; i++) {
    workers[i] = (PerfWorker){.addr = addr, .config = config, .gate = &gate,
                              .prefix = keyPrefix, .phase = phase, .type = type,
                              .first = config->count * i / config->clients,
                              .end = config->count * (i + 1) / config->clients,
                              .clientNumber = i + 1};
    createError = pthread_create(&threads[i], NULL, runPerfWorker, &workers[i]);
    if (createError != 0)
      break;
    created++;
  }
  pthread_mutex_lock(&gate.mutex);
  while (gate.ready != created)
    pthread_cond_wait(&gate.cond, &gate.mutex);
  gate.abort = createError != 0;
  for (size_t i = 0; i < created; i++)
    if (workers[i].errors.count != 0)
      gate.abort = 1;
  struct timespec start = {}, end = {};
  clock_gettime(CLOCK_MONOTONIC, &start);
  gate.released = 1;
  pthread_cond_broadcast(&gate.cond);
  pthread_mutex_unlock(&gate.mutex);
  result->started = 1;
  for (size_t i = 0; i < created; i++)
    pthread_join(threads[i], NULL);
  clock_gettime(CLOCK_MONOTONIC, &end);
  result->seconds = elapsedSeconds(&start, &end);

  int ok = createError == 0;
  if (createError != 0) {
    char actual[128];
    snprintf(actual, sizeof(actual), "pthread_create 失败：%s", strerror(createError));
    testReportObserved(errors, phase, "全部并发客户端成功启动", actual);
  }
  for (size_t i = 0; i < created; i++) {
    PerfWorker *worker = &workers[i];
    result->completed += worker->completed;
    if (worker->errors.count != 0 || worker->completed != worker->end - worker->first) {
      ok = 0;
      char step[128];
      snprintf(step, sizeof(step), "%s：客户端 %u", phase,
               worker->clientNumber);
      testReportObserved(errors, step, "该客户端全部命令回复符合预期",
                         worker->errors.count != 0
                             ? worker->errors.messages[0]
                             : "客户端未完成预定操作数");
    }
  }
  pthread_cond_destroy(&gate.cond);
  pthread_mutex_destroy(&gate.mutex);
  free(workers);
  free(threads);
  return ok ? 0 : -1;
}

void testPrintPerfResult(const char *phase, const TestPerfConfig *config,
                         const TestPerfResult *result, int withValue) {
  if (!result->started) {
    printf("%s：未执行\n", phase);
    return;
  }
  double seconds = result->seconds;
  double rate = seconds > 0 ? result->completed / seconds : 0;
  printf("%s：已确认 %zu/%zu；%.3f 秒；%.0f 命令/秒",
         phase, result->completed, config->count, seconds, rate);
  if (withValue)
    printf("；Value 吞吐 %.2f MiB/秒",
           rate * config->valueBytes / (1024.0 * 1024.0));
  printf("\n");
}
