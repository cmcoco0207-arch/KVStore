#include "kvlog.h"
#include "../third_party/logc/log.h"

#include <errno.h>
#include <limits.h>
#include <pthread.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <time.h>
#include <unistd.h>

static FILE *g_logFile;
static unsigned g_logPort;
static int g_consoleOutput;
static int g_forkHooksReady;
static pthread_mutex_t g_logMutex = PTHREAD_MUTEX_INITIALIZER;

static void lockLogBeforeFork(void) { pthread_mutex_lock(&g_logMutex); }
static void unlockLogAfterFork(void) { pthread_mutex_unlock(&g_logMutex); }

static int toThirdPartyLevel(int level) {
  switch (level) {
  case KVS_LOG_DEBUG: return LOG_DEBUG;
  case KVS_LOG_INFO:  return LOG_INFO;
  case KVS_LOG_WARN:  return LOG_WARN;
  case KVS_LOG_ERROR: return LOG_ERROR;
  case KVS_LOG_FATAL: return LOG_FATAL;
  default:            return LOG_ERROR;
  }
}

void kvsLogVWrite(int level, const char *file, int line, const char *fmt, va_list args) {
  int savedErrno = errno;
  if (level == KVS_LOG_DEBUG && !g_consoleOutput)
    return;
  char stack[1024];
  va_list copy;
  va_copy(copy, args);
  int length = vsnprintf(stack, sizeof(stack), fmt, copy);
  va_end(copy);
  if (length < 0) {
    errno = savedErrno;
    return;
  }

  char *message = stack;
  if ((size_t)length >= sizeof(stack)) {
    message = malloc((size_t)length + 1);
    if (message != NULL) {
      va_copy(copy, args);
      vsnprintf(message, (size_t)length + 1, fmt, copy);
      va_end(copy);
    } else {
      message = stack;
      length = sizeof(stack) - 1;
    }
  }
  // printf 风格的旧调用和库回调可能自带换行，统一只追加一次。
  while (length > 0 && (message[length - 1] == '\n' || message[length - 1] == '\r'))
    message[--length] = '\0';
  log_log(toThirdPartyLevel(level), file, line, "%s", message);
  if (message != stack)
    free(message);
  errno = savedErrno;
}

void kvsLogWrite(int level, const char *file, int line, const char *fmt, ...) {
  va_list args;
  va_start(args, fmt);
  kvsLogVWrite(level, file, line, fmt, args);
  va_end(args);
}

static void lockLog(bool lock, void *unused) {
  (void)unused;
  if (lock)
    pthread_mutex_lock(&g_logMutex);
  else
    pthread_mutex_unlock(&g_logMutex);
}

static void writeLogTo(FILE *output, log_Event *event) {
  struct timespec now = {};
  struct tm local = {};
  char timeText[32] = {};
  clock_gettime(CLOCK_REALTIME, &now);
  localtime_r(&now.tv_sec, &local);
  strftime(timeText, sizeof(timeText), "%Y-%m-%d %H:%M:%S", &local);

  fprintf(output, "%s.%06ld %-5s port=%u pid=%ld tid=%lu %s:%d ",
          timeText, now.tv_nsec / 1000, log_level_string(event->level),
          g_logPort, (long)getpid(), (unsigned long)pthread_self(),
          event->file, event->line);
  va_list args;
  va_copy(args, event->ap);
  vfprintf(output, event->fmt, args);
  va_end(args);
  fputc('\n', output);
  fflush(output);
}

static void writeLog(log_Event *event) {
  if (event->level >= LOG_INFO)
    writeLogTo(g_logFile, event);
  if (g_consoleOutput)
    writeLogTo(stderr, event);
}

int kvsLogInit(const char *component, unsigned port, int consoleOutput) {
  if (component == NULL || g_logFile != NULL) {
    errno = EINVAL;
    return -1;
  }

  const char *dir = getenv("KVSTORE_LOG_DIR");
  if (dir == NULL || *dir == '\0')
    dir = "/tmp/kvstore-logs";
  if (mkdir(dir, 0755) != 0 && errno != EEXIST)
    return -1;

  time_t startedAt = time(NULL);
  struct tm local = {};
  char startedAtText[32];
  if (startedAt == (time_t)-1 || localtime_r(&startedAt, &local) == NULL ||
      strftime(startedAtText, sizeof(startedAtText), "%Y-%m-%d_%H-%M-%S", &local) == 0) {
    errno = EINVAL;
    return -1;
  }

  char path[PATH_MAX];
  int length = snprintf(path, sizeof(path), "%s/%s_%u_%s.log", dir,
                        component, port, startedAtText);
  if (length < 0 || (size_t)length >= sizeof(path)) {
    errno = ENAMETOOLONG;
    return -1;
  }

  FILE *file = fopen(path, "a");
  if (file == NULL)
    return -1;

  if (!g_forkHooksReady) {
    int forkResult = pthread_atfork(lockLogBeforeFork, unlockLogAfterFork,
                                   unlockLogAfterFork);
    if (forkResult != 0) {
      fclose(file);
      errno = forkResult;
      return -1;
    }
    g_forkHooksReady = 1;
  }
  g_logFile = file;
  g_logPort = port;
  g_consoleOutput = consoleOutput != 0;
  log_set_lock(lockLog, NULL);
  if (log_add_callback(writeLog, NULL, LOG_DEBUG) != 0) {
    log_set_lock(NULL, NULL);
    g_logFile = NULL;
    fclose(file);
    errno = EIO;
    return -1;
  }
  log_set_quiet(true);
  LOG_INFO("log started component=%s path=%s", component, path);
  return 0;
}
