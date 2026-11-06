#include "kvlog.h"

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
static pthread_mutex_t g_logMutex = PTHREAD_MUTEX_INITIALIZER;

static void lockLog(bool lock, void *unused) {
  (void)unused;
  if (lock)
    pthread_mutex_lock(&g_logMutex);
  else
    pthread_mutex_unlock(&g_logMutex);
}

static void writeLog(log_Event *event) {
  struct timespec now = {};
  struct tm local = {};
  char timeText[32] = {};
  clock_gettime(CLOCK_REALTIME, &now);
  localtime_r(&now.tv_sec, &local);
  strftime(timeText, sizeof(timeText), "%Y-%m-%d %H:%M:%S", &local);

  fprintf(g_logFile, "%s.%06ld %-5s port=%u pid=%ld tid=%lu %s:%d ",
          timeText, now.tv_nsec / 1000, log_level_string(event->level),
          g_logPort, (long)getpid(), (unsigned long)pthread_self(),
          event->file, event->line);
  vfprintf(g_logFile, event->fmt, event->ap);
  fputc('\n', g_logFile);
  fflush(g_logFile);
}

int kvsLogInit(const char *component, unsigned port) {
  if (component == NULL || g_logFile != NULL)
    return -1;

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
  int length = snprintf(path, sizeof(path), "%s/%s_%u_%s_%ld.log", dir,
                        component, port, startedAtText, (long)getpid());
  if (length < 0 || (size_t)length >= sizeof(path)) {
    errno = ENAMETOOLONG;
    return -1;
  }

  FILE *file = fopen(path, "a");
  if (file == NULL)
    return -1;

  g_logFile = file;
  g_logPort = port;
  log_set_lock(lockLog, NULL);
  if (log_add_callback(writeLog, NULL, LOG_INFO) != 0) {
    log_set_lock(NULL, NULL);
    g_logFile = NULL;
    fclose(file);
    errno = EIO;
    return -1;
  }
  log_set_quiet(true);
  log_info("log started component=%s path=%s", component, path);
  return 0;
}

int kvsLogRouteStdioToFile(void) {
  if (g_logFile == NULL)
    return -1;

  fflush(stdout);
  fflush(stderr);
  int logFd = fileno(g_logFile);
  if (dup2(logFd, STDOUT_FILENO) < 0) {
    int savedErrno = errno;
    log_error("log redirect: dup2 stdout failed: %s", strerror(savedErrno));
    errno = savedErrno;
    return -1;
  }
  if (dup2(logFd, STDERR_FILENO) < 0) {
    int savedErrno = errno;
    log_error("log redirect: dup2 stderr failed: %s", strerror(savedErrno));
    errno = savedErrno;
    return -1;
  }
  clearerr(stdout);
  clearerr(stderr);
  setvbuf(stdout, NULL, _IONBF, 0);
  return 0;
}
