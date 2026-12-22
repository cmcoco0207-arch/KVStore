#define _GNU_SOURCE
#include "sync.h"
#include <arpa/inet.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

static volatile sig_atomic_t interrupted;
static void stop(int sig) {
  (void)sig;
  interrupted = 1;
}

int main(int argc, char **argv) {
  struct sockaddr_un local = {.sun_family = AF_UNIX};
  struct sockaddr_in remote = {.sin_family = AF_INET};
  if ((argc != 4 && argc != 5) || !argv[1][0] || strlen(argv[1]) >= sizeof(local.sun_path) ||
      inet_pton(AF_INET, argv[2], &remote.sin_addr) != 1 ||
      !argv[3][0] || strspn(argv[3], "0123456789") != strlen(argv[3])) {
    fprintf(stderr, "Usage: %s UDS_PATH REPLICA_IPV4 PORT\n", argv[0]);
    return SYNC_ARGUMENT;
  }
  long port = strtol(argv[3], NULL, 10);
  if (port < 1 || port > UINT16_MAX)
    return SYNC_ARGUMENT;
  remote.sin_port = htons(port);
  strcpy(local.sun_path, argv[1]);

  struct sigaction action = {.sa_handler = stop};
  sigemptyset(&action.sa_mask);
  if (sigaction(SIGTERM, &action, NULL) || sigaction(SIGINT, &action, NULL))
    return SYNC_THREAD;
  int fd = socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (fd < 0) {
    perror("connect UDS");
    if (fd >= 0)
      close(fd);
    return SYNC_UDS;
  }
  int rc = runSync(fd, local.sun_path, remote, argc == 5 ? argv[4] : NULL, &interrupted);
  close(fd);
  if (rc)
    fprintf(stderr, "kvstore_sync %s:%ld failed (exit %d)\n", argv[2], port, rc);
  return rc;
}
