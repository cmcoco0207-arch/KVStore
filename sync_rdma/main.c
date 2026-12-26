#define _GNU_SOURCE
#include "exitCode.h"
#include "rdma.h"

#include <arpa/inet.h>
#include <endian.h>
#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define CONTROL_BYTES 4096u
#define WAIT_MS 30000
#define ACCEPT_MS 180000

#define SIZE_REQUEST 'S'
#define READY 'R'
#define FIN 'F'
#define DONE 'D' //传输结束

// READY 公告数据区；控制区始终单独投递 RECV。线上字段使用网络字节序。
typedef struct ReadyMessage {
  uint64_t address;
  uint64_t length;
  uint32_t rkey;
  uint32_t type;
} ReadyMessage;
_Static_assert(sizeof(ReadyMessage) == 24, "Invalid READY message layout");

static int snapshotWaitMs(uint64_t size) {
  // 注册、整文件 WRITE 和文件提交都可能超过控制消息的基础超时。
  uint64_t mib = size / (1024 * 1024);
  return mib > (INT_MAX - WAIT_MS) / 1000 ? INT_MAX : WAIT_MS + (int)mib * 1000;
}

static int sendToken(RDMAConnManger *ctx, char token) {
  return sendRDMAData(ctx, &token, 1) == 1 ? EXIT_OK : EXIT_SEND;
}

static int receiveControl(RDMAConnManger *ctx, void *message, size_t length, int timeoutMs) {
  char *data = NULL;
  size_t n = recvRDMAData(ctx, &data, timeoutMs);
  int rc = EXIT_OK;
  if (n == (size_t)-1)
    rc = EXIT_RECEIVE;
  else if (n != length)
    rc = EXIT_PROTOCOL;
  else
    memcpy(message, data, length);
  free(data);
  return rc;
}

static int expectToken(RDMAConnManger *ctx, char token, int timeoutMs) {
  char received;
  int rc = receiveControl(ctx, &received, sizeof(received), timeoutMs);
  if (rc)
    return rc;
  return received == token ? EXIT_OK : EXIT_PROTOCOL;
}

static int sendFile(RDMAConnManger *ctx, FILE *file, uint64_t size) {
  int rc = expectToken(ctx, SIZE_REQUEST, WAIT_MS);
  if (rc)
    return rc;
  uint64_t header = htobe64(size);
  if (sendRDMAData(ctx, (const char *)&header, sizeof(header)) != sizeof(header))
    return EXIT_SEND;

  int timeoutMs = snapshotWaitMs(size);
  if (size) {
    rc = prepareSnapshotRegion(ctx, fileno(file), size, NULL);
    if (rc)
      return rc;
  }
  ReadyMessage ready;
  rc = receiveControl(ctx, &ready, sizeof(ready), timeoutMs);
  if (rc)
    return rc;
  SnapshotRegion target = {.address = be64toh(ready.address), .length = be64toh(ready.length),
                           .rkey = ntohl(ready.rkey)};
  if (ntohl(ready.type) != READY || target.length != size)
    return EXIT_PROTOCOL;
  if (size) {
    rc = writeSnapshotOnce(ctx, &target, timeoutMs);
    if (rc)
      return rc;
  }
  if (sendToken(ctx, FIN))
    return EXIT_SEND;
  return expectToken(ctx, DONE, timeoutMs) ? EXIT_FINAL_ACK : EXIT_OK;
}

static int client(RDMAConnManger *ctx, struct sockaddr_in addr, const char *path) {
  FILE *file = fopen(path, "rb");
  if (!file)
    return EXIT_SOURCE_OPEN;
  struct stat st;
  int rc;
  if (fstat(fileno(file), &st) || !S_ISREG(st.st_mode) || st.st_size < 0)
    rc = EXIT_SOURCE_READ;
  else if (connectRDMA(ctx, addr, WAIT_MS))
    rc = EXIT_CONNECT;
  else
    rc = sendFile(ctx, file, (uint64_t)st.st_size);
  fclose(file);
  return rc;
}

static int receiveFile(RDMAConnManger *ctx, FILE *file) {
  if (sendToken(ctx, SIZE_REQUEST))
    return EXIT_SEND;
  uint64_t header;
  int rc = receiveControl(ctx, &header, sizeof(header), WAIT_MS);
  if (rc)
    return rc;
  uint64_t size = be64toh(header);
  SnapshotRegion target = {0};
  if (size) {
    rc = prepareSnapshotRegion(ctx, -1, size, &target);
    if (rc)
      return rc;
  }
  ReadyMessage ready = {.address = htobe64(target.address), .length = htobe64(target.length),
                        .rkey = htonl(target.rkey), .type = htonl(READY)};
  if (sendRDMAData(ctx, (const char *)&ready, sizeof(ready)) != sizeof(ready))
    return EXIT_SEND;
  rc = expectToken(ctx, FIN, snapshotWaitMs(size));
  if (rc)
    return rc;
  if (size && fwrite((const void *)(uintptr_t)target.address, 1, (size_t)size, file) != size)
    return EXIT_TARGET_WRITE;
  return EXIT_OK;
}

static int server(RDMAConnManger *ctx, struct sockaddr_in addr, const char *path) {
  char *temporary;
  if (asprintf(&temporary, "%s.part.XXXXXX", path) < 0)
    return EXIT_MEMORY;
  int fd = mkstemp(temporary);
  if (fd < 0) {
    free(temporary);
    return EXIT_TARGET_OPEN;
  }
  FILE *file = fdopen(fd, "wb");
  int rc;
  uint16_t port;
  if (!file) {
    close(fd);
    rc = EXIT_TARGET_OPEN;
  } else {
    if (listenRDMA(ctx, addr, &port))
      rc = EXIT_LISTEN;
    else if (acceptRDMA(ctx, ACCEPT_MS))
      rc = EXIT_ACCEPT;
    else
      rc = receiveFile(ctx, file);
    if (fclose(file) && !rc)
      rc = EXIT_TARGET_WRITE;
  }
  if (!rc && rename(temporary, path))
    rc = EXIT_TARGET_COMMIT;
  if (rc)
    unlink(temporary);
  free(temporary);
  if (!rc && sendToken(ctx, DONE))
    rc = EXIT_FINAL_ACK;
  return rc;
}

int main(int argc, char **argv) {
  if (argc == 2 && !strcmp(argv[1], "check"))
    return checkRDMAAvailable() ? EXIT_RDMA_INIT : EXIT_OK;
  if (argc != 5 || (strcmp(argv[1], "server") && strcmp(argv[1], "client"))) {
    fprintf(stderr, "Usage: %s server|client FILE IPv4 PORT\n", argv[0]);
    return EXIT_ARGUMENT;
  }
  struct sockaddr_in addr = {.sin_family = AF_INET};
  char *end;
  errno = 0;
  long port = strtol(argv[4], &end, 10);
  if (!argv[2][0] || !argv[4][0] || strspn(argv[4], "0123456789") != strlen(argv[4]) ||
      errno || *end || port < 1 || port > UINT16_MAX || inet_pton(AF_INET, argv[3], &addr.sin_addr) != 1)
    return EXIT_ARGUMENT;
  addr.sin_port = htons((uint16_t)port);
  RDMAConnManger ctx = {.bufferCapacity = CONTROL_BYTES};
  int rc = EXIT_RDMA_INIT;
  if (!initRDMAContext(&ctx)) {
    if (strcmp(argv[1], "server") == 0)
      rc = server(&ctx, addr, argv[2]);
    else
      rc = client(&ctx, addr, argv[2]);
  }
  if (destroyRDMAContext(&ctx) && !rc)
    rc = EXIT_RDMA_CLEANUP;
  if (rc)
    fprintf(stderr, "%s: file transfer failed (exit %d)\n", argv[1], rc);
  return rc;
}
