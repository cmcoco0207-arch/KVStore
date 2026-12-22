#define _GNU_SOURCE
#include "exitCode.h"
#include "rdma.h"

#include <arpa/inet.h>
#include <endian.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define CHUNK_SIZE (1024u * 1024u)
#define WAIT_MS 30000
#define ACCEPT_MS 180000

#define NEXT 'N' //对端可继续发送
#define DONE 'D' //传输结束

static int sendToken(RDMAConnManger *ctx, char token) {
  return sendRDMAData(ctx, &token, 1) == 1 ? EXIT_OK : EXIT_SEND;
}

static int expectToken(RDMAConnManger *ctx, char token) {
  char *data = NULL;
  size_t n = recvRDMAData(ctx, &data, WAIT_MS);
  int rc = EXIT_OK;
  if (n == (size_t)-1)
    rc = EXIT_RECEIVE;
  else if (n != 1 || data[0] != token)
    rc = EXIT_PROTOCOL;
  free(data);
  return rc;
}

static int sendFile(RDMAConnManger *ctx, FILE *file, uint64_t size) {
  int rc = expectToken(ctx, NEXT);
  if (rc)
    return rc;
  uint64_t header = htobe64(size);
  if (sendRDMAData(ctx, (const char *)&header, sizeof(header)) != sizeof(header))
    return EXIT_SEND;

  char *chunk = size ? malloc(ctx->bufferCapacity) : NULL;
  if (size && !chunk)
    return EXIT_MEMORY;
  while (size) {
    rc = expectToken(ctx, NEXT);
    if (rc)
      break;
    size_t n = size < ctx->bufferCapacity ? (size_t)size : ctx->bufferCapacity;
    if (fread(chunk, 1, n, file) != n) {
      rc = EXIT_SOURCE_READ;
      break;
    }
    if (sendRDMAData(ctx, chunk, n) != n) {
      rc = EXIT_SEND;
      break;
    }
    size -= n;
  }
  free(chunk);
  if (!rc && expectToken(ctx, DONE))
    rc = EXIT_FINAL_ACK;
  return rc;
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
  if (sendToken(ctx, NEXT))
    return EXIT_SEND;
  char *data = NULL;
  size_t n = recvRDMAData(ctx, &data, WAIT_MS);
  uint64_t header;
  if (n != sizeof(header)) {
    free(data);
    return n == (size_t)-1 ? EXIT_RECEIVE : EXIT_PROTOCOL;
  }
  memcpy(&header, data, sizeof(header));
  free(data);
  uint64_t remaining = be64toh(header);
  while (remaining) {
    if (sendToken(ctx, NEXT))
      return EXIT_SEND;
    n = recvRDMAData(ctx, &data, WAIT_MS);
    if (n == (size_t)-1)
      return EXIT_RECEIVE;
    if (!n || n > remaining) {
      free(data);
      return EXIT_PROTOCOL;
    }
    size_t written = fwrite(data, 1, n, file);
    free(data);
    if (written != n)
      return EXIT_TARGET_WRITE;
    remaining -= n;
  }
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
  RDMAConnManger ctx = {.bufferCapacity = CHUNK_SIZE};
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
