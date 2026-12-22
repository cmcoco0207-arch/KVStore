#pragma once

#include <netinet/in.h>
#include <signal.h>
#include <stddef.h>

#define SYNC_OK        0
#define SYNC_ARGUMENT  1
#define SYNC_UDS       2
#define SYNC_BPF       3
#define SYNC_CAPTURE   4
#define SYNC_MEMORY    5
#define SYNC_THREAD    6
#define SYNC_CONNECT   7
#define SYNC_STREAM    8
#define SYNC_REPLY     9

int runSync(int udsFd, const char *path, struct sockaddr_in replica, const char *session, volatile sig_atomic_t *interrupted);
