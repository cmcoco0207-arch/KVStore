#pragma once
#include <stddef.h>
#include <sys/types.h>

int initBPF(pid_t pid, int (*callback)(void *, void *, size_t));
int pollCapture(void);
void destroyBPF(void);
