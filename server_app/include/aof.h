#pragma once

#define _GNU_SOURCE
#include <stdatomic.h>
#include <signal.h>
#include <liburing.h>
#include <pthread.h>

#include "base.h"

typedef struct AOFLog
{
	char* buffer;
	size_t size;
}AOFLog;

// Gemini
typedef struct AOFQueue
{
	size_t capacity;        
	size_t mask;     
	struct AOFLog* buffer;   

	
	_Alignas(64) _Atomic size_t tail; 
	_Alignas(64) _Atomic size_t head; 
}AOFQueue;

typedef struct AOFTool
{
	AOFQueue aofQueue;
	pthread_t thread;
	struct io_uring ring;
	int logFd;
	pthread_cond_t cond;  
	pthread_mutex_t mutex;
	int flag;
}AOFTool;

int creatAOFTool(AOFTool* aofTool, char* fileName, size_t queueSize);
void destroyAOFTool(AOFTool* aofTool);

void appendLog(AOFTool* aofTool, AOFLog* log);
