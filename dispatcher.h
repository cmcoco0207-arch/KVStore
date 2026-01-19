#pragma once
#include "reactor.c"
#include "protocol.h"

typedef CharP(*EventInputCB)(ProtocolCMD*);


int msgInputCB(int key, CharP* msg, char** response, int* replyLen);
void registerEventInputCB(EventInputCB cb);

void createDispatcher();
void destroyDispatcher();