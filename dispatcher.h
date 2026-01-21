#pragma once
#include "protocol.h"
#include"base.h"

typedef int(*EventInputCB)(ProtocolCMD*,CharP*);


int msgInputCB(int key, CharP* msg, char** response, int* replyLen);
void registerEventInputCB(EventInputCB cb);

void createDispatcher();
void destroyDispatcher();