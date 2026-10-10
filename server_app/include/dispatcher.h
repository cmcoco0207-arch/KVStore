#pragma once
#include "protocol.h"
#include "resp.h"
#include"base.h"

// kvstore 直接把执行结果填进回复 Resp，dispatcher 只负责序列化
typedef int(*EventInputCB)(ProtocolCMD*,Resp*);


int msgInputCB(int key, CharP* msg, char** response, int* replyLen);
void registerEventInputCB(EventInputCB cb);


int respToCMD(Resp *resp, ProtocolCMD *cmd);
void createDispatcher();
void destroyDispatcher();