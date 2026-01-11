#pragma once
#include "base.h"

typedef struct SerializeBufferInfor
{
	int version;
	uint count;
	CharP* keys;
	CharP* values;

}SerializeBufferInfor;

//统一堆的管理
void mallocBufferInfor(SerializeBufferInfor* bufferInfor);
void freeBufferInfor(SerializeBufferInfor* bufferInfor);


int serializeArrayOut(char* fileName, SerializeBufferInfor* bufferInfor);

int serializeArrayIn(char* fileName, SerializeBufferInfor* bufferInfor);