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

//不会释放Key Value中的堆区
void freeBufferInfor(SerializeBufferInfor* bufferInfor);


int serializeArrayOut(char* fileName, SerializeBufferInfor* bufferInfor);

int serializeArrayIn(char* buffer, size_t bufferSize, SerializeBufferInfor* bufferInfor);
//int serializeArrayInFromBuffer(char* buffer, size_t bufferSize, SerializeBufferInfor* bufferInfor);