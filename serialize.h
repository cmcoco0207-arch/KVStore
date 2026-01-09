#pragma once
#include "base.h"

typedef struct SerializeBufferInfor
{
	int version;
	uint count;
	CharP* key;
	CharP* value;

}SerializeBufferInfor;


int serializeArrayOut(char* fileName, SerializeBufferInfor* bufferInfor);

int serializeArrayIn(char* fileName, SerializeBufferInfor* bufferInfor);