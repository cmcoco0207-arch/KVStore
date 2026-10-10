#include "../include/serialize.h"
#include<stdlib.h>
#include <stdio.h>

int serializeVersion = 1;

void mallocBufferInfor(SerializeBufferInfor* bufferInfor)
{
	if (bufferInfor == NULL
		|| bufferInfor->count == 0)
	{
		return;
	}
	bufferInfor->keys = (CharP*)kvs_malloc(sizeof(CharP) * bufferInfor->count);
	bufferInfor->values = (CharP*)kvs_malloc(sizeof(CharP) * bufferInfor->count);
}

void freeBufferInfor(SerializeBufferInfor* bufferInfor)
{
	if (bufferInfor == NULL
		|| bufferInfor->count == 0)
	{
		return;
	}
	kvs_free(bufferInfor->keys);
	kvs_free(bufferInfor->values);
	bufferInfor->keys = NULL;
	bufferInfor->values = NULL;
}

int serializeArrayOut(char* fileName, SerializeBufferInfor* bufferInfor)
{
	if (bufferInfor == NULL
		|| fileName == NULL)
	{
		return -1;
	}
	uint count = bufferInfor->count;
	if (count == 0)
	{
		return -2;
	}
	FILE* fileP = fopen(fileName, "wb");
	if (fileP == NULL)
	{
		return -3;
	}
	/*
	* 2 KV
	* 4 serializeVersion
	* 4 SerializeBuffer::version
	* 4 SerializeBuffer::count
	* Key
	* Value
	*/
	fwrite("KV", 2, 1, fileP);
	fwrite(&serializeVersion, sizeof(serializeVersion), 1, fileP);
	fwrite(&bufferInfor->version, sizeof(bufferInfor->version), 1, fileP);
	fwrite(&count, sizeof(count), 1, fileP);

	int zeros[16] = { 0 };
	fwrite(zeros, sizeof(int), 16, fileP);

	for (uint i = 0; i < count; i++)
	{
		CharP* keyP = &bufferInfor->keys[i];
		CharP* valueP = &bufferInfor->values[i];
		fwrite(&keyP->length, sizeof(size_t), 1, fileP);
		fwrite(keyP->buffer, keyP->length, 1, fileP);
		fwrite(&valueP->length, sizeof(size_t), 1, fileP);
		fwrite(valueP->buffer, valueP->length, 1, fileP);
	}
	fclose(fileP);

	return 0;
}

int serializeArrayIn(char* buffer, size_t bufferSize, SerializeBufferInfor* bufferInfor)
{
	if (bufferInfor == NULL
		|| buffer == NULL
		|| bufferSize <= 78)//ͷ����
		return -1;

	if (strncmp(buffer, "KV", 2) != 0)
		return -2;
	size_t offset = 0;
	offset += 2;

	int serVersion = *(int*)(buffer + offset);
	offset += sizeof(int);

	bufferInfor->version = *(int*)(buffer + offset);
	offset += sizeof(int);

	uint count = *(uint*)(buffer + offset);
	offset += sizeof(uint);

	offset += 64;//���ó���

	bufferInfor->count = count;
	bufferInfor->keys = (CharP*)kvs_malloc(sizeof(CharP) * count);
	bufferInfor->values = (CharP*)kvs_malloc(sizeof(CharP) * count);
	for (uint i = 0; i < count; i++)
	{
		CharP* keyP = &bufferInfor->keys[i];
		CharP* valueP = &bufferInfor->values[i];

		keyP->length = *(size_t*)(buffer + offset);
		offset += sizeof(size_t);
		if (offset >= bufferSize)
			return -3;

		keyP->buffer = (char*)kvs_malloc(keyP->length);
		memcpy(keyP->buffer, buffer + offset, keyP->length);
		offset += keyP->length;
		if (offset >= bufferSize)
			return -3;


		valueP->length = *(size_t*)(buffer + offset);
		offset += sizeof(size_t);
		if (offset >= bufferSize)
			return -3;

		valueP->buffer = (char*)kvs_malloc(valueP->length);
		memcpy(valueP->buffer, buffer + offset, valueP->length);
		offset += valueP->length;
		if (offset >= bufferSize)
			return -3;
		if (keyP->length == 0
			|| keyP->length == -1
			|| valueP->length == 0
			|| valueP->length == -1)
		{
			printf("error len\n");
		}
	}
	return 0;
}

