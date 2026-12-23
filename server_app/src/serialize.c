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
	int failed = ferror(fileP);
	if (fclose(fileP) != 0 || failed)
		return -3;
	return 0;
}

int serializeArrayIn(char* buffer, size_t bufferSize, SerializeBufferInfor* bufferInfor)
{
	const size_t headerSize = 2 + 2 * sizeof(int) + sizeof(uint) + 16 * sizeof(int);
	if (bufferInfor == NULL || buffer == NULL || bufferSize < headerSize)
		return -1;
	if (memcmp(buffer, "KV", 2) != 0)
		return -2;

	size_t offset = 2;
	int fileVersion = 0;
	memcpy(&fileVersion, buffer + offset, sizeof(fileVersion));
	offset += sizeof(fileVersion);
	if (fileVersion != serializeVersion)
		return -2;

	SerializeBufferInfor parsed = {};
	int errorCode = -3;
	memcpy(&parsed.version, buffer + offset, sizeof(parsed.version));
	offset += sizeof(parsed.version);
	memcpy(&parsed.count, buffer + offset, sizeof(parsed.count));
	offset += sizeof(parsed.count) + 16 * sizeof(int);

	// 每条记录至少包含 key 和 value 的两个 size_t 长度字段。
	if (parsed.count > (bufferSize - offset) / (2 * sizeof(size_t)))
		return -3;
	if (parsed.count != 0) {
		parsed.keys = (CharP*)kvs_malloc(sizeof(CharP) * parsed.count);
		if (parsed.keys != NULL)
			memset(parsed.keys, 0, sizeof(CharP) * parsed.count);
		parsed.values = (CharP*)kvs_malloc(sizeof(CharP) * parsed.count);
		if (parsed.values != NULL)
			memset(parsed.values, 0, sizeof(CharP) * parsed.count);
		if (parsed.keys == NULL || parsed.values == NULL)
			goto allocation_failed;
	}

	for (uint i = 0; i < parsed.count; i++) {
		CharP* keyP = &parsed.keys[i];
		CharP* valueP = &parsed.values[i];
		if (bufferSize - offset < sizeof(size_t))
			goto invalid_data;
		memcpy(&keyP->length, buffer + offset, sizeof(size_t));
		offset += sizeof(size_t);
		if (keyP->length == SIZE_MAX || keyP->length > bufferSize - offset)
			goto invalid_data;
		if (keyP->length != 0) {
			keyP->buffer = (char*)kvs_malloc(keyP->length);
			if (keyP->buffer == NULL)
				goto allocation_failed;
			memcpy(keyP->buffer, buffer + offset, keyP->length);
		}
		offset += keyP->length;

		if (bufferSize - offset < sizeof(size_t))
			goto invalid_data;
		memcpy(&valueP->length, buffer + offset, sizeof(size_t));
		offset += sizeof(size_t);
		if (valueP->length == SIZE_MAX || valueP->length > bufferSize - offset)
			goto invalid_data;
		if (valueP->length != 0) {
			valueP->buffer = (char*)kvs_malloc(valueP->length);
			if (valueP->buffer == NULL)
				goto allocation_failed;
			memcpy(valueP->buffer, buffer + offset, valueP->length);
		}
		offset += valueP->length;
	}

	*bufferInfor = parsed;
	return 0;

invalid_data:
	goto cleanup;
allocation_failed:
	errorCode = -4;
cleanup:
	for (uint i = 0; i < parsed.count; i++) {
		if (parsed.keys != NULL)
			destroyChar(&parsed.keys[i]);
		if (parsed.values != NULL)
			destroyChar(&parsed.values[i]);
	}
	kvs_free(parsed.keys);
	kvs_free(parsed.values);
	return errorCode;
}

