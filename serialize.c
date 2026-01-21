#include "serialize.h"
#include<stdlib.h>
int serializeVersion = 1;

void mallocBufferInfor(SerializeBufferInfor* bufferInfor)
{
	if (bufferInfor == NULL
		|| bufferInfor->count == 0)
	{
		return;
	}
	bufferInfor->keys = (CharP*)malloc(sizeof(CharP) * bufferInfor->count);
	bufferInfor->values = (CharP*)malloc(sizeof(CharP) * bufferInfor->count);
}

void freeBufferInfor(SerializeBufferInfor* bufferInfor)
{
	if (bufferInfor == NULL
		|| bufferInfor->count == 0)
	{
		return;
	}
	free(bufferInfor->keys);
	free(bufferInfor->values);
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
	/*串化文件结构
	* 2 KV
	* 4 serializeVersion
	* 4 SerializeBuffer::version
	* 4 SerializeBuffer::count
	* 64 备用字节
	* //循环count次下部分
	* 4 Key长度
	* Key
	* 4 Value长度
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
		fwrite(&keyP->length, sizeof(uint), 1, fileP);
		fwrite(keyP->buffer, keyP->length, 1, fileP);
		fwrite(&valueP->length, sizeof(uint), 1, fileP);
		fwrite(valueP->buffer, valueP->length, 1, fileP);
	}
	fclose(fileP);

	return 0;
}

int serializeArrayIn(char* fileName, SerializeBufferInfor* bufferInfor)
{
	if (bufferInfor == NULL
		|| fileName == NULL)
	{
		return -1;
	}

	FILE* fileP = fopen(fileName, "rb");
	if (fileP == NULL)
	{
		return -2;
	}

	{
		char header[3] = {};
		size_t res = fread(header, 1, 2, fileP);
		if (res != 2
			|| strcmp(header, "KV"))
		{
			fclose(fileP); 
			return -3;
		}
	}
	int serVersion = 0;
	size_t res = fread(&serVersion, 1, sizeof(int), fileP);
	if (res != sizeof(int))
	{
		return -4;
	}
	res = fread(&bufferInfor->version, 1, sizeof(int), fileP);
	if (res != sizeof(int))
	{
		fclose(fileP); 
		return -4;
	}

	uint count = 0;
	res = fread(&count, 1, sizeof(count), fileP);
	if (res != sizeof(count)
		|| count == 0)
	{
		fclose(fileP); 
		return -4;
	}

	{
		char backupBuffer[64] = {  };
		res = fread(backupBuffer, 1, 64, fileP);
		if (res != 64)
		{
			fclose(fileP);
			return -4;
		}
	}
	bufferInfor->count = count;
	bufferInfor->keys = (CharP*)malloc(sizeof(CharP) * count);
	bufferInfor->values = (CharP*)malloc(sizeof(CharP) * count);
	for (uint i = 0; i < count; i++)
	{
		CharP* keyP = &bufferInfor->keys[i];
		CharP* valueP = &bufferInfor->values[i];
		res = fread(&keyP->length, 1, sizeof(uint), fileP);
		if (res != sizeof(uint))
		{
			fclose(fileP);
			return -5;
		}
		keyP->buffer = (char*)malloc(keyP->length);
		res = fread(keyP->buffer, 1, keyP->length, fileP);
		if (res != keyP->length)
		{
			fclose(fileP);
			return -5;
		}
		res = fread(&valueP->length, 1, sizeof(uint), fileP);
		if (res != sizeof(uint))
		{
			fclose(fileP);
			return -5;
		}
		valueP->buffer = (char*)malloc(valueP->length);
		res = fread(valueP->buffer, 1, valueP->length, fileP);
		if (res != valueP->length)
		{
			fclose(fileP);
			return -5;
		}
	}
	fclose(fileP);
	return 0;
}
