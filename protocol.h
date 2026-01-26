#pragma once
typedef enum CMDType
{
	eNone = 0,
	eCmdSet,
	eCmdGet,
	eCmdDel,
	eCmdMod,
	eCmdExist,
	eCmdReply,
	eCmdClose,
	eCmdError
}CMDType;

typedef enum Error
{
	eFormatError = -100,
	eLengthError
}Error;

typedef struct ProtocolCMD
{
	CMDType type;//uint8_t
	int keyLen;
	char* key;
	int valueLen;
	char* value;
}ProtocolCMD;
typedef struct Protocol
{
	int header;
	short versions;
	short cmdCount;
	int cmdBinaryLen;
	ProtocolCMD* pCmd;
}Protocol;

int analysisProtocol(char* msg, int msgLen, Protocol* protocol, int* usedLen);

int serializeProtocol(Protocol* protocol, char** msg, int* msgLen);

//初始化cmd头部的描述
int initProtocol(Protocol* protocol, short cmdCount);

int serializeProtocolCMD(ProtocolCMD* cmd, char** msg, int* msgLen);

//return used len
int analysisProtocolCMD(char* msg, int msgLen, ProtocolCMD* cmd);