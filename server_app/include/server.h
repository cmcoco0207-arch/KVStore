
#define BUFFER_LENGTH		1024 *100

typedef int (*RCALLBACK)(int fd);

typedef struct RWBuffer
{
	char *buffer;
	int len;
	struct RWBuffer* next;
}RWBuffer;


struct conn {
	int fd;

	char rbuffer[BUFFER_LENGTH];
	int rlength;

	RWBuffer* wBuffer;
	int wSumLen;//待发送的总长

	RCALLBACK send_callback;

	union {
		RCALLBACK recv_callback;
		RCALLBACK accept_callback;
	} r_action;

};


