#pragma once

#include "kvstore.h"

int ntyco_init(unsigned short port, msg_handler handler, void (*onClose)(int));
//自定义对应fd的回调函数
int ntyco_watch_read_fd(int fd, int (*callback)(int));
int ntyco_run();

int ntyco_adopt_connection(int fd);
