#pragma once

#include <arpa/inet.h>

int listener_init(const struct sockaddr_in* socket_addr_in, int backlog);
