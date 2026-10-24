#include <stdint.h>
#include <unistd.h>
#include <string.h>
#include <errno.h>
#include <netinet/in.h>
#include <netinet/tcp.h>

#include "listener.h"

int listener_init(uint16_t port, int backlog) {
  int result;

  struct sockaddr_in socket_addr_in;
  const struct sockaddr* socket_addr = (const struct sockaddr*)&socket_addr_in;
  memset(&socket_addr_in, 0, sizeof(struct sockaddr_in));
  socket_addr_in.sin_family = AF_INET;
  socket_addr_in.sin_port = htons(port);
  socket_addr_in.sin_addr.s_addr = htonl(INADDR_ANY);

  int socket_flags = SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC;
  int socket_fd = socket(AF_INET, socket_flags, 0);
  if(socket_fd == -1) return -1;

  int opt = 1;
  result = setsockopt(socket_fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
  if(result < 0) goto error;
  result = setsockopt(socket_fd, SOL_SOCKET, SO_REUSEPORT, &opt, sizeof(opt));
  if(result < 0) goto error;
  result = setsockopt(socket_fd, SOL_SOCKET, SO_KEEPALIVE, &opt, sizeof(opt));
  if(result < 0) goto error;
  result = setsockopt(socket_fd, IPPROTO_TCP, TCP_NODELAY, &opt, sizeof(opt));
  if(result < 0) goto error;
  int opt2 = 5;
  setsockopt(socket_fd, IPPROTO_TCP, TCP_DEFER_ACCEPT, &opt2, sizeof(opt2));

  result = bind(socket_fd, socket_addr, sizeof(struct sockaddr_in));
  if(result < 0) goto error;

  result = listen(socket_fd, backlog); 
  if(result < 0) goto error;

  return socket_fd;
 
  error:
    int errno_tmp = errno;
    close(socket_fd);
    errno = errno_tmp;
    return -1;
}
