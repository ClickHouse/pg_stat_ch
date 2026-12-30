// getsockopt(TCP_INFO) wrapper.  See tcp_info.h.
//
// This file includes no Postgres headers on purpose.  The counters we need,
// tcpi_bytes_sent and tcpi_bytes_retrans, only exist in the kernel's struct
// tcp_info from <linux/tcp.h>.  glibc's <netinet/tcp.h> has an older, shorter
// struct with the same name, and the two headers can't be included together.
// Postgres's libpq/libpq-be.h includes <netinet/tcp.h>, so the call lives here
// and the caller passes in the socket.
#include "hooks/tcp_info.h"

#ifdef PSCH_HAVE_TCP_SEND_COUNTERS
#include <stddef.h>
#include <sys/socket.h>
#include <netinet/in.h>  // IPPROTO_TCP
#include <linux/tcp.h>   // TCP_INFO, struct tcp_info (needs Linux >= 4.19 headers)
#endif

bool PschReadTcpSendBytes(int fd, uint64_t* bytes_sent, uint64_t* bytes_retrans) {
#ifdef PSCH_HAVE_TCP_SEND_COUNTERS
  struct tcp_info info;
  socklen_t len = sizeof(info);
  if (getsockopt(fd, IPPROTO_TCP, TCP_INFO, &info, &len) != 0) {
    return false;
  }

  // A kernel older than the headers we built against fills a shorter struct;
  // requiring it to have written through tcpi_bytes_retrans avoids reading
  // uninitialized stack.
  const socklen_t need =
      offsetof(struct tcp_info, tcpi_bytes_retrans) + sizeof(info.tcpi_bytes_retrans);
  if (len < need) {
    return false;
  }

  *bytes_sent = info.tcpi_bytes_sent;
  *bytes_retrans = info.tcpi_bytes_retrans;
  return true;
#else
  (void)fd;
  (void)bytes_sent;
  (void)bytes_retrans;
  return false;
#endif
}
