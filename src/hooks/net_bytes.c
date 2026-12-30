// Per-backend client egress counters.  See net_bytes.h.
#include "postgres.h"

#include "hooks/net_bytes.h"

#include "miscadmin.h"
#include "libpq/libpq-be.h"

#include "hooks/tcp_info.h"

void PschGetNetBytes(NetBytes* out) {
  out->bytes_sent = 0;
  out->bytes_retrans = 0;
  out->valid = false;

  // No client socket: background workers, parallel workers, autovacuum.
  if (MyProcPort == NULL || MyProcPort->sock == PGINVALID_SOCKET) {
    return;
  }

  const int family = MyProcPort->raddr.addr.ss_family;
  if (family != AF_INET && family != AF_INET6) {
    return;
  }

  uint64_t sent;
  uint64_t retrans;
  if (!PschReadTcpSendBytes(MyProcPort->sock, &sent, &retrans)) {
    return;
  }

  out->bytes_sent = sent;
  out->bytes_retrans = retrans;
  out->valid = true;
}
