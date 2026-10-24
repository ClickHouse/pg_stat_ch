// Per-backend client-socket egress counters, read from the kernel via
// getsockopt(TCP_INFO).  Linux-only; on other platforms or old kernels the
// reader reports valid=false and the caller treats the numbers as zero.
#ifndef PG_STAT_CH_SRC_HOOKS_NET_BYTES_H_
#define PG_STAT_CH_SRC_HOOKS_NET_BYTES_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "postgres.h"

typedef struct NetBytes {
  // Cumulative wire octets sent on the client socket (post-TLS, incl.
  // retransmits).  Zero when valid is false.
  uint64 bytes_sent;
  uint64 bytes_retrans;
  bool valid;
} NetBytes;

// Snapshot the current backend's client-socket counters into *out.  Sets
// out->valid = false (and zeroes the counters) when there is no client socket
// or the platform/kernel can't supply the fields.
void PschGetNetBytes(NetBytes* out);

#ifdef __cplusplus
}
#endif

#endif  // PG_STAT_CH_SRC_HOOKS_NET_BYTES_H_
