// Reads a TCP socket's running send totals from the kernel.  Free of Postgres
// headers on purpose; see tcp_info.c for why.
#ifndef PG_STAT_CH_SRC_HOOKS_TCP_INFO_H_
#define PG_STAT_CH_SRC_HOOKS_TCP_INFO_H_

#include <stdbool.h>
#include <stdint.h>

#ifdef __cplusplus
extern "C" {
#endif

// Fills *bytes_sent and *bytes_retrans from getsockopt(TCP_INFO) on fd.
// Returns false, leaving the outputs untouched, when not on Linux, when the
// call fails, or when the running kernel predates these fields (Linux < 4.19).
bool PschReadTcpSendBytes(int fd, uint64_t* bytes_sent, uint64_t* bytes_retrans);

#ifdef __cplusplus
}
#endif

#endif  // PG_STAT_CH_SRC_HOOKS_TCP_INFO_H_
