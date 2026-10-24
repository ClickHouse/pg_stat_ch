// getsockopt(TCP_INFO) reader for per-query client egress.  See net_bytes.h.
#include "postgres.h"

#include "hooks/net_bytes.h"

#include "miscadmin.h"
#include "libpq/libpq-be.h"

// TCP_INFO egress counters (tcpi_bytes_sent/tcpi_bytes_retrans) are a Linux
// feature.  Elsewhere this reader reports valid=false and the extension runs
// reporting zero egress.
//
// We can't include <linux/tcp.h> for the modern struct tcp_info: Postgres
// already pulls in glibc's <netinet/tcp.h> and the two definitions collide.
// glibc's own struct tcp_info is frozen at a layout predating these fields.
// So we define a private struct matching the kernel UAPI layout up through
// tcpi_bytes_retrans and read into it.  The offset asserts below lock the
// layout to the kernel ABI; a transcription slip fails the build instead of
// silently returning garbage.
#if defined(__linux__)
#include <sys/socket.h>
#include <netinet/in.h>  // IPPROTO_TCP
#include <netinet/tcp.h>  // TCP_INFO
#define PSCH_HAVE_TCP_INFO 1

typedef unsigned char psch_u8;
typedef uint16 psch_u16;
typedef uint32 psch_u32;
typedef uint64 psch_u64;

// Kernel's struct tcp_info prefix, through tcpi_bytes_retrans (Linux >= 4.19).
struct psch_tcp_info {
  psch_u8 tcpi_state;
  psch_u8 tcpi_ca_state;
  psch_u8 tcpi_retransmits;
  psch_u8 tcpi_probes;
  psch_u8 tcpi_backoff;
  psch_u8 tcpi_options;
  psch_u8 tcpi_wscale;            // snd_wscale:4 | rcv_wscale:4
  psch_u8 tcpi_delivery_flags;    // app_limited:1 | fastopen_client_fail:2

  psch_u32 tcpi_rto;
  psch_u32 tcpi_ato;
  psch_u32 tcpi_snd_mss;
  psch_u32 tcpi_rcv_mss;

  psch_u32 tcpi_unacked;
  psch_u32 tcpi_sacked;
  psch_u32 tcpi_lost;
  psch_u32 tcpi_retrans;
  psch_u32 tcpi_fackets;

  psch_u32 tcpi_last_data_sent;
  psch_u32 tcpi_last_ack_sent;
  psch_u32 tcpi_last_data_recv;
  psch_u32 tcpi_last_ack_recv;

  psch_u32 tcpi_pmtu;
  psch_u32 tcpi_rcv_ssthresh;
  psch_u32 tcpi_rtt;
  psch_u32 tcpi_rttvar;
  psch_u32 tcpi_snd_ssthresh;
  psch_u32 tcpi_snd_cwnd;
  psch_u32 tcpi_advmss;
  psch_u32 tcpi_reordering;

  psch_u32 tcpi_rcv_rtt;
  psch_u32 tcpi_rcv_space;

  psch_u32 tcpi_total_retrans;

  psch_u64 tcpi_pacing_rate;
  psch_u64 tcpi_max_pacing_rate;
  psch_u64 tcpi_bytes_acked;
  psch_u64 tcpi_bytes_received;
  psch_u32 tcpi_segs_out;
  psch_u32 tcpi_segs_in;

  psch_u32 tcpi_notsent_bytes;
  psch_u32 tcpi_min_rtt;
  psch_u32 tcpi_data_segs_in;
  psch_u32 tcpi_data_segs_out;

  psch_u64 tcpi_delivery_rate;

  psch_u64 tcpi_busy_time;
  psch_u64 tcpi_rwnd_limited;
  psch_u64 tcpi_sndbuf_limited;

  psch_u32 tcpi_delivered;
  psch_u32 tcpi_delivered_ce;

  psch_u64 tcpi_bytes_sent;
  psch_u64 tcpi_bytes_retrans;
};

// Lock the two fields we read to their kernel ABI offsets (LP64).
StaticAssertDecl(offsetof(struct psch_tcp_info, tcpi_bytes_sent) == 200,
                 "psch_tcp_info layout drifted from kernel ABI (bytes_sent)");
StaticAssertDecl(offsetof(struct psch_tcp_info, tcpi_bytes_retrans) == 208,
                 "psch_tcp_info layout drifted from kernel ABI (bytes_retrans)");
#endif

void PschGetNetBytes(NetBytes* out) {
  out->bytes_sent = 0;
  out->bytes_retrans = 0;
  out->valid = false;

#ifdef PSCH_HAVE_TCP_INFO
  // No client socket: background workers, parallel workers, autovacuum.
  if (MyProcPort == NULL || MyProcPort->sock == PGINVALID_SOCKET) {
    return;
  }

  struct psch_tcp_info info;
  socklen_t len = sizeof(info);
  if (getsockopt(MyProcPort->sock, IPPROTO_TCP, TCP_INFO, &info, &len) != 0) {
    return;
  }

  // Pre-4.19 kernels fill a struct that stops short of tcpi_bytes_retrans;
  // requiring the kernel to have written through it avoids reading stack.
  const socklen_t need =
      offsetof(struct psch_tcp_info, tcpi_bytes_retrans) + sizeof(info.tcpi_bytes_retrans);
  if (len < need) {
    return;
  }

  out->bytes_sent = info.tcpi_bytes_sent;
  out->bytes_retrans = info.tcpi_bytes_retrans;
  out->valid = true;
#endif
}
