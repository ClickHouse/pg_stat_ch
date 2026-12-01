// Bgworker cache of database and role names keyed by oid
//
// Backends queue only oids, bgworker reads names from shared catalogs
// pg_database and pg_authid. Rename or drop between enqueue and export
// exports new name or "<unknown>". Role not yet committed when bgworker looks
// it up exports "<unknown>" until commit invalidates cached entry
#ifndef PG_STAT_CH_SRC_QUEUE_NAME_CACHE_H_
#define PG_STAT_CH_SRC_QUEUE_NAME_CACHE_H_

#ifdef __cplusplus
extern "C" {
#endif

#include "postgres.h"

// Cache names for next batch of queued events in its own transaction, which
// also applies pending renames and drops. May throw, call outside C++ frames
void PschNameCacheRefresh(void);

// Cached names for oids of event dequeued since last refresh, valid until next
// refresh. Never throw
const char* PschDatabaseName(Oid dbid);
const char* PschRoleName(Oid userid);

#ifdef __cplusplus
}
#endif

#endif  // PG_STAT_CH_SRC_QUEUE_NAME_CACHE_H_
