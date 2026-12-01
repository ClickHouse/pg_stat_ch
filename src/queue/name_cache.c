// Bgworker cache of database and role names keyed by oid

#include "postgres.h"

#include "access/xact.h"
#include "commands/dbcommands.h"
#include "miscadmin.h"
#include "utils/hsearch.h"
#include "utils/inval.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"

#include "compat.h"
#include "queue/name_cache.h"
#include "queue/shmem.h"

typedef struct PschCachedName {
  Oid oid;  // hash key
  char name[NAMEDATALEN];
} PschCachedName;

static HTAB* db_names = NULL;
static HTAB* role_names = NULL;
static bool db_names_stale = false;
static bool role_names_stale = false;

// Also called with hashvalue 0 on sinval queue overflow
static void MarkStale(Datum arg, PschSysCacheId cacheid pg_attribute_unused(),
                      uint32 hashvalue pg_attribute_unused()) {
  *(bool*)DatumGetPointer(arg) = true;
}

static HTAB* CreateNames(const char* name) {
  HASHCTL ctl = {.keysize = sizeof(Oid), .entrysize = sizeof(PschCachedName)};
  return hash_create(name, 64, &ctl, HASH_ELEM | HASH_BLOBS);
}

static void ClearIfStale(HTAB* names, bool* stale) {
  if (!*stale) {
    return;
  }
  // Clear first so inval during later lookups marks stale again
  *stale = false;
  HASH_SEQ_STATUS scan;
  hash_seq_init(&scan, names);
  const PschCachedName* entry;
  while ((entry = hash_seq_search(&scan)) != NULL) {
    hash_search(names, &entry->oid, HASH_REMOVE, NULL);
  }
}

// Lookup before insert, so a throwing lookup leaves no half-filled entry
static void CacheName(HTAB* names, Oid oid, bool is_role) {
  if (hash_search(names, &oid, HASH_FIND, NULL) != NULL) {
    return;
  }
  const char* name = is_role ? GetUserNameFromId(oid, true) : get_database_name(oid);
  PschCachedName* entry = hash_search(names, &oid, HASH_ENTER, NULL);
  strlcpy(entry->name, name != NULL ? name : "<unknown>", sizeof(entry->name));
}

static void CacheQueuedNames(Oid dbid, Oid userid) {
  // Start applies pending invalidations, so clear stale names before lookups
  if (!IsTransactionState()) {
    StartTransactionCommand();
    ClearIfStale(db_names, &db_names_stale);
    ClearIfStale(role_names, &role_names_stale);
  }
  CacheName(db_names, dbid, false);
  CacheName(role_names, userid, true);
}

void PschNameCacheRefresh(void) {
  // Separate checks, role create may throw after database create succeeds
  if (db_names == NULL) {
    db_names = CreateNames("pg_stat_ch database names");
    CacheRegisterSyscacheCallback(DATABASEOID, MarkStale, PointerGetDatum(&db_names_stale));
  }
  if (role_names == NULL) {
    role_names = CreateNames("pg_stat_ch role names");
    CacheRegisterSyscacheCallback(AUTHOID, MarkStale, PointerGetDatum(&role_names_stale));
  }
  PschVisitQueued(PschEffectiveBatchMax(), CacheQueuedNames);
  if (IsTransactionState()) {
    CommitTransactionCommand();
  }
}

static const char* CachedName(HTAB* names, Oid oid) {
  return ((const PschCachedName*)hash_search(names, &oid, HASH_FIND, NULL))->name;
}

const char* PschDatabaseName(Oid dbid) {
  return CachedName(db_names, dbid);
}

const char* PschRoleName(Oid userid) {
  return CachedName(role_names, userid);
}
