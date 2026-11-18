/*
 * Copyright (c) 2009-Present, Redis Ltd.
 * All rights reserved.
 *
 * Copyright (c) 2024-present, Valkey contributors.
 * All rights reserved.
 *
 * Licensed under your choice of (a) the Redis Source Available License 2.0
 * (RSALv2); or (b) the Server Side Public License v1 (SSPLv1); or (c) the
 * GNU Affero General Public License v3 (AGPLv3).
 *
 * Portions of this file are available under BSD3 terms; see REDISCONTRIBUTIONS for more information.
 */

#ifndef __CLUSTER_H
#define __CLUSTER_H

/*-----------------------------------------------------------------------------
 * Redis cluster exported API.
 *----------------------------------------------------------------------------*/

#define CLUSTER_SLOT_MASK_BITS 14 /* Number of bits used for slot id. */
#define CLUSTER_SLOTS (1<<CLUSTER_SLOT_MASK_BITS) /* Total number of slots in cluster mode, which is 16384. */
#define CLUSTER_SLOT_MASK ((unsigned long long)(CLUSTER_SLOTS - 1)) /* Bit mask for slot id stored in LSB. */
#define INVALID_CLUSTER_SLOT (-1) /* Invalid slot number. */
#define CLUSTER_CROSSSLOT  (-2)
#define CLUSTER_OK 0            /* Everything looks ok */
#define CLUSTER_FAIL 1          /* The cluster can't work */
#define CLUSTER_NAMELEN 40      /* sha1 hex length */

/* Redirection errors returned by getNodeByQuery(). */
#define CLUSTER_REDIR_NONE 0          /* Node can serve the request. */
#define CLUSTER_REDIR_CROSS_SLOT 1    /* -CROSSSLOT request. */
#define CLUSTER_REDIR_UNSTABLE 2      /* -TRYAGAIN redirection required */
#define CLUSTER_REDIR_ASK 3           /* -ASK redirection required. */
#define CLUSTER_REDIR_MOVED 4         /* -MOVED redirection required. */
#define CLUSTER_REDIR_DOWN_STATE 5    /* -CLUSTERDOWN, global state. */
#define CLUSTER_REDIR_DOWN_UNBOUND 6  /* -CLUSTERDOWN, unbound slot. */
#define CLUSTER_REDIR_DOWN_RO_STATE 7 /* -CLUSTERDOWN, allow reads. */

typedef struct _clusterNode clusterNode;
struct clusterState;

/* Two-tier slot lock helpers. See clusterState.cluster_topology_lock /
 * slot_locks[] in cluster_legacy.h and PHASE4_PLAN.md for the design.
 *
 * Discipline:
 *   - clusterTopoLockRead / clusterTopoLockWrite acquire the topology lock.
 *   - clusterSlotLockRead(s) / clusterSlotLockWrite(s) acquire the topology
 *     lock in rdlock mode and then the per-slot lock in the requested mode.
 *   - clusterTopoUnlock / clusterSlotUnlock release the locks acquired by
 *     the matching helper. (Use clusterTopoUnlock after a Topo* acquire,
 *     clusterSlotUnlock(s) after a Slot* acquire — they release different
 *     sets of locks.)
 *
 * No-ops when server.cluster is NULL (cluster mode disabled). */
void clusterTopoLockRead(void);
void clusterTopoLockWrite(void);
void clusterTopoUnlock(void);
void clusterSlotLockRead(int slot);
void clusterSlotLockWrite(int slot);
void clusterSlotUnlock(int slot);
/* Variants that skip the global topology rdlock for hot-path callers that
 * only need per-slot mutual exclusion (backpatch worker, lookupKey Path B
 * wrap). See clusterSlotLockWriteNoTopology in cluster_legacy.c for the
 * safety preconditions. */
void clusterSlotLockReadNoTopology(int slot);
int clusterSlotTryLockReadNoTopology(int slot);
void clusterSlotLockWriteNoTopology(int slot);
void clusterSlotUnlockNoTopology(int slot);

/* Phase 4d: cheap dirty-read predicate. Returns 1 iff
 * server.cluster->importing_slots_from[slot] is currently non-NULL — i.e.
 * the recipient backpatch thread may concurrently dbAdd into this slot's
 * keyspace, so main-thread keyspace accessors must take the per-slot lock.
 * Returns 0 in non-cluster mode or out-of-range slot. */
int clusterSlotIsImporting(int slot);
int clusterSlotMergeTouched(int slot);

/* AqRaft recipient tombstones: keys deleted on this node while their slot is in
 * a migration session (MGN_RECP_TXN_START applied, session not yet closed here).
 * A migration merge never installs a tombstoned key, and the GET slot-meta reports
 * it so the client treats this node's nil as final. Thread-safe. */
void rdmaTombstoneAdd(sds key);
int  rdmaTombstoneHas(sds key);
/* Session window, driven by the Raft apply of MGN_RECP_TXN_START / _DONE. */
void rdmaTombstoneSessionStart(int lo, int hi);
void rdmaTombstoneSessionDone(int lo, int hi);
int  rdmaTombstoneSessionIsOpen(int lo, int hi);
/* The recipient leader's replication chains (soft state), carried on
 * AppendEntries by the redisraft module. */
void rdmaChainViewReceive(const char *views);
unsigned long rdmaChainViewSerialize(char *buf, size_t len);
/* Client-request admission (before RedisRaft appends it): 1 if a DEL or
 * read-modify-write must get TRYAGAIN (key's migrated value not merged here yet). */
int  rdmaRejectUnmergedRmw(client *c);

/* Phase 4d: TLS guard. Set to a non-zero count by code that has acquired a
 * slot lock and is about to call into nested code paths that ALSO want to
 * acquire the same slot lock (e.g. lookupKey → dbAddInternal → setExpireByLink
 * chain in db.c; the recipient backpatch thread holding wrlock around rdmaBackpatchSlot
 * which calls dbAdd). Wrapped keyspace accessors check this and skip their
 * own acquire when it is non-zero, avoiding same-thread recursive locking on
 * a non-recursive pthread_rwlock_t. The increment/decrement is the wrap
 * itself's responsibility — see e.g. db.c:dbAddInternal. */
extern __thread int cluster_slot_lock_held_by_thread;

/* ---- Aqueduct slot-state machine (client-side double-read protocol) ----
 *
 * Each slot has a migration state. The state and the peer endpoint are
 * embedded in every GET reply (when server.slot_meta_reply is on) so
 * cooperative clients can maintain their own slot cache and fan reads out
 * to both donor and recipient during MIGRATING — avoiding the MOVED / ASK
 * topology-refresh storm that otherwise stalls workloads for several
 * seconds per migration.
 *
 *   STABLE     — default. Owner serves normally.
 *   MIGRATING  — migration in flight. Donor and recipient may each hold
 *                partial data; both serve their local copy. Client must
 *                fan out reads to both endpoints.
 *   MIGRATED   — donor has flipped ownership to recipient; donor still
 *                holds the snapshot. Client should route writes to peer
 *                (the recipient). Recipient is canonical for reads.
 */
typedef enum {
    SLOT_STATE_STABLE = 0,
    SLOT_STATE_MIGRATING = 1,
    SLOT_STATE_MIGRATED = 2,
} slotMigState;

/* State mutators — acquire slot_locks[s] in write mode internally. The peer
 * endpoint is the donor's host:port on the recipient side, or the
 * recipient's host:port on the donor side. Pass NULL endpoint to leave it
 * unchanged. No-op when cluster mode is disabled. */
void slotMigStateSet(int slot, slotMigState state, const char *peer_endpoint);

/* State readers — acquire slot_locks[s] in read mode internally. Returns
 * SLOT_STATE_STABLE in non-cluster mode. peer_out may be NULL; if non-NULL
 * receives a copy of the snapshotted endpoint (or empty string when STABLE). */
slotMigState slotMigStateGet(int slot, char *peer_out, size_t peer_out_sz);

/* AqRaft Patch 19: optional override consulted by slotMigStateGet when
 * server.cluster == NULL (redisraft mode). When the redisraft module is
 * loaded, it sets this pointer at RedisModule_OnLoad to a function that
 * reads its ShardingInfo.write_redirect_slots_map[] (populated by
 * RAFT.SHARDGROUP WRITE_FLIP). Without this, the legacy slot-meta-reply
 * path always reports STABLE/no-peer under redisraft, and the YCSB
 * client-side double-read fanout never fires during the migration window.
 *
 * Returns int (wire-compatible with slotMigState enum values:
 * 0=STABLE, 1=MIGRATING, 2=MIGRATED) so the redisraft module doesn't
 * need to include core Redis's cluster.h. The caller in cluster_legacy.c
 * casts the result to slotMigState. */
extern int (*rdmaSlotMigStateOverride)(int slot,
                                       char *peer_out,
                                       size_t peer_out_sz);

/* AqRaft 2026-11-12: does this node's local shardgroup advertise `slot`? Set by
 * the redisraft module at load; NULL without it. Bounds rdmaSlotNotHandedOver to
 * slots we actually serve, so a misrouted key still gets -MOVED rather than a
 * TRYAGAIN loop. Reads ShardingInfo.stable_slots_map[slot]->local. */
extern int (*rdmaSlotLocallyOwned)(int slot);

/* Reply helper: append `[state, peer_endpoint, value_or_nil]` as a 3-element
 * array on the wire. Used by GET / GETEX when server.slot_meta_reply is on.
 * `value` may be NULL (writes a nil bulk). */
void addReplyGetWithMeta(client *c, int slot, robj *value);

/* Forward decls for the rdma_migration library's opaque types. The full
 * definitions live in redis/src/rdma_migration/. */
struct rdmamig_server;
struct rdmamig_buffer;
struct ibv_mr;

/* Per-connection RDMA state. The recipient owns one of these per connected
 * donor. Holds the list of pre-registered slot landing buffers (VA + rkey)
 * that the donor will RDMA-write into. */
typedef struct _rdmaRemoteBufferInfo {
    uint64_t ptr;
    uint32_t rkey;
} rdmaRemoteBufferInfo;

typedef struct rdmaCachedConnection {
    struct rdmamig_server *s;
    struct client *c;
    struct redisDb *db;
    rdmaRemoteBufferInfo buffers[CLUSTER_SLOTS];
    int number_of_assigned_slots;
    struct ibv_mr *memory_regions[CLUSTER_SLOTS];
    /* Aqueduct big-MR PREP: one mmap'd pool + one ibv_reg_mr per PREP call
     * carved into per-slot sub-pointers; replaces N small ibv_reg_mr ioctls
     * with 1. */
    struct rdmamig_buffer *aqueduct_pool_buf;
    /* AqRaft pool-free: the mmap base + byte size of the landing pool above,
     * captured at registration (plain fields so the backpatch path can reclaim
     * the pool's physical pages with madvise(MADV_DONTNEED) once the migrated
     * kvobjs have been copied into the recipient's own managed blocks). */
    void  *landing_pool_base;
    size_t landing_pool_bytes;
    /* AqRaft Stage 3 (multi-block chain forward): total landing BLOCKS registered
     * for this session (sum of per-slot nblocks). Known at REGISTER-BLOCK-SLOTS,
     * read at DONE-SLOTS-INIT to size the per-block chain-forward arrays + the F1
     * pool. Equals number_of_assigned_slots when every slot is single-block. */
    size_t landing_pool_total_blocks;
} rdmaCachedConnection;

/* Source-side bootstrap cache for the RDMA migration data path. One entry per
 * (recipient host, recipient redis port). Created lazily by the first
 * RDMA MIGRATE-PREP call targeting that recipient; reused by subsequent
 * prep calls so the operator only pays connection setup once.
 *
 * `buffers[slot].ptr == 0` marks a slot as not-yet-prepped on this link.
 * The `ctrl` member is a blocking hiredis context used to issue the
 * recipient subcommands (INIT-SERVER, REGISTER-BLOCK-SLOTS) over plain TCP. */
#include <pthread.h>
struct redisContext;    /* forward decl from hiredis */
typedef struct rdmaOutboundLink {
    sds addr;                                       /* "host:port", matches dict key */
    struct rdmamig_client *client;                  /* active RDMA QP (rdmamig client) */
    struct redisContext *ctrl;                      /* hiredis TCP control channel */
    rdmaRemoteBufferInfo buffers[CLUSTER_SLOTS];    /* recipient (VA, rkey) per slot — block[0] for multi-block */
    /* Zero-copy multi-block TRANSFER: per-slot vector of recipient landing
     * buffers, one entry per donor block. block_buffers[slot][0] mirrors
     * buffers[slot], so all legacy block-0 readers (and the buffers[slot].ptr==0
     * "not-yet-prepped" marker) keep working unchanged. NULL until PREP fills it
     * for the slot. n_block_buffers[slot] is the vector length. */
    rdmaRemoteBufferInfo *block_buffers[CLUSTER_SLOTS];   /* per-slot, one per donor block; [0] mirrors buffers[slot] */
    int n_block_buffers[CLUSTER_SLOTS];                   /* length of block_buffers[slot] (0 if not prepped) */
    struct blockMrTable *block_mr_tbl;                    /* opaque; side table block_start -> live-block MR (cluster_rdma.c) */
    int block_mr_shared;                                   /* 1 = block_mr_tbl is the process-wide table (do not destroy with the link) */
    struct rdmamig_buffer *source_buffers[CLUSTER_SLOTS]; /* sender-side registered MR per slot (Phase 1) */
    /* AqRaft Stage 5 (donor big-MR): one contiguous mmap pool + ONE ibv_reg_mr
     * covering all this link's source slots, registered once and reused across
     * rounds. Each source_buffers[slot] is a lightweight VIEW into this pool
     * (rdmamig_buffer_create_view), replacing the per-slot ibv_reg_mr that cost
     * ~23ms/slot (~16s for 683 slots — the dominant migration cost). */
    void *src_mr_pool;                              /* mmap base (NULL until first register) */
    size_t src_mr_pool_bytes;                       /* mmap capacity */
    struct rdmamig_buffer *src_mr_parent;           /* the single big-MR buffer over the pool */
    int src_mr_used_blocks;                         /* next-free 2MiB block index in the pool */
    /* AqRaft prepare-ahead: per-slot flag (NULL until first warm). Set by
     * RDMA MIGRATE-WARM once this donor's source buffers are registered and
     * the outbound RDMA link is up. The migration worker skips the
     * REGISTERING phase for slots flagged here, moving the ibv_reg_mr cost
     * OUT of the measured migration window (paid during the pre-migration
     * pause instead). */
    uint8_t *prepared_slot;                         /* [CLUSTER_SLOTS] or NULL */
    int broken;                                     /* an RDMA write on this link failed: its QP is
                                                     * in the error state; the next migration to this
                                                     * address opens a new link (startLocalMigration) */
    pthread_mutex_t mu;                             /* per-link guard for REGISTER round-trips */
} rdmaOutboundLink;

void rdmaOutboundLinkFree(void *v);

/* ====================================================================== *
 *  Autonomous-thread RDMA migration (RDMA MIGRATE + RDMA MIGRATE-STATUS)
 *
 *  One rdmaMigration is allocated per `RDMA MIGRATE host port n-slots`
 *  invocation. The dispatching command handler validates args, picks
 *  self-owned slots, resolves the outbound link, allocates this struct,
 *  inserts it into `server.rdma_migrations`, spawns a detached worker
 *  thread (`migrationWorker`), and returns `+OK migration_id=<id> running`
 *  immediately so the event loop is free.
 *
 *  The worker walks the state machine inline on its thread: PREP →
 *  REGISTERING → TRANSFER → BACKPATCH → FLIPPING → DONE (or FAILED on first
 *  error).
 *
 *  Lock ordering: mig->mu < L->mu < cluster_topology_lock < slot_locks[S].
 * ====================================================================== */
typedef enum {
    RDMA_MIG_INIT          = 0,
    RDMA_MIG_PREP          = 1,
    RDMA_MIG_REGISTERING   = 2,
    RDMA_MIG_FLIPPING      = 3,
    RDMA_MIG_TRANSFER      = 4,
    RDMA_MIG_BACKPATCH     = 5,  /* Phase 4d: poll recipient BACKPATCH-STATUS */
    RDMA_MIG_DONE          = 6,
    RDMA_MIG_FAILED        = 7
} rdmaMigrationState;

typedef struct rdmaMigration {
    long long id;
    sds       addr;                /* "host:port" */
    sds       host;
    int       port;
    int       n_slots;
    int      *chosen;              /* slot ids picked at dispatch time */
    rdmaOutboundLink *L;           /* resolved/created by dispatch */

    /* Orchestrator callback fields (NULL/0 when this migration was launched
     * directly via `RDMA MIGRATE`, set when launched via `RDMA MIGRATE-ALL`
     * dispatching to a peer donor). When set, the worker calls back to
     * <orchestrator_endpoint> on entering DONE/FAILED with
     * `RDMA MIGRATE-COMPLETE <orchestrator_orch_id> <self_node_id> <state> <applied>`.
     * Read-only after dispatch; no lock needed. */
    sds       orchestrator_endpoint;  /* "host:port" or NULL */
    long long orchestrator_orch_id;   /* 0 if no orchestrator */

    /* AqRaft Patch 22: server-side stagger. The orchestrator stamps each
     * peer dispatch with a per-peer delay so peer migrations start at
     * different wall-clock times even though MIGRATE-ALL fans them out
     * back-to-back. migrationWorker sleeps for this many ms before
     * issuing PREP. 0 = no delay (default, used by self-dispatch and by
     * any direct `RDMA MIGRATE` without the new flag). */
    int       start_delay_ms;

    /* AqRaft S2 query-first resume: >0 when this migration is a newly-elected
     * donor leader's roll-forward of crashed session <resume_of_sess>. The
     * worker asks the recipient (RDMA MGN-RESUME-STATUS) which slots are
     * already durably landed and re-ships only the rest; on DONE it also
     * closes the original session (TXN_DONE sess=<resume_of_sess>). 0 = normal. */
    long long resume_of_sess;
    /* Re-home announcement (DONOR-REHOME) this worker started under, for its
     * first slot. A later one means the recipient leader changed again. */
    unsigned rehome_seq;

    /* All fields below are guarded by mu. */
    pthread_mutex_t mu;
    rdmaMigrationState state;
    int             registered;    /* progress counter for STATUS */
    sds             err;           /* set when state==FAILED, NULL otherwise */
    time_t          t_started;
    time_t          t_ended;
    pthread_t       thr;
} rdmaMigration;

void rdmaMigrationFree(dict *d, void *v);

/* ====================================================================== *
 *  Server-side reshard orchestrator (RDMA MIGRATE-ALL).
 *
 *  One rdmaOrchestration is allocated per `RDMA MIGRATE-ALL` invocation on
 *  the orchestrator node. It tracks N peer migrations (self + each peer
 *  donor). Peer workers dial back to the orchestrator with
 *  `RDMA MIGRATE-COMPLETE` when they enter DONE/FAILED. Once all N peers
 *  have reported, the orchestration transitions to DONE/FAILED itself, so
 *  the single `RDMA MIGRATE-ALL-STATUS` poll on the ansible side flips.
 * ====================================================================== */
typedef enum {
    RDMA_ORCH_INIT        = 0,
    RDMA_ORCH_DISPATCHING = 1,
    RDMA_ORCH_RUNNING     = 2,
    RDMA_ORCH_DONE        = 3,
    RDMA_ORCH_FAILED      = 4
} rdmaOrchestrationState;

typedef struct rdmaOrchestrationDonor {
    sds  endpoint;            /* "host:port" — peer donor, or self if local */
    sds  node_id;              /* CLUSTER MYID of this donor; may be NULL until completion */
    long long migration_id;    /* The peer's migration id (returned from the peer's RDMA MIGRATE) */
    int       is_local;        /* 1 if this is the orchestrator node itself */
    int       chain_durable;   /* AqRaft Round 2: 1 once this donor's data is
                                * merged on the recipient AND chain-replicated
                                * to a majority (merge_done && chain_acked),
                                * with only the metadata-only MGN_RECP_DURABLE raft
                                * append still pending. The sequencer dispatches
                                * the next donor on this (earlier than terminal). */
    int       terminal;        /* 0 until DONE/FAILED reported */
    rdmaMigrationState terminal_state;  /* DONE or FAILED once terminal=1 */
    long long applied;          /* keys reported applied (best-effort) */
    sds       err;              /* failure reason if terminal_state==FAILED */
} rdmaOrchestrationDonor;

typedef struct rdmaOrchestration {
    long long id;
    int       n_donors;
    rdmaOrchestrationDonor *donors;   /* length n_donors */

    pthread_mutex_t mu;
    rdmaOrchestrationState state;
    int       n_terminal;             /* count of donors that have reported terminal */
    int       n_failed;
    time_t    t_started;
    time_t    t_ended;
} rdmaOrchestration;

void rdmaOrchestrationFree(dict *d, void *v);

void recipientBackpatchWorkerStart(void);
void recipientBackpatchWorkerStop(void);
void recipientBackpatchMuLock(void);
void recipientBackpatchMuUnlock(void);

/* AqRaft --rdma-merge-background: cluster-independent per-slot rwlocks so the
 * shadow->live merge can run on the backpatch worker under real mutual
 * exclusion in redisraft mode (where clusterSlot* locks no-op). bgMergeInit
 * arms the array at startup (no-op unless server.rdma_merge_background).
 * bgMergeSlotSetActive marks a slot as being background-merged, which makes
 * clusterSlotIsImporting(slot) true so main-thread keyspace accessors take the
 * slot lock. See cluster_legacy.c. */
void bgMergeInit(void);
void bgMergeSlotSetActive(int slot, int active);

/* Phase 4d: recipient backpatch worker thread. Started by InitServerLast();
 * stops on server shutdown. The thread drains the SPSC ring populated by
 * rdmaDoneSlotsCommand and applies migrated slots into the keyspace under
 * clusterSlotLockWrite(slot). */
void recipientBackpatchThreadStart(void);
void rdmaSrcPreregStart(void);
void rdmaLandingPreregStart(void);
void rdmaFollowerPreregStart(void);
struct rdma_cm_id;
struct rdma_cm_id *rdmaPreregKeeperGet(void);
void recipientBackpatchThreadStop(void);

/* Flags that a module can set in order to prevent certain Redis Cluster
 * features to be enabled. Useful when implementing a different distributed
 * system on top of Redis Cluster message bus, using modules. */
#define CLUSTER_MODULE_FLAG_NONE 0
#define CLUSTER_MODULE_FLAG_NO_FAILOVER (1<<1)
#define CLUSTER_MODULE_FLAG_NO_REDIRECTION (1<<2)

/* ---------------------- API exported outside cluster.c -------------------- */

/* We have 16384 hash slots. The hash slot of a given key is obtained
 * as the least significant 14 bits of the crc16 of the key.
 *
 * However, if the key contains the {...} pattern, only the part between
 * { and } is hashed. This may be useful in the future to force certain
 * keys to be in the same node (assuming no resharding is in progress). */
static inline unsigned int keyHashSlot(const char *key, int keylen) {
    int s, e; /* start-end indexes of { and } */

    for (s = 0; s < keylen; s++)
        if (key[s] == '{') break;

    /* No '{' ? Hash the whole key. This is the base case. */
    if (likely(s == keylen)) return crc16(key,keylen) & 0x3FFF;

    /* '{' found? Check if we have the corresponding '}'. */
    for (e = s+1; e < keylen; e++)
        if (key[e] == '}') break;

    /* No '}' or nothing between {} ? Hash the whole key. */
    if (e == keylen || e == s+1) return crc16(key,keylen) & 0x3FFF;

    /* If we are here there is both a { and a } on its right. Hash
     * what is in the middle between { and }. */
    return crc16(key+s+1,e-s-1) & 0x3FFF;
}

/* functions requiring mechanism specific implementations */
void clusterInit(void);
void clusterInitLast(void);
void clusterCommonInit(void);
void clusterCron(void);
void clusterBeforeSleep(void);
void clusterClaimUnassignedSlots(void);
int verifyClusterConfigWithData(void);

int clusterSendModuleMessageToTarget(const char *target, uint64_t module_id, uint8_t type, const char *payload, uint32_t len);

void clusterUpdateMyselfFlags(void);
void clusterUpdateMyselfIp(void);
void clusterUpdateMyselfHostname(void);
void clusterUpdateMyselfAnnouncedPorts(void);
void clusterUpdateMyselfHumanNodename(void);

void clusterPropagatePublish(robj *channel, robj *message, int sharded);

unsigned long getClusterConnectionsCount(void);
int isClusterHealthy(void);

sds clusterGenNodesDescription(client *c, int filter, int tls_primary);
sds genClusterInfoString(void);
/* handle implementation specific debug cluster commands. Return 1 if handled, 0 otherwise. */
int handleDebugClusterCommand(client *c);
const char **clusterDebugCommandExtendedHelp(void);
/* handle implementation specific cluster commands. Return 1 if handled, 0 otherwise. */
int clusterCommandSpecial(client *c);
const char** clusterCommandExtendedHelp(void);

int clusterAllowFailoverCmd(client *c);
void clusterPromoteSelfToMaster(void);
int clusterManualFailoverTimeLimit(void);

void clusterCommandSlots(client * c);
void clusterCommandSlotState(client *c);
void clusterCommandMyId(client *c);
void clusterCommandMyShardId(client *c);

sds clusterGenNodeDescription(client *c, clusterNode *node, int tls_primary);

int clusterNodeCoversSlot(clusterNode *n, int slot);
int getNodeDefaultClientPort(clusterNode *n);
int clusterNodeIsMyself(clusterNode *n);
clusterNode *getMyClusterNode(void);
char *getMyClusterId(void);
int getClusterSize(void);
int getMyShardSlotCount(void);
int clusterNodePending(clusterNode  *node);
char **getClusterNodesList(size_t *numnodes);
int clusterNodeIsMaster(clusterNode *n);
char *clusterNodeIp(clusterNode *node);
int clusterNodeIsSlave(clusterNode *node);
clusterNode *clusterNodeGetSlaveof(clusterNode *node);
clusterNode *clusterNodeGetMaster(clusterNode *node);
char *clusterNodeGetName(clusterNode *node);
int clusterNodeTimedOut(clusterNode *node);
int clusterNodeIsFailing(clusterNode *node);
int clusterNodeIsNoFailover(clusterNode *node);
char *clusterNodeGetShardId(clusterNode *node);
int clusterNodeNumSlaves(clusterNode *node);
clusterNode *clusterNodeGetSlave(clusterNode *node, int slave_idx);
clusterNode *getMigratingSlotDest(int slot);
clusterNode *getImportingSlotSource(int slot);
clusterNode *getNodeBySlot(int slot);
int clusterNodeClientPort(clusterNode *n, int use_tls);
char *clusterNodeHostname(clusterNode *node);
const char *clusterNodePreferredEndpoint(clusterNode *n);
long long clusterNodeReplOffset(clusterNode *node);
clusterNode *clusterLookupNode(const char *name, int length);
const char *clusterGetSecret(size_t *len);
unsigned int countKeysInSlot(unsigned int slot);
int getSlotOrReply(client *c, robj *o);
int clusterIsMySlot(int slot);
int clusterCanAccessKeysInSlot(int slot);
struct slotRangeArray *clusterGetLocalSlotRanges(void);

/* functions with shared implementations */
clusterNode *getNodeByQuery(client *c, struct redisCommand *cmd, robj **argv, int argc, int *hashslot,
                            getKeysResult *result, uint8_t read_error, uint64_t cmd_flags, int *error_code);
int extractSlotFromKeysResult(robj **argv, getKeysResult *keys_result);
int clusterRedirectBlockedClientIfNeeded(client *c);
void clusterRedirectClient(client *c, clusterNode *n, int hashslot, int error_code);
void migrateCloseTimedoutSockets(void);
int patternHashSlot(char *pattern, int length);
int isValidAuxString(char *s, unsigned int length);
void migrateCommand(client *c);
void clusterCommand(client *c);
ConnectionType *connTypeOfCluster(void);

typedef struct slotRange {
    unsigned short start, end;
} slotRange;
typedef struct slotRangeArray {
    int num_ranges;
    slotRange ranges[];
} slotRangeArray;
typedef struct slotRangeArrayIter {
    slotRangeArray *slots; /* the array we’re iterating */
    int range_index;       /* current range index */
    int cur_slot;          /* current slot within the range */
} slotRangeArrayIter;
slotRangeArray *slotRangeArrayCreate(int num_ranges);
slotRangeArray *slotRangeArrayDup(slotRangeArray *slots);
void slotRangeArraySet(slotRangeArray *slots, int idx, int start, int end);
sds slotRangeArrayToString(slotRangeArray *slots);
slotRangeArray *slotRangeArrayFromString(sds data);
void slotRangeArraySortAndMerge(slotRangeArray *slots);
int slotRangeArrayIsEqual(slotRangeArray *slots1, slotRangeArray *slots2);
slotRangeArray *slotRangeArrayAppend(slotRangeArray *slots, int slot);
int slotRangeArrayContains(slotRangeArray *slots, unsigned int slot);
void slotRangeArrayFree(slotRangeArray *slots);
void slotRangeArrayFreeGeneric(void *slots);
slotRangeArrayIter *slotRangeArrayGetIterator(slotRangeArray *slots);
int slotRangeArrayNext(slotRangeArrayIter *it);
int slotRangeArrayGetCurrentSlot(slotRangeArrayIter *it);
void slotRangeArrayIteratorFree(slotRangeArrayIter *it);
int slotRangeArrayNormalizeAndValidate(slotRangeArray *slots, sds *err);
slotRangeArray *parseSlotRangesOrReply(client *c, int argc, int pos);

unsigned int clusterDelKeysInSlot(unsigned int hashslot, int by_command);
unsigned int clusterDelKeysInSlotRangeArray(slotRangeArray *slots, int by_command);

void clusterGenNodesSlotsInfo(int filter);
void clusterFreeNodesSlotsInfo(clusterNode *n);
int clusterNodeSlotInfoCount(clusterNode *n);
uint16_t clusterNodeSlotInfoEntry(clusterNode *n, int idx);
int clusterNodeHasSlotInfo(clusterNode *n);
void resetClusterStats(void);

int clusterGetShardCount(void);
void *clusterGetShardIterator(void);
void *clusterNextShardHandle(void *shard_iterator);
void clusterFreeShardIterator(void *shard_iterator);
int clusterGetShardNodeCount(void *shard);
void *clusterShardHandleGetNodeIterator(void *shard);
clusterNode *clusterShardNodeIteratorNext(void *node_iterator);
void clusterShardNodeIteratorFree(void *node_iterator);
clusterNode *clusterShardNodeFirst(void *shard);

int clusterNodeTcpPort(clusterNode *node);
int clusterNodeTlsPort(clusterNode *node);

/* API for alternative cluster implementations to start and coordinate
 * Atomic Slot Migration (ASM).
 *
 * These two functions drive ASM for alternative cluster implementations.
 * - clusterAsmProcess(...) impl -> redis: initiates/advances/cancels ASM operations
 * - clusterAsmOnEvent(...) redis -> impl: notifies state changes
 *
 * Generic steps for an alternative implementation:
 * - On destination side, implementation calls clusterAsmProcess(ASM_EVENT_IMPORT_START)
 *   to start an import operation.
 * - Redis calls clusterAsmOnEvent() when an ASM event occurs.
 * - On the source side, Redis will call clusterAsmOnEvent(ASM_EVENT_HANDOFF_PREP)
 *   when slots are ready to be handed off and the write pause is needed.
 * - Implementation stops the traffic to the slots and calls clusterAsmProcess(ASM_EVENT_HANDOFF)
 * - On the destination side, Redis calls clusterAsmOnEvent(ASM_EVENT_TAKEOVER)
 *   when destination node is ready to take over the slot, waiting for ownership change.
 * - Cluster implementation updates the config and calls clusterAsmProcess(ASM_EVENT_DONE)
 *   to notify Redis that the slots ownership has changed.
 *
 * Sequence diagram for import:
 *   - Note: shows only the events that cluster implementation needs to react.
 *
 * ┌───────────────┐              ┌───────────────┐         ┌───────────────┐             ┌───────────────┐
 * │ Destination   │              │ Destination   │         │    Source     │             │ Source        │
 * │ Cluster impl  │              │ Master        │         │    Master     │             │ Cluster impl  │
 * └───────┬───────┘              └───────┬───────┘         └───────┬───────┘             └───────┬───────┘
 *         │                              │                         │                             │
 *         │     ASM_EVENT_IMPORT_START   │                         │                             │
 *         ├─────────────────────────────►│                         │                             │
 *         │                              │ CLUSTER SYNCSLOTS <arg> │                             │
 *         │                              ├────────────────────────►│                             │
 *         │                              │                         │                             │
 *         │                              │  SNAPSHOT(restore cmds) │                             │
 *         │                              │◄────────────────────────┤                             │
 *         │                              │  Repl stream            │                             │
 *         │                              │◄────────────────────────┤                             │
 *         │                              │                         │   ASM_EVENT_HANDOFF_PREP    │
 *         │                              │                         ├────────────────────────────►│
 *         │                              │                         │     ASM_EVENT_HANDOFF       │
 *         │                              │                         │◄────────────────────────────┤
 *         │                              │ Drain repl stream       │                             │
 *         │                              │◄────────────────────────┤                             │
 *         │     ASM_EVENT_TAKEOVER       │                         │                             │
 *         │◄─────────────────────────────┤                         │                             │
 *         │                              │                         │                             │
 *         │       ASM_EVENT_DONE         │                         │                             │
 *         ├─────────────────────────────►│                         │       ASM_EVENT_DONE        │
 *         │                              │                         │◄────────────────────────────┤
 *         │                              │                         │                             │
 */

#define ASM_EVENT_IMPORT_START      1  /* Start a new import operation (destination side) */
#define ASM_EVENT_CANCEL            2  /* Cancel an ongoing import/migrate operation (source and destination side) */
#define ASM_EVENT_HANDOFF_PREP      3  /* Slot is ready to be handed off to the destination shard (source side) */
#define ASM_EVENT_HANDOFF           4  /* Notify that the slot can be handed off (source side) */
#define ASM_EVENT_TAKEOVER          5  /* Ready to take over the slot, waiting for config change (destination side) */
#define ASM_EVENT_DONE              6  /* Notify that import/migrate is completed, config is updated (source and destination side) */

#define ASM_EVENT_IMPORT_PREP       7  /* Import is about to start, the implementation may reject by returning C_ERR */
#define ASM_EVENT_IMPORT_STARTED    8  /* Import started */
#define ASM_EVENT_IMPORT_FAILED     9  /* Import failed */
#define ASM_EVENT_IMPORT_COMPLETED  10 /* Import completed (config updated) */
#define ASM_EVENT_MIGRATE_PREP      11 /* Migrate is about to start, the implementation may reject by returning C_ERR */
#define ASM_EVENT_MIGRATE_STARTED   12 /* Migrate started */
#define ASM_EVENT_MIGRATE_FAILED    13 /* Migrate failed */
#define ASM_EVENT_MIGRATE_COMPLETED 14 /* Migrate completed (config updated) */


/* Called by cluster implementation to request an ASM operation. (cluster impl --> redis)
 * Valid values for 'event':
 *  ASM_EVENT_IMPORT_START
 *  ASM_EVENT_CANCEL
 *  ASM_EVENT_HANDOFF
 *  ASM_EVENT_DONE
 *
 * For ASM_EVENT_IMPORT_START, 'task_id' should be a unique string.
 * For other events (ASM_EVENT_CANCEL, ASM_EVENT_HANDOFF, ASM_EVENT_DONE),
 * 'task_id' should match the ID from the corresponding import operation.
 *    Usage:
 *      char *task_id = malloc(CLUSTER_NAMELEN + 1);
 *      getRandomHexChars(task_id, CLUSTER_NAMELEN);
 *      task_id[CLUSTER_NAMELEN] = '\0';
 *
 *      slotRangeArray *slots  = slotRangeArrayCreate(1);
 *      slotRangeArraySet(slots, 0, 0, 1000);
 *
 *      const char *err = NULL;
 *      int ret = clusterAsmProcess(task_id, ASM_EVENT_IMPORT_START, slots, &err);
 *      zfree(task_id);
 *      slotRangeArrayFree(slots);
 *
 *      if (ret != C_OK) {
 *          perror(err);
 *          return;
 *      }
 *
 * For ASM_EVENT_CANCEL, if `task_id` is NULL, all tasks will be cancelled.
 * If `arg` parameter is provided, it should be a pointer to an int. It will be
 * set to the number of tasks cancelled.
 *
 * Return value:
 *  - Returns C_OK on success, C_ERR on failure and 'err' will be set to the
 *    error message.
 *
 * Memory management:
 *  - There is no ownership transfer of 'task_id', 'err' or `slotRangeArray`.
 *  - `task_id` and `slotRangeArray` should be allocated and be freed by the
 *     caller. Redis internally will make a copy of these.
 *  - `err` is allocated by Redis and should NOT be freed by the caller.
 **/
int clusterAsmProcess(const char *task_id, int event, void *arg, char **err);

/* Called when an ASM event occurs to notify the cluster implementation. (redis --> cluster impl)
 *
 * `arg` will point to a `slotRangeArray` for the following events:
 *  ASM_EVENT_IMPORT_PREP
 *  ASM_EVENT_IMPORT_STARTED
 *  ASM_EVENT_MIGRATE_PREP
 *  ASM_EVENT_MIGRATE_STARTED
 *  ASM_EVENT_HANDOFF_PREP
 *
 *  Memory management:
 *  - Redis owns the `task_id` and `slotRangeArray`.
 *
 *  Returns C_OK on success.
 *
 *  If the cluster implementation returns C_ERR for ASM_EVENT_IMPORT_PREP or
 *  ASM_EVENT_MIGRATE_PREP, operation will not start.
 **/
int clusterAsmOnEvent(const char *task_id, int event, void *arg);

#endif /* __CLUSTER_H */
