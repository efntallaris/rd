/*
 * cluster_rdma.c
 *
 * Minimal RDMA slot-migration data-transfer path. Five RPCs handled here:
 *
 *   DONOR                                          RECIPIENT
 *     | --- RDMA INIT-SERVER 6479 -------------->  |   (recipient listens)
 *     | --- RDMA INIT-CLIENT <recip-ip> 6479 --->  |   (donor connects, QP up)
 *     |                                            |
 *     | --- RDMA REGISTER-BLOCK-SLOTS              |
 *     |         SLOTS <slot> <nblocks> ... ----->  |   (recipient allocates,
 *     |  <-- bulk reply: array of (VA, rkey) ---   |    registers, returns metadata)
 *     |                                            |
 *     | === RDMA WRITES (no RPC, pure verbs) ===>  |   (donor pushes blocks
 *     |                                            |    using the rkeys above)
 *     |                                            |
 *     | --- RDMA DONE-SLOTS <slot> ... -------->   |   (recipient iterates
 *     | <-- +OK ----------------------------       |    landed segments, dbAdds
 *     |                                            |    into kvstore)
 *
 * Block payload format used in this port (replaces the source's complex
 * segment-iterator format from the 6.2.4 allocator):
 *
 *   [uint32 n_entries]
 *   for each entry:
 *     [uint32 key_len][key bytes]
 *     [uint32 val_len][val bytes]
 *
 * Out of scope for this slice: cluster ownership flip, lock-free Queue + batch
 * processor, shadow-write, experimental toggles. Each TRANSFER-SLOTS targets
 * a single 1 MB block per slot, which limits the per-call payload but keeps
 * the protocol simple. Multi-block / multi-round flows are deferred.
 */

#include "server.h"
#include "crc64.h"   /* full-block integrity CRC for RESHARD-TRANSFER byte dump */
#include "cluster.h"
#include "cluster_legacy.h"
#include "cluster_rdma_chain.h"   /* rdmaLeaderChain* — Phase B.5 wiring */
#include "rdma_migration/include/rdma_migration.h"
#include "rdma_migration/allocator.h"   /* r_allocator_log_slot_stats */
#include "kvstore.h"
#include "hiredis.h"
#include "async.h"
#include <arpa/inet.h>
#include <netdb.h>
#include <sys/mman.h>   /* mmap, munmap, MAP_ANONYMOUS — Aqueduct big-MR pool */

/* ---- Async hiredis adapter for the main event loop ----------------------- *
 * Mirrors the static adapter sentinel.c carries (sentinel.c:278-366). Used
 * only by rdmaMgnLogAsync below for the main-thread sites that cannot use
 * the sync rdmaMgnLogSync (would deadlock — main thread is what processes
 * RAFT.MGN-LOG). Prefixed mgn_ to avoid colliding with sentinel's symbols. */

typedef struct mgnRedisAeEvents {
    redisAsyncContext *context;
    aeEventLoop *loop;
    int fd;
    int reading, writing;
} mgnRedisAeEvents;

static void mgnRedisAeReadEvent(aeEventLoop *el, int fd, void *privdata, int mask) {
    UNUSED(el); UNUSED(fd); UNUSED(mask);
    mgnRedisAeEvents *e = (mgnRedisAeEvents*) privdata;
    redisAsyncHandleRead(e->context);
}

static void mgnRedisAeWriteEvent(aeEventLoop *el, int fd, void *privdata, int mask) {
    UNUSED(el); UNUSED(fd); UNUSED(mask);
    mgnRedisAeEvents *e = (mgnRedisAeEvents*) privdata;
    redisAsyncHandleWrite(e->context);
}

static void mgnRedisAeAddRead(void *privdata) {
    mgnRedisAeEvents *e = (mgnRedisAeEvents*) privdata;
    if (!e->reading) {
        e->reading = 1;
        aeCreateFileEvent(e->loop, e->fd, AE_READABLE, mgnRedisAeReadEvent, e);
    }
}

static void mgnRedisAeDelRead(void *privdata) {
    mgnRedisAeEvents *e = (mgnRedisAeEvents*) privdata;
    if (e->reading) {
        e->reading = 0;
        aeDeleteFileEvent(e->loop, e->fd, AE_READABLE);
    }
}

static void mgnRedisAeAddWrite(void *privdata) {
    mgnRedisAeEvents *e = (mgnRedisAeEvents*) privdata;
    if (!e->writing) {
        e->writing = 1;
        aeCreateFileEvent(e->loop, e->fd, AE_WRITABLE, mgnRedisAeWriteEvent, e);
    }
}

static void mgnRedisAeDelWrite(void *privdata) {
    mgnRedisAeEvents *e = (mgnRedisAeEvents*) privdata;
    if (e->writing) {
        e->writing = 0;
        aeDeleteFileEvent(e->loop, e->fd, AE_WRITABLE);
    }
}

static void mgnRedisAeCleanup(void *privdata) {
    mgnRedisAeEvents *e = (mgnRedisAeEvents*) privdata;
    mgnRedisAeDelRead(privdata);
    mgnRedisAeDelWrite(privdata);
    zfree(e);
}

static int mgnRedisAeAttach(aeEventLoop *loop, redisAsyncContext *ac) {
    if (ac->ev.data != NULL) return C_ERR;
    mgnRedisAeEvents *e = zmalloc(sizeof(*e));
    e->context = ac;
    e->loop = loop;
    e->fd = ac->c.fd;
    e->reading = e->writing = 0;
    ac->ev.addRead   = mgnRedisAeAddRead;
    ac->ev.delRead   = mgnRedisAeDelRead;
    ac->ev.addWrite  = mgnRedisAeAddWrite;
    ac->ev.delWrite  = mgnRedisAeDelWrite;
    ac->ev.cleanup   = mgnRedisAeCleanup;
    ac->ev.data      = e;
    return C_OK;
}


/* AqRaft: canonical recipient address for donor links. The outbound-link cache is
 * keyed by "host:port" text, and callers name the same recipient differently: the
 * orchestrator and warm-up use "redis3", a re-home uses the short host name, the
 * playbook re-drive uses "10.10.1.4". Different text opened a second link to the
 * same node, which could not adopt the startup source pool (claimed by the first
 * link) or reuse its registrations, and registered a new 5.7 GB pool (1.6-4.4 s).
 * Resolve the short name (an FQDN's domain stripped: it resolves to the control
 * network) to its IPv4 address, so every caller finds the same link and new links
 * connect over the experiment network. Falls back to the given text. */
static int redirHintResolve(const char *host, char *ip_out, size_t ip_sz);
static const char *rdmaLinkHostCanon(const char *host, char *buf, size_t sz) {
    if (host == NULL) return host;
    if (redirHintResolve(host, buf, sz) == 0) return buf;
    return host;
}

/* ---- Migration protocol log (RAFT.MGN-LOG) ------------------------------- */

/* Async send target — lazy-initialized loopback connection to our own
 * Redis port, attached to the main event loop. Lives for the process. */
static redisAsyncContext *mgn_async_ctx = NULL;

static void mgnAsyncDisconnectCb(const redisAsyncContext *c, int status) {
    UNUSED(c); UNUSED(status);
    /* hiredis frees the context on disconnect; null our global so the next
     * call reconnects. */
    mgn_async_ctx = NULL;
}

static void mgnAsyncReplyCb(redisAsyncContext *c, void *r, void *privdata) {
    UNUSED(c);
    char *type = privdata;
    redisReply *reply = r;
    if (!reply) {
        serverLog(LL_WARNING, "RAFT.MGN-LOG %s (async): null reply (disconnected)", type);
    } else if (reply->type == REDIS_REPLY_ERROR) {
        serverLog(LL_WARNING, "RAFT.MGN-LOG %s (async): error: %s", type, reply->str);
    } else {
        serverLog(LL_NOTICE, "RAFT.MGN-LOG %s (async) acked", type);
    }
    zfree(type);
}

/* Fire-and-forget log of a migration protocol event from a MAIN-THREAD site
 * (e.g., mergeBackpatchTick). Lazy-attaches one shared async connection to
 * 127.0.0.1:<server.port>; sends RAFT.MGN-LOG without blocking. The reply
 * is logged from the callback. Safe ONLY from the main thread (event-loop
 * thread); worker threads must use rdmaMgnLogSync below. */
static int mgnAsyncEnsure(const char *type) {
    if (mgn_async_ctx == NULL) {
        redisAsyncContext *ac = redisAsyncConnect("127.0.0.1", server.port);
        if (ac == NULL || ac->err) {
            serverLog(LL_WARNING,
                "RAFT.MGN-LOG %s (async): connect failed: %s",
                type, ac ? ac->errstr : "(null ctx)");
            if (ac) redisAsyncFree(ac);
            return 0;
        }
        if (mgnRedisAeAttach(server.el, ac) != C_OK) {
            serverLog(LL_WARNING,
                "RAFT.MGN-LOG %s (async): event-loop attach failed", type);
            redisAsyncFree(ac);
            return 0;
        }
        redisAsyncSetDisconnectCallback(ac, mgnAsyncDisconnectCb);
        mgn_async_ctx = ac;
    }
    return 1;
}

__attribute__((unused))
static void rdmaMgnLogAsync(const char *type, const char *payload) {
    if (!mgnAsyncEnsure(type)) return;
    int ret = redisAsyncCommand(mgn_async_ctx, mgnAsyncReplyCb,
                                zstrdup(type),
                                "RAFT.MGN-LOG %s %s", type, payload);
    if (ret != REDIS_OK) {
        serverLog(LL_WARNING,
            "RAFT.MGN-LOG %s (async): redisAsyncCommand failed", type);
    }
}

/* AqRaft: record, in the local RedisRaft module, that a migration batch landed in
 * this follower's pool (position = this follower's CHAIN-WIRE position). RedisRaft then reports it on
 * this node's AppendEntries replies. Main thread only (same async loopback as
 * rdmaMgnLogAsync). */
void rdmaMgnReceivedAsync(long long sess, long long len, int position) {
    if (!mgnAsyncEnsure("RECEIVED")) return;
    if (redisAsyncCommand(mgn_async_ctx, mgnAsyncReplyCb, zstrdup("RECEIVED"),
                          "RAFT.MGN-RECEIVED %lld %lld %d", sess, len, position) != REDIS_OK) {
        serverLog(LL_WARNING, "RAFT.MGN-RECEIVED sess=%lld: redisAsyncCommand failed", sess);
    }
}

/* Synchronously append a migration protocol event into the local redisraft
 * Raft log. Issued by migrationWorker (donor side) and registerWorkerThread
 * (recipient side) at phase boundaries, so all replicas in the local replica
 * group durably record the session's progress.
 *
 * Returns 0 once the entry is COMMITTED and applied on this node, -1 otherwise
 * (not leader, lost leadership before commit, timeout): the caller must not act
 * on an entry that returned -1.
 *
 * Sync hiredis to 127.0.0.1:<this server's port> — same pattern the existing
 * RDMA control RPCs already use. Safe from worker threads; NOT safe from the
 * main Redis thread (would deadlock — main thread is the one that processes
 * RAFT.MGN-LOG). The two main-thread sites (mergeBackpatchTick RECP_DURABLE /
 * RECP_TXN_DONE) need a different mechanism — out of scope for 1c.1. */
static int rdmaMgnLogSync(const char *type, const char *payload) {
    redisContext *ctx = redisConnect("127.0.0.1", server.port);
    if (ctx == NULL || ctx->err) {
        serverLog(LL_WARNING,
            "RAFT.MGN-LOG %s: redisConnect(127.0.0.1:%d) failed: %s",
            type, server.port, ctx ? ctx->errstr : "(null ctx)");
        if (ctx) redisFree(ctx);
        return -1;
    }
    /* RAFT.MGN-LOG replies once the entry is committed and applied on this
     * node. Bound the wait: a leader that lost its majority never commits. */
    struct timeval tv = { 10, 0 };
    redisSetTimeout(ctx, tv);

    int rc = -1;
    redisReply *r = redisCommand(ctx, "RAFT.MGN-LOG %s %s", type, payload);
    if (r == NULL) {
        serverLog(LL_WARNING,
            "RAFT.MGN-LOG %s: command failed: %s",
            type, ctx->errstr);
    } else if (r->type == REDIS_REPLY_ERROR) {
        serverLog(LL_WARNING,
            "RAFT.MGN-LOG %s: error reply: %s", type, r->str);
    } else if (r->type == REDIS_REPLY_STATUS &&
               r->len == 2 && memcmp(r->str, "OK", 2) == 0) {
        serverLog(LL_NOTICE,
            "RAFT.MGN-LOG %s logged: %s", type, payload);
        rc = 0;
    } else {
        serverLog(LL_WARNING,
            "RAFT.MGN-LOG %s: unexpected reply (type=%d)", type, r->type);
    }
    if (r) freeReplyObject(r);
    redisFree(ctx);
    return rc;
}

/* rdmaMgnLogSync, retried a few times: for entries whose caller cannot simply
 * give up (the entry records something that already happened). Returns 0 once
 * the entry is committed, -1 if every try failed. */
static int rdmaMgnLogSyncRetry(const char *type, const char *payload, int tries) {
    for (int i = 0; i < tries; i++) {
        if (rdmaMgnLogSync(type, payload) == 0) return 0;
        if (i + 1 < tries) usleep(200000);
    }
    return -1;
}

/* ---- The recipient leader's replication chains: soft state ------------------
 *
 * Every change of a session's chain (established, a dead follower dropped, a
 * repair) produces a new view of it:
 *   "slots=lo-hi sess=K reason=R ver=N chain=h:p,.. holders=h:p,.. out=h:p,.."
 * The leader keeps the latest view per slot range and the redisraft module
 * sends them to the followers on AppendEntries (when they change, and on every
 * heartbeat). Nothing is logged: a leader promoted later uses its copy as a
 * hint of which replicas were in the chain, in what order (a batch moves down
 * the chain, so the holders are a prefix of it) and who was left out, and
 * checks with those replicas before it relies on it. Only the leader acts on
 * it. A range's view is dropped when its MGN_RECP_DURABLE applies. */
#define CHAIN_VIEW_MAX 64
static struct { int lo, hi; char text[512]; } g_chain_view[CHAIN_VIEW_MAX];
static int g_chain_view_next = 0;
static unsigned long g_chain_view_gen = 0;   /* bumped on every change */
static pthread_mutex_t g_chain_view_mu = PTHREAD_MUTEX_INITIALIZER;
static volatile uint8_t g_durable_slot[CLUSTER_SLOTS];

/* Store one view; the newest for a range replaces the older one. */
static void chainViewStore(const char *payload) {
    int lo = -1, hi = -1;
    const char *sp = payload ? strstr(payload, "slots=") : NULL;
    if (sp == NULL || sscanf(sp, "slots=%d-%d", &lo, &hi) != 2 || lo < 0 || hi < lo ||
        hi >= CLUSTER_SLOTS) return;
    if (__atomic_load_n(&g_durable_slot[lo], __ATOMIC_ACQUIRE) == 2) return;   /* range closed */
    pthread_mutex_lock(&g_chain_view_mu);
    int idx = -1;
    for (int i = 0; i < CHAIN_VIEW_MAX; i++)
        if (g_chain_view[i].text[0] && g_chain_view[i].lo == lo) { idx = i; break; }
    if (idx < 0) {
        for (int i = 0; i < CHAIN_VIEW_MAX && idx < 0; i++)
            if (g_chain_view[i].text[0] == '\0') idx = i;
        if (idx < 0) { idx = g_chain_view_next; g_chain_view_next = (g_chain_view_next + 1) % CHAIN_VIEW_MAX; }
    }
    if (strcmp(g_chain_view[idx].text, payload) != 0) {
        g_chain_view[idx].lo = lo;
        g_chain_view[idx].hi = hi;
        snprintf(g_chain_view[idx].text, sizeof(g_chain_view[idx].text), "%s", payload);
        g_chain_view_gen++;
        serverLog(LL_NOTICE, "CHAIN view: %s", g_chain_view[idx].text);
    }
    pthread_mutex_unlock(&g_chain_view_mu);
}

/* Follower: the views the leader attached to an AppendEntries request, one per
 * line (called by the redisraft module, weak symbol). */
void rdmaChainViewReceive(const char *views) {
    char line[512];
    while (views != NULL && *views != '\0') {
        const char *nl = strchr(views, '\n');
        size_t n = nl ? (size_t) (nl - views) : strlen(views);
        if (n > 0 && n < sizeof(line)) {
            memcpy(line, views, n);
            line[n] = '\0';
            chainViewStore(line);
        }
        views = nl ? nl + 1 : NULL;
    }
}

/* Leader: every view, one per line, for the next AppendEntries request (called
 * by the redisraft module, weak symbol). Returns the generation, 0 if there is
 * no view. There is one short line per range still open; lines that do not fit
 * in buf are left out. */
unsigned long rdmaChainViewSerialize(char *buf, size_t len) {
    size_t off = 0;
    buf[0] = '\0';
    pthread_mutex_lock(&g_chain_view_mu);
    unsigned long gen = g_chain_view_gen;
    for (int i = 0; i < CHAIN_VIEW_MAX; i++) {
        if (g_chain_view[i].text[0] == '\0') continue;
        int w = snprintf(buf + off, len - off, "%s%s", off ? "\n" : "", g_chain_view[i].text);
        if (w < 0 || (size_t) w >= len - off) { buf[off] = '\0'; break; }
        off += (size_t) w;
    }
    pthread_mutex_unlock(&g_chain_view_mu);
    return off > 0 ? gen : 0;
}

/* The range starting at lo is durable: its chain no longer matters. */
static void chainViewDrop(int lo) {
    pthread_mutex_lock(&g_chain_view_mu);
    for (int i = 0; i < CHAIN_VIEW_MAX; i++)
        if (g_chain_view[i].text[0] && g_chain_view[i].lo == lo) {
            g_chain_view[i].text[0] = '\0';
            g_chain_view_gen++;
        }
    pthread_mutex_unlock(&g_chain_view_mu);
}

/* The latest known chain for the range starting at lo. 1 if there is one. */
static int chainViewLookup(int lo, char *buf, size_t len) {
    int found = 0;
    pthread_mutex_lock(&g_chain_view_mu);
    for (int i = 0; i < CHAIN_VIEW_MAX; i++)
        if (g_chain_view[i].text[0] && g_chain_view[i].lo == lo) {
            snprintf(buf, len, "%s", g_chain_view[i].text);
            found = 1; break;
        }
    pthread_mutex_unlock(&g_chain_view_mu);
    return found;
}

/* Leader: the session's chain changed. Record its new view; the followers get
 * it on the next AppendEntries. A session with no slot range (chain warm-up)
 * has no view. Never blocks. */
static void chainViewPublish(long long chain_sess, int lo, int hi, const char *reason) {
    if (lo < 0 || hi < lo) return;
    char view[400], payload[480];
    if (rdmaLeaderChainViewDescribe(chain_sess, view, sizeof(view)) != C_OK) return;
    snprintf(payload, sizeof(payload), "slots=%d-%d sess=%lld reason=%s %s",
             lo, hi, chain_sess, reason, view);
    chainViewStore(payload);
}

/* AqRaft per-donor JIT WRITE_FLIP. Issued by the migration worker right after
 * MGN_TXN_START so THIS donor's slots enter write-redirect-to-sg4 exactly when
 * its migration begins (instead of ansible flipping all donors up-front). The
 * sg4 external-shardgroup spec (dbid + node argv) is supplied out-of-band via
 *   CONFIG SET rdma-writeflip-spec "<sg4_dbid> <sg4_node_argv>"
 * and the worker supplies its own contiguous slot range [lo,hi]. Builds the
 * same command ansible used:
 *   RAFT.SHARDGROUP WRITE_FLIP <lo>:<hi> <dbid> 1 3 <lo> <hi> 1 0 <node_argv>
 * Loopback to self (same pattern + thread-safety caveat as rdmaMgnLogSync:
 * worker thread only, never the main thread). Returns 0 on OK / disabled,
 * -1 on hard failure. Synchronous: blocks until the raft commit replies, so
 * the redirect is in place before TRANSFER. */
static int rdmaWriteFlipSync(int lo, int hi) {
    sds spec = server.rdma_writeflip_spec;
    if (spec == NULL || sdslen(spec) == 0) return 0;   /* disabled => ansible flips */
    const char *sp = strchr(spec, ' ');
    if (sp == NULL) {
        serverLog(LL_WARNING, "WRITE_FLIP(jit): malformed rdma-writeflip-spec (need '<dbid> <node_argv>')");
        return -1;
    }
    int dbid_len = (int) (sp - spec);
    const char *node_argv = sp + 1;
    /* AqRaft 2026-11-24: the node count used to be the literal 3, so this command always
     * claimed a 3-node recipient whatever the topology. ShardGroupParse reads exactly
     * 3 + num_slots*4 + num_nodes*2 arguments, so:
     *   1-node recipient (topology_norepl.yml, no replication) -- the command is two
     *     arguments SHORT, RAFT.SHARDGROUP answers "wrong number of arguments", the
     *     worker fails at "per-donor WRITE_FLIP (post-TXN_START) failed" and the whole
     *     migration gives up without shipping a byte (observed 2026-11-24).
     *   5-node recipient -- four arguments too MANY. ShardGroupWriteFlip ignores
     *     ShardGroupParse's `consumed`, so the last two nodes were silently dropped and
     *     the write-flip spec described 3 of the 5.
     * node_argv is "<node_id> <addr>" per node, so the count is half its token count.
     * For the 3-node groups every committed result used, this computes 3 and the
     * command is byte-identical to the old one. */
    int ntok = 0;
    for (const char *q = node_argv; *q != '\0'; ) {
        while (*q == ' ') q++;
        if (*q == '\0') break;
        ntok++;
        while (*q != '\0' && *q != ' ') q++;
    }
    if (ntok < 2 || (ntok % 2) != 0) {
        serverLog(LL_WARNING,
            "WRITE_FLIP(jit): rdma-writeflip-spec carries %d node token(s); expected a "
            "non-zero even number ('<node_id> <addr>' per node)", ntok);
        return -1;
    }
    int n_nodes = ntok / 2;
    sds cmd = sdscatprintf(sdsempty(),
        "RAFT.SHARDGROUP WRITE_FLIP %d:%d %.*s 1 %d %d %d 1 0 %s",
        lo, hi, dbid_len, spec, n_nodes, lo, hi, node_argv);

    redisContext *ctx = redisConnect("127.0.0.1", server.port);
    if (ctx == NULL || ctx->err) {
        serverLog(LL_WARNING, "WRITE_FLIP(jit): redisConnect(127.0.0.1:%d) failed: %s",
                  server.port, ctx ? ctx->errstr : "(null ctx)");
        if (ctx) redisFree(ctx);
        sdsfree(cmd);
        return -1;
    }
    /* cmd is whitespace-delimited and contains no '%' (dbid=hex, addrs=digits/
     * dots/colons), so it is safe to pass as the hiredis format string — that
     * makes hiredis split it into args, which is what we want. */
    redisReply *r = redisCommand(ctx, cmd);
    int rc = -1;
    if (r == NULL) {
        serverLog(LL_WARNING, "WRITE_FLIP(jit) %d:%d: command failed: %s", lo, hi, ctx->errstr);
    } else if (r->type == REDIS_REPLY_ERROR) {
        serverLog(LL_WARNING, "WRITE_FLIP(jit) %d:%d: error reply: %s", lo, hi, r->str);
    } else {
        serverLog(LL_NOTICE, "WRITE_FLIP(jit) applied %d:%d -> sg4 (right after MGN_TXN_START)", lo, hi);
        rc = 0;
    }
    if (r) freeReplyObject(r);
    redisFree(ctx);
    sdsfree(cmd);
    return rc;
}

static void rdmaMigrationParseSlotRange(const char *spec, int *out_lo, int *out_hi);

/* AqRaft donor-side ownership handover. Issued by the migration worker right
 * after its MGN_TXN_DONE commits (the recipient holds the range durably: merged,
 * on a majority, MGN_RECP_DURABLE committed), so the donor stops serving [lo,hi] and
 * redirects clients to the recipient group at once. Before this the handover was
 * issued by the experiment's playbook after ALL donors finished, 0.7-3 s later,
 * and clients kept double-reading through the donors until then. Same command
 * the playbook used:
 *   RAFT.SHARDGROUP NARROW <hi+1>:<own_hi> <dbid> 1 3 <lo> <hi> 1 0 <node_argv>
 * with the recipient spec from rdma-writeflip-spec. Assumes the migrated range is
 * the low end of this group's range (as the playbook did). Worker thread only.
 * A repeat for the same range (resumed session, playbook) is a no-op in effect. */
static int rdmaNarrowSync(int lo, int hi) {
    sds spec = server.rdma_writeflip_spec;
    if (spec == NULL || sdslen(spec) == 0 || lo < 0 || hi < lo) return 0;
    const char *sp = strchr(spec, ' ');
    if (sp == NULL) return -1;
    int own_lo = -1, own_hi = -1;
    rdmaMigrationParseSlotRange(server.rdma_migration_redisraft_slots, &own_lo, &own_hi);
    if (own_hi < 0 || hi >= own_hi) {
        serverLog(LL_WARNING, "NARROW(donor) %d:%d: cannot derive the remaining local range "
                  "(own range %d:%d) — leaving the handover to the operator", lo, hi, own_lo, own_hi);
        return -1;
    }
    sds cmd = sdscatprintf(sdsempty(),
        "RAFT.SHARDGROUP NARROW %d:%d %.*s 1 3 %d %d 1 0 %s",
        hi + 1, own_hi, (int) (sp - spec), spec, lo, hi, sp + 1);
    int rc = -1;
    for (int attempt = 0; attempt < 3 && rc != 0; attempt++) {
        redisContext *ctx = redisConnect("127.0.0.1", server.port);
        if (ctx == NULL || ctx->err) { if (ctx) redisFree(ctx); usleep(50000); continue; }
        redisReply *r = redisCommand(ctx, cmd);   /* no '%' in cmd: see rdmaWriteFlipSync */
        if (r != NULL && r->type != REDIS_REPLY_ERROR) rc = 0;
        else serverLog(LL_WARNING, "NARROW(donor) %d:%d attempt %d failed: %s", lo, hi, attempt + 1,
                       r ? r->str : ctx->errstr);
        if (r) freeReplyObject(r);
        redisFree(ctx);
        if (rc != 0) usleep(50000);
    }
    if (rc == 0)
        serverLog(LL_NOTICE, "NARROW(donor) applied: slots %d:%d handed to the recipient group "
                  "(right after MGN_TXN_DONE); local now %d:%d", lo, hi, hi + 1, own_hi);
    sdsfree(cmd);
    return rc;
}

/* ---- AqRaft helpers (cluster_enabled bypass for RedisRaft donors) ------- *
 *
 * RedisRaft refuses to load with cluster_enabled=yes, but the migration
 * path needs slot ownership + node identity. These helpers consult
 * server.rdma_migration_redisraft_slots ("low:high") when server.cluster
 * is NULL — i.e. when RedisRaft is loaded and we're in redisraft-mode
 * for migration purposes.
 *
 * rdmaMigrationGuard: returns C_OK if this node can participate in a
 *   migration as a donor; C_ERR if not (sends client error). Replaces
 *   the legacy "server.cluster == NULL || server.cluster->myself == NULL"
 *   check.
 *
 * rdmaMigrationOwnsSlot: true if this node owns slot, via either
 *   server.cluster->slots[] (vanilla cluster) or rdma_migration_redisraft_slots.
 *
 * rdmaMigrationParseSlotRange: parse "low:high" into ints. -1 ranges
 *   on failure. Side-effect-free.
 *
 * rdmaMigrationSelfName: writes a stable 40-char identifier for this
 *   node into buf. Uses cluster->myself->name if available, else
 *   synthesizes from rdma_addr / port. */
static void rdmaMigrationParseSlotRange(const char *spec, int *out_lo, int *out_hi) {
    *out_lo = -1; *out_hi = -1;
    if (spec == NULL || *spec == '\0') return;
    const char *colon = strchr(spec, ':');
    if (colon == NULL) {
        char *end;
        long v = strtol(spec, &end, 10);
        if (*end == '\0' && v >= 0 && v < CLUSTER_SLOTS) { *out_lo = (int) v; *out_hi = (int) v; }
        return;
    }
    char *end;
    long lo = strtol(spec, &end, 10);
    if (end != colon || lo < 0 || lo >= CLUSTER_SLOTS) return;
    long hi = strtol(colon + 1, &end, 10);
    if (*end != '\0' || hi < lo || hi >= CLUSTER_SLOTS) return;
    *out_lo = (int) lo; *out_hi = (int) hi;
}

static int rdmaMigrationGuard(client *c) {
    if (server.cluster != NULL && server.cluster->myself != NULL) return C_OK;
    if (server.rdma_migration_redisraft_mode &&
        server.rdma_migration_redisraft_slots != NULL &&
        sdslen(server.rdma_migration_redisraft_slots) > 0) {
        int lo, hi;
        rdmaMigrationParseSlotRange(server.rdma_migration_redisraft_slots, &lo, &hi);
        if (lo >= 0 && hi >= lo) return C_OK;
        addReplyError(c, "rdma-migration-redisraft-slots is set but malformed (expected 'low:high')");
        return C_ERR;
    }
    addReplyError(c, "cluster mode not enabled on this node");
    return C_ERR;
}

static int rdmaMigrationOwnsSlot(int slot) {
    if (server.cluster != NULL && server.cluster->myself != NULL) {
        return server.cluster->slots[slot] == server.cluster->myself;
    }
    if (server.rdma_migration_redisraft_mode &&
        server.rdma_migration_redisraft_slots != NULL &&
        sdslen(server.rdma_migration_redisraft_slots) > 0) {
        int lo, hi;
        rdmaMigrationParseSlotRange(server.rdma_migration_redisraft_slots, &lo, &hi);
        return (lo >= 0 && slot >= lo && slot <= hi);
    }
    return 0;
}

static void rdmaMigrationSelfName(char *buf /* >= CLUSTER_NAMELEN+1 */) {
    if (server.cluster != NULL && server.cluster->myself != NULL) {
        memcpy(buf, server.cluster->myself->name, CLUSTER_NAMELEN);
        buf[CLUSTER_NAMELEN] = '\0';
        return;
    }
    /* Synthesize: "AQRAFT_" + 33 ascii of "<port>_<rand>". Stable for a
     * given instance lifetime; doesn't survive restart but that's fine
     * for in-flight migration accounting which is per-session. */
    static char synth[CLUSTER_NAMELEN + 1];
    static int initialized = 0;
    if (!initialized) {
        snprintf(synth, sizeof(synth), "AQRAFT_%05d_%08x_padddddd_padddddd_pa",
                 server.port, (unsigned int) (mstime() & 0xFFFFFFFFu));
        synth[CLUSTER_NAMELEN] = '\0';
        initialized = 1;
    }
    memcpy(buf, synth, CLUSTER_NAMELEN);
    buf[CLUSTER_NAMELEN] = '\0';
}

/* ---- Phase C: chain batch encode / apply -------------------------------- *
 *
 * Wire format (leader → followers, written into the chain landing pool):
 *
 *   [u32 magic = CHAIN_BATCH_MAGIC]
 *   [u32 n_slots]
 *   per-slot:
 *     [u32 slot_id]
 *     [u32 n_entries]
 *     per-entry:
 *       [u32 klen][key bytes]
 *       [u32 vlen][val bytes]
 *
 * This is a packed equivalent of what rdmaEncodeSlotEntries produces for
 * one slot, repeated across the batch's covered slots. Smaller than the
 * RDMAMIG-format per-slot block (which always reserves RDMAMIG_BLOCK_SIZE_BYTES
 * = 2 MiB) because the chain pool is shared across slots and sized for
 * actual content. */

#define CHAIN_BATCH_MAGIC 0xC4A1F00DU

/* Encode the kvstore entries for the given slots into buf. Returns the
 * number of bytes written, or 0 on failure (e.g. buf too small). Callable
 * from main thread; iterates via kvstoreDictIterator the same way
 * rdmaEncodeSlotEntries does. */
/* rdmaApplySlotBlock — raw r_allocator block installer (Patch 9).
 *
 * The donor's TRANSFER step now ships its r_allocator block byte-for-byte.
 * Each kvobj segment in the block is fully self-contained:
 *  - kvobj struct (robj header with iskvobj=1, encoding=OBJ_ENCODING_R_ALLOCATOR,
 *    data_offset = (slot << 18) | value_offset_within_segment).
 *  - embedded key sds at (kv+1)+1.
 *  - embedded value sds at (kv+1)+1+key_sds_size.
 *
 * Only kv->ptr (absolute pointer to the embedded value sds) needs fixup
 * after RDMA-WRITE — recompute it from kv->data_offset which stores the
 * in-segment value offset. Then kvstoreDictAddRaw the kvobj directly,
 * skipping the per-key r_allocator_insert_kvobj + sdsnewlen allocations
 * the old wire-format path required. */

typedef struct {
    redisDb *db;
    int slot;
    int installed;
    int skipped_existing;
    int skipped_invalid;
    dict *shadow;  /* optional: when non-NULL, install into this dict (shadow path); */
                   /* when NULL, install directly into db->keys (chain follower path). */
    uint64_t crc;        /* debug (rdma_reshard_debug_bytes): CRC64 of installed segment data */
    uint32_t crc_nseg;   /* segments walked */
    size_t   crc_bytes;  /* data bytes checksummed (header-skipped) */
} applySlotCtx;

/* AqRaft recipient tombstones, scoped to the migration session.
 *
 * A slot is "in session" from the apply of MGN_RECP_TXN_START covering it until
 * its MGN_RECP_TXN_DONE has applied AND this node has merged the slot's blocks.
 * Both entries reach every recipient replica through the Raft log, so every
 * replica (incl. one promoted later) opens and closes the window at the same
 * log position. While a slot is in session every key deleted in it is
 * remembered; deletes reach all replicas through the log too, so they hold the
 * same set. Merges check it under the slot write lock (see dbGenericDelete), so
 * a DEL is either seen by the merge or deletes what it installed. Without this a
 * DEL that lands before the slot's merge — or before a recovery re-ship/re-merge —
 * is undone by the donor's copy.
 *
 * The slot's tombstones are dropped when the session closes here: no merge of
 * the slot can happen again once RECP_TXN_DONE is committed and the local merge
 * is done. A replica that never receives the slot's blocks keeps them (safe). */
#define TOMB_SLOT_NONE    0   /* no session: deletes are not recorded */
#define TOMB_SLOT_ACTIVE  1   /* RECP_TXN_START applied, no RECP_TXN_DONE yet */
#define TOMB_SLOT_CLOSING 2   /* RECP_TXN_DONE applied, local merge still pending */
static dict           *g_tombstones = NULL;
static pthread_mutex_t g_tombstones_mu = PTHREAD_MUTEX_INITIALIZER;
static _Atomic long    g_tombstones_n = 0;
static _Atomic unsigned char g_tomb_slot[CLUSTER_SLOTS];
static _Atomic int     g_tomb_slots_in_session = 0;
/* FIX 2026-11-12: sticky -- set at the first MGN_RECP_TXN_START this node ever
 * applies, never cleared. g_tomb_slots_in_session drops to 0 in the gaps between
 * batches, and an earlier attempt keyed the handover test on it: the test then
 * switched off in those gaps and let writes through for ranges the donor still
 * owned (one such write at t=17.573 produced a divergent copy that reads later
 * served). A donor never applies RECP_TXN_START, so this stays 0 there. */
static _Atomic int     g_mig_recipient = 0;
/* Tombstones currently held per slot. The merge checks every key it installs;
 * with one global count it took g_tombstones_mu for each of them as soon as any
 * key anywhere had been deleted (17 of 64 sampled pool-worker stacks in
 * rdmaTombstoneHas). A slot with no tombstone needs no lookup. Read and written
 * under the slot's write lock like the set itself. */
static _Atomic int     g_tomb_cnt[CLUSTER_SLOTS];

static dictType tombstoneDictType = {
    .hashFunction  = dictSdsHash,
    .keyCompare    = dictSdsKeyCompare,
    .keyDestructor = dictSdsDestructor,
};

void rdmaTombstoneAdd(sds key) {
    if (atomic_load_explicit(&g_tomb_slots_in_session, memory_order_relaxed) == 0) return;
    int slot = keyHashSlot(key, sdslen(key));
    pthread_mutex_lock(&g_tombstones_mu);
    /* FIX 2026-11-11: record the delete for ANY slot while a migration is in
     * flight on this node, not only one whose own batch has opened its session.
     *
     * A recipient advertises its whole target range from cluster creation and
     * receives it one batch at a time, so it takes deletes for batches whose
     * session has not opened. Measured on a 5-replica HEALTHY run: 201 of 277
     * deletes landed in that window and left no tombstone, and a further 88 were
     * for keys a plain SET had already created locally (a correct delete, but
     * still untombstoned). Either way rdmaTombstoneHas() then says "no", the GET
     * slot-meta comes back flags=0, the client's nil is non-authoritative, and
     * resolveRecipientMiss serves the donor's frozen copy -- a deleted key
     * resurrected as a stale read (donorfb:rflags=0 on every one measured).
     *
     * Deliberately NOT done by widening the session window itself: g_tomb_slot[]
     * also drives rdmaKeyNeedsDonor, so marking the range ACTIVE would make the
     * admission gate reject DEL/RMW across the whole unreceived range -- the
     * TRYAGAIN storm this avoids. Recording a tombstone costs no liveness.
     *
     * GC is unchanged and still correct: tombstoneGcRange drops a slot's set
     * once that slot is CLOSING and merged, which every slot of the recipient's
     * range reaches when its own batch completes. The global in-session test
     * above still bounds this to a node with a migration actually in flight, so
     * a donor or an idle cluster records nothing. */
    if (g_tombstones == NULL) g_tombstones = dictCreate(&tombstoneDictType);
    if (dictFind(g_tombstones, key) == NULL) {
        dictAdd(g_tombstones, sdsdup(key), NULL);
        atomic_fetch_add_explicit(&g_tombstones_n, 1, memory_order_relaxed);
        atomic_fetch_add_explicit(&g_tomb_cnt[slot], 1, memory_order_relaxed);
    }
    pthread_mutex_unlock(&g_tombstones_mu);
}

int rdmaTombstoneHas(sds key) {
    if (atomic_load_explicit(&g_tombstones_n, memory_order_relaxed) == 0) return 0;
    pthread_mutex_lock(&g_tombstones_mu);
    int has = (g_tombstones != NULL && dictFind(g_tombstones, key) != NULL);
    pthread_mutex_unlock(&g_tombstones_mu);
    return has;
}

/* Close the session of every CLOSING slot in [lo,hi] that this node has fully
 * merged: drop the slot's tombstones and stop recording deletes for it. */
static void tombstoneGcRange(int lo, int hi) {
    unsigned char *drop = NULL;
    int n_slots = 0;
    long dropped = 0;
    pthread_mutex_lock(&g_tombstones_mu);
    for (int s = lo; s <= hi; s++) {
        if (atomic_load(&g_tomb_slot[s]) != TOMB_SLOT_CLOSING) continue;
        if (!rdmaInvSlotFullyMerged(s)) continue;
        if (drop == NULL) drop = zcalloc(CLUSTER_SLOTS);
        drop[s] = 1;
        n_slots++;
        atomic_store(&g_tomb_slot[s], TOMB_SLOT_NONE);
        atomic_fetch_sub_explicit(&g_tomb_slots_in_session, 1, memory_order_relaxed);
    }
    if (drop != NULL && g_tombstones != NULL) {
        dictIterator *di = dictGetSafeIterator(g_tombstones);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            sds k = dictGetKey(de);
            int ks = keyHashSlot(k, sdslen(k));
            if (!drop[ks]) continue;
            atomic_store_explicit(&g_tomb_cnt[ks], 0, memory_order_relaxed);
            dictDelete(g_tombstones, k);
            dropped++;
        }
        dictReleaseIterator(di);
        atomic_fetch_sub_explicit(&g_tombstones_n, dropped, memory_order_relaxed);
    }
    pthread_mutex_unlock(&g_tombstones_mu);
    if (drop != NULL) {
        zfree(drop);
        /* A follower closes slot by slot as its merge finishes: keep that quiet. */
        serverLog((lo == hi && dropped == 0) ? LL_VERBOSE : LL_NOTICE,
                  "AqRaft tombstones: session closed for %d slots in %d-%d, "
                  "dropped %ld tombstones", n_slots, lo, hi, dropped);
    }
}

/* MGN_RECP_TXN_START applied for slots [lo,hi]. The redisraft module calls this
 * and rdmaTombstoneSessionDone from its apply path (weak symbols). */
void rdmaTombstoneSessionStart(int lo, int hi) {
    atomic_store_explicit(&g_mig_recipient, 1, memory_order_relaxed);
    if (lo < 0) lo = 0;
    if (hi >= CLUSTER_SLOTS) hi = CLUSTER_SLOTS - 1;
    pthread_mutex_lock(&g_tombstones_mu);
    for (int s = lo; s <= hi; s++) {
        if (atomic_exchange(&g_tomb_slot[s], TOMB_SLOT_ACTIVE) == TOMB_SLOT_NONE)
            atomic_fetch_add_explicit(&g_tomb_slots_in_session, 1, memory_order_relaxed);
    }
    pthread_mutex_unlock(&g_tombstones_mu);
}

/* 1 iff every slot of [lo,hi] is in an open session (RECP_TXN_START applied and
 * not closed) on this node. Called by the redisraft module (weak symbol). */
int rdmaTombstoneSessionIsOpen(int lo, int hi) {
    if (lo < 0 || hi >= CLUSTER_SLOTS || hi < lo) return 0;
    for (int s = lo; s <= hi; s++)
        if (atomic_load(&g_tomb_slot[s]) != TOMB_SLOT_ACTIVE) return 0;
    return 1;
}

/* MGN_RECP_TXN_DONE applied for slots [lo,hi]. */
void rdmaTombstoneSessionDone(int lo, int hi) {
    if (lo < 0) lo = 0;
    if (hi >= CLUSTER_SLOTS) hi = CLUSTER_SLOTS - 1;
    pthread_mutex_lock(&g_tombstones_mu);
    for (int s = lo; s <= hi; s++) {
        unsigned char active = TOMB_SLOT_ACTIVE;
        atomic_compare_exchange_strong(&g_tomb_slot[s], &active, TOMB_SLOT_CLOSING);
    }
    pthread_mutex_unlock(&g_tombstones_mu);
    tombstoneGcRange(lo, hi);
}

/* This node finished merging `slot` (call after the inventory's merged mark). */
static void rdmaTombstoneSlotMerged(int slot) {
    if (atomic_load(&g_tomb_slot[slot]) == TOMB_SLOT_CLOSING) tombstoneGcRange(slot, slot);
}

/* AqRaft recipient admission, for slots in a migration session. A DEL or read-modify-write
 * whose answer depends on the key's CURRENT value can't be decided here while the
 * donor's copy may still arrive: the key is absent, not tombstoned, and this node
 * has not merged the slot. Executing it would act on "absent" (DEL replies 0, INCR
 * starts from 0) although the donor's value is the current one. Reply TRYAGAIN
 * (the client retries; it is never appended to the log), until the slot is merged
 * here. Checked on the raw client request, before RedisRaft appends it, so it is
 * a leader-local admission decision and the log stays deterministic. Plain SET
 * needs no gate (overwrite; don't-clobber keeps it). Reads are resolved by the
 * client from the GET slot-meta flags. */
static int rdmaKeyNeedsDonor(client *c, robj *key) {
    int slot = keyHashSlot(key->ptr, sdslen(key->ptr));
    /* FIX 2026-11-11: this used to decline for any slot whose own migration
     * batch had not opened its session:
     *
     *     if (atomic_load(&g_tomb_slot[slot]) == TOMB_SLOT_NONE) return 0;
     *
     * But the recipient advertises its whole target range from cluster creation,
     * so it takes DEL/RMW for batches it has not received, and there a DEL
     * executes against an absent key and REPLIES 0 although the donor still
     * holds the current value (measured: lin:9:2, read c17-327 from the donor at
     * t=15.211, DEL -> 0 on the recipient at t=15.675).
     *
     * Dropping that test costs TRYAGAIN only for keys that are genuinely absent
     * on an unmerged slot, because the tests below still require the slot
     * unmerged, the key untombstoned and absent locally. The caller has already
     * established that a migration is in flight on this node, which is never
     * true on a donor. */
    if (rdmaInvSlotFullyMerged(slot)) return 0;
    if (rdmaTombstoneHas(key->ptr)) return 0;
    return lookupKeyReadWithFlags(c->db, key, LOOKUP_NOEFFECTS) == NULL;
}

/* FIX 2026-11-12: has the donor handed this slot over to us yet?
 *
 * A recipient advertises its whole target range from cluster creation, but the
 * donor releases it one batch at a time (RAFT.SHARDGROUP WRITE_FLIP). Our own
 * session for a batch opens within ~6 ms of that flip, so this is a local and
 * accurate answer to "are writes for this slot mine".
 *
 * Until then the DONOR still owns and serves the slot, and accepting a write
 * here creates a SECOND live copy: measured as two consecutive DELs both
 * replying 1 with no write between them (lin:195:3, slot 2690, batch 4 -- writes
 * landed here from t=15.6 s while that range did not flip until t=19.65 s).
 *
 * Three guards, each needed:
 *   g_mig_recipient   - sticky, so the test survives the gaps between batches
 *                       where g_tomb_slots_in_session is 0 (the bug in the first
 *                       attempt). Never true on a donor.
 *   rdmaSlotLocallyOwned - bounds it to slots we advertise, so a misrouted key
 *                       still gets the module's -MOVED instead of a TRYAGAIN loop.
 *   session/merged    - the actual handover signal. */
static int rdmaSlotNotHandedOver(int slot) {
    if (!atomic_load_explicit(&g_mig_recipient, memory_order_relaxed)) return 0;
    if (slot < 0 || slot >= CLUSTER_SLOTS) return 0;
    if (rdmaSlotLocallyOwned != NULL && !rdmaSlotLocallyOwned(slot)) return 0;
    if (atomic_load(&g_tomb_slot[slot]) != TOMB_SLOT_NONE) return 0;  /* session open */
    return !rdmaInvSlotFullyMerged(slot);                             /* already ours */
}

int rdmaRejectUnmergedRmw(client *c) {
    int in_session = atomic_load_explicit(&g_tomb_slots_in_session, memory_order_relaxed) != 0;
    int recipient  = atomic_load_explicit(&g_mig_recipient, memory_order_relaxed) != 0;
    if (!in_session && !recipient) return 0;
    if (c->argc < 2) return 0;
    const char *name = c->argv[0]->ptr;
    int first = 1, last = 1, step = 1;   /* key argv positions */
    int rmw_op = 1;   /* 0 = plain overwrite: handed-over test only */
    if (!strcasecmp(name, "del") || !strcasecmp(name, "unlink")) {
        last = c->argc - 1;
    } else if (!strcasecmp(name, "set")) {
        /* Only the conditional / value-returning forms depend on the old value. */
        int rmw = 0;
        for (int j = 3; j < c->argc; j++) {
            const char *o = c->argv[j]->ptr;
            if (!strcasecmp(o, "nx") || !strcasecmp(o, "xx") || !strcasecmp(o, "get") ||
                !strcasecmp(o, "keepttl") || !strcasecmp(o, "ifeq")) rmw = 1;
        }
        if (!rmw) rmw_op = 0;
    } else if (!(!strcasecmp(name, "incr") || !strcasecmp(name, "decr") ||
                 !strcasecmp(name, "incrby") || !strcasecmp(name, "decrby") ||
                 !strcasecmp(name, "incrbyfloat") || !strcasecmp(name, "append") ||
                 !strcasecmp(name, "getdel") || !strcasecmp(name, "getset") ||
                 !strcasecmp(name, "getex") || !strcasecmp(name, "setnx") ||
                 !strcasecmp(name, "setrange") || !strcasecmp(name, "expire") ||
                 !strcasecmp(name, "pexpire") || !strcasecmp(name, "expireat") ||
                 !strcasecmp(name, "pexpireat") || !strcasecmp(name, "persist"))) {
        return 0;
    }
    for (int j = first; j <= last && j < c->argc; j += step) {
        robj *k = c->argv[j];
        /* Not handed over -> refuse EVERY write, plain SET included. The plain
         * SET is what creates the divergent copy, so exempting it (as the old
         * RMW-only gate did) leaves the bug open. */
        if (rdmaSlotNotHandedOver(keyHashSlot(k->ptr, sdslen(k->ptr)))) return 1;
        if (in_session && rmw_op && rdmaKeyNeedsDonor(c, k)) return 1;  /* TRYAGAIN */
    }
    return 0;
}

/* Merge-time check: key already live (don't-clobber) or deleted here (tombstone). */
static int rdmaMergeSkipKey(redisDb *db, int slot, sds k) {
    if (kvstoreDictFind(db->keys, slot, k) != NULL) return 1;
    /* The slot's session is closed on this node: it has already merged the slot
     * and no longer records deletes for it. A merge that still arrives now is a
     * leftover of an earlier delivery of the same range (a batch this node
     * received as leader, was deposed before merging, and then merged at its
     * next promotion). Installing from it would bring back keys deleted since
     * the close (lin violation in S1: DEL, three nil reads, then the donor's old
     * value again). Nothing in it is missing here, so skip it all. */
    if (slot >= 0 && slot < CLUSTER_SLOTS &&
        atomic_load(&g_tomb_slot[slot]) == TOMB_SLOT_NONE &&
        rdmaInvSlotFullyMerged(slot)) return 1;
    if (slot >= 0 && slot < CLUSTER_SLOTS &&
        atomic_load_explicit(&g_tomb_cnt[slot], memory_order_relaxed) == 0) return 0;
    return rdmaTombstoneHas(k);
}

static void applySlotCb(void *seg_payload, size_t seg_payload_size, void *user) {
    applySlotCtx *c = (applySlotCtx *) user;
    kvobj *kv = (kvobj *) seg_payload;
    if (server.rdma_reshard_debug_bytes) {
        /* CRC the key+value DATA (header skipped) of every segment the walk
         * yields, so the recipient checksums EXACTLY the bytes the apply path
         * consumes — no separate read of a recyclable landing-pool buffer that
         * could race. Byte-for-byte comparable to the donor SRC walk. */
        size_t _hdr = (size_t)((char *)(kv + 1) - (char *)kv);
        if (seg_payload_size > _hdr) {
            c->crc = crc64(c->crc, (const unsigned char *)(kv + 1), seg_payload_size - _hdr);
            c->crc_bytes += seg_payload_size - _hdr;
        }
        c->crc_nseg++;
    }
    /* Sanity #1: an r_allocator-format segment carries a self-describing
     * kvobj. iskvobj is 1 bit, encoding is 4 bits — together 5 bits of
     * filtering. With thousands of segments scanned, garbage that happens
     * to satisfy these two checks will sneak past at ~1/32 rate; further
     * validation below catches the rest. */
    if (kv->iskvobj != 1 || kv->encoding != OBJ_ENCODING_R_ALLOCATOR) {
        c->skipped_invalid++;
        return;
    }
    /* AqRaft: skip DEAD kvobjs. Freeing an R_ALLOCATOR kvobj that lives in a
     * registered (foreign) block only orphans its segment — the header keeps
     * iskvobj=1/encoding=R_ALLOCATOR and the segment stays marked used, with
     * refcount dropped to 0. Donor keys live in such blocks (snapshot restore,
     * earlier migrations), so every overwrite/DEL on the donor leaves the old
     * version in the shipped block. Adopting it installs a stale value (or, if
     * it is walked before the live copy, dictAddOrFind keeps it instead of the
     * live one) and a later overwrite panics: illegal decrRefCount refcount 0. */
    if (kv->refcount <= 0) {
        static _Atomic long long dead_skipped = 0;
        long long n = atomic_fetch_add_explicit(&dead_skipped, 1, memory_order_relaxed) + 1;
        if ((n & 0x1FFFF) == 1)
            serverLog(LL_NOTICE, "RDMA walk: skipped dead (refcount<=0) kvobj #%lld (slot=%d)",
                      n, c->slot);
        return;
    }
    unsigned val_off = R_ALLOC_GET_OFFSET(kv);
    if (val_off == 0 || val_off >= seg_payload_size) {
        c->skipped_invalid++;
        return;
    }
    /* Sanity #2 (AqRaft Patch 18): validate the embedded key sds layout
     * BEFORE we let dictAddOrFind hash it. kvobjGetKey reads hdr_size from
     * the byte right after the robj header, then advances 1+hdr_size to
     * reach the sds char data; siphash then calls sdslen which reads more
     * metadata. If hdr_size is garbage (random byte 0..255) the key ptr
     * lands off in space and siphash dereferences invalid memory -> SEGV.
     * Valid sds hdr_size is one of {0, 2, 4, 8, 16} for sdshdr5/8/16/32/64,
     * and the resulting key sds end must fit inside the segment. */
    unsigned char *kv_data = (unsigned char *)(kv + 1);
    /* Bounds: kv_data must be inside the segment payload. */
    if ((char *)kv_data >= (char *)kv + seg_payload_size) {
        c->skipped_invalid++;
        return;
    }
    uint8_t hdr_size = *kv_data;
    /* Strict allowlist of sds header sizes. sdsHdrSize() returns the byte
     * count of the sds header INCLUDING the 1-byte flags/type field, which
     * is one of {1, 3, 5, 9, 17} for sdshdr5/sdshdr8/sdshdr16/sdshdr32/sdshdr64
     * respectively (see redis/src/sds.h). Anything else = garbage. */
    if (hdr_size != 1 && hdr_size != 3 && hdr_size != 5 &&
        hdr_size != 9 && hdr_size != 17) {
        c->skipped_invalid++;
        return;
    }
    /* The key sds char* lives at kv_data + 1 + hdr_size. It must be
     * inside the segment payload, and the implied value-offset must come
     * after the key. */
    size_t key_meta_end_off = (size_t)((char *)kv_data - (char *)kv) + 1 + hdr_size;
    if (key_meta_end_off >= seg_payload_size || key_meta_end_off >= val_off) {
        c->skipped_invalid++;
        return;
    }
    /* Repoint kv->ptr to the embedded value sds at its in-segment offset.
     * The donor's address space is irrelevant — the offset is stable. */
    kv->ptr = (char *) kv + val_off;
    /* Slot field in data_offset is the DONOR's slot id; recipient uses the
     * same slot ids during migration so no re-pack is needed. */
    if (c->shadow != NULL) {
        /* Shadow path: dictAdd into shadow dict (key = kvobj, no_value=1). */
        dictAddOrFind(c->shadow, kv);
        c->installed++;
    } else {
        dictEntry *existing = NULL;
        if (rdmaTombstoneHas(kvobjGetKey(kv))) return;  /* deleted here */
        dictEntry *added = kvstoreDictAddRaw(c->db->keys, c->slot, kv, &existing);
        if (added != NULL) {
            c->installed++;
        } else {
            /* Don't-clobber: live kvstore already has this key (client wrote
             * during migration window). Leave the kvobj orphaned in the
             * received block (block is registered to r_allocator and never
             * freed for the lifetime of the session). */
            c->skipped_existing++;
        }
    }
}

int rdmaApplySlotBlock(redisDb *db, int slot, const char *buf, size_t buf_size) {
    if (slot < 0 || slot >= CLUSTER_SLOTS) return 0;
    if (buf == NULL || buf_size < 2 * sizeof(uint32_t)) return 0;
    applySlotCtx c = { db, slot, 0, 0, 0, NULL };
    /* The block was DMA'd into a region already prologued by
     * r_allocator_register_existing_block / init_bloc_layout, so the segment
     * walk respects the same layout the donor emits. */
    r_allocator_walk_used_segments((char *) buf, applySlotCb, &c);
    /* AqRaft Patch 17 (RESTORED — DIAGNOSTIC): sanitize the donor block (see
     * the leader path in rdmaBackpatchSlotFillShadow). */
    r_allocator_sanitize_imported_block((char *) buf);
    /* The freelist for this slot is stale (init_bloc_layout said "whole block
     * is one free segment", but now donor's used segments occupy it). Reset
     * so any subsequent client write to this slot allocates a fresh block. */
    r_allocator_reset_freelist_for_slot(slot);
    if (c.installed > 0 || c.skipped_invalid > 0) {
        serverLog(LL_VERBOSE,
            "CHAIN apply: slot=%d installed=%d skipped_existing=%d "
            "skipped_invalid=%d",
            slot, c.installed, c.skipped_existing, c.skipped_invalid);
    }
    return c.installed;
}

/* ---- Phase B.5 chain establishment helper ------------------------------- */

/* One-shot detached pthread arg: chain-establish job. Owns all fields. */
typedef struct {
    long long src_mig_id;
    long long pool_bytes;
    int n_peers;
    sds *hosts;
    int *ports;
    int slot_lo, slot_hi;   /* the session's slot range; -1 = none (warm-up) */
} chainEstablishJob;

static void chainViewPublish(long long chain_sess, int lo, int hi, const char *reason);

static void *chainEstablishThread(void *arg) {
    chainEstablishJob *job = arg;
    char errbuf[256] = {0};
    const char **host_arr = zmalloc((size_t) job->n_peers * sizeof(char *));
    for (int i = 0; i < job->n_peers; i++) host_arr[i] = (const char *) job->hosts[i];
    int rc = rdmaLeaderChainEstablish(job->src_mig_id, job->pool_bytes,
                                      job->n_peers, host_arr, job->ports,
                                      errbuf, sizeof(errbuf));
    if (rc != C_OK) {
        serverLog(LL_WARNING,
            "CHAIN: leaderEstablish sess=%lld failed: %s",
            job->src_mig_id, errbuf);
    } else {
        serverLog(LL_NOTICE,
            "CHAIN: leaderEstablish sess=%lld OK (%d followers)",
            job->src_mig_id, job->n_peers);

        /* AqRaft Patch 15: pre-register the leader's src pool HERE, off the
         * main thread. The ibv_reg_mr for 2.86 GB takes ~3 sec — if we let
         * rdmaLeaderChainForwardPerSlot lazy-init it on the main thread the
         * first time a backpatch batch finishes, the event loop stalls past
         * the raft check-quorum window (election_timeout * 2 = 2000ms) and
         * the leader steps down. */
        char ensure_err[256] = {0};
        /* AqRaft 2026-11-06: not for the warm-up session a newly elected leader starts
         * (ids >= 9e17, see CHAIN_WARM_SESS_MIN). Registering the follower-forward twins
         * of every landing pool takes ~0.3 s of page pinning, and the first re-sent
         * round's block registration waited out all of it (S1/S6: REGISTER-BLOCK-SLOTS
         * answered the same millisecond "twins ensured" was logged, the copy 0.3 s after
         * the donor re-shipped). The forwarder registers its own pool's twin on demand
         * (rdmaLandingFwdBufFor), and the real session that follows still runs this. */
        if (job->src_mig_id >= 900000000000000000LL) {
            serverLog(LL_NOTICE,
                "CHAIN: sess=%lld warm-up -- landing twins left to the real session",
                job->src_mig_id);
        } else if (rdmaLeaderChainEnsureSrcPool(job->src_mig_id, ensure_err,
                                         sizeof(ensure_err)) != C_OK) {
            serverLog(LL_WARNING,
                "CHAIN: sess=%lld src pool pre-register failed: %s "
                "(will fall back to main-thread lazy-init)",
                job->src_mig_id, ensure_err);
        }
        chainViewPublish(job->src_mig_id, job->slot_lo, job->slot_hi, "establish");
    }
    zfree(host_arr);
    for (int i = 0; i < job->n_peers; i++) sdsfree(job->hosts[i]);
    zfree(job->hosts);
    zfree(job->ports);
    zfree(job);
    return NULL;
}

/* AqRaft Patch 16(B/C/D) chainForwardJob + chainForwardWorker definitions live
 * further down, after `backpatchBatch` is fully declared (around line 1410)
 * and after `backpatchFinalize` is defined. Forward-declared here so
 * mergeBackpatchTick can spawn the worker. */
struct chainForwardJob;
static void *chainForwardWorker(void *arg);

/* Parse "host1:port1 host2:port2 ..." from rdma_chain_followers, spawn one
 * detached pthread to drive rdmaLeaderChainEstablish. Returns immediately;
 * the main thread is never blocked by RDMA QP setup. Called from
 * DONE-SLOTS-INIT (main thread). */
static void rdmaChainSpawnEstablish(long long src_mig_id, long long pool_bytes,
                                    sds followers_str, int slot_lo, int slot_hi) {
    /* Skip if a chain is already established for this session (e.g., a
     * retry of DONE-SLOTS-INIT). rdmaLeaderChainAckCount returns -1 when
     * no state exists, ≥ 0 once leaderEstablishChain has stored state. */
    if (rdmaLeaderChainAckCount(src_mig_id) >= 0) {
        serverLog(LL_VERBOSE,
            "CHAIN: leaderEstablish sess=%lld already in progress/done",
            src_mig_id);
        return;
    }

    int count;
    sds *tokens = sdssplitlen(followers_str, sdslen(followers_str),
                              " ", 1, &count);
    if (tokens == NULL || count == 0) {
        if (tokens) sdsfreesplitres(tokens, count);
        serverLog(LL_WARNING,
            "CHAIN: rdma-chain-followers empty after split — skipping");
        return;
    }

    /* Filter out empty tokens (multiple spaces in config). */
    chainEstablishJob *job = zcalloc(sizeof(*job));
    job->src_mig_id = src_mig_id;
    job->pool_bytes = pool_bytes;
    job->slot_lo = slot_lo;
    job->slot_hi = slot_hi;
    job->hosts = zmalloc((size_t) count * sizeof(sds));
    job->ports = zmalloc((size_t) count * sizeof(int));
    for (int i = 0; i < count; i++) {
        if (sdslen(tokens[i]) == 0) continue;
        int sub;
        sds *hp = sdssplitlen(tokens[i], sdslen(tokens[i]), ":", 1, &sub);
        if (hp == NULL || sub != 2) {
            serverLog(LL_WARNING,
                "CHAIN: rdma-chain-followers token '%s' is not host:port — skipping",
                tokens[i]);
            if (hp) sdsfreesplitres(hp, sub);
            continue;
        }
        long long port_ll;
        if (string2ll(hp[1], sdslen(hp[1]), &port_ll) == 0 ||
            port_ll <= 0 || port_ll > 65535) {
            serverLog(LL_WARNING,
                "CHAIN: rdma-chain-followers '%s' has invalid port — skipping",
                tokens[i]);
            sdsfreesplitres(hp, sub);
            continue;
        }
        job->hosts[job->n_peers] = sdsdup(hp[0]);
        job->ports[job->n_peers] = (int) port_ll;
        job->n_peers++;
        sdsfreesplitres(hp, sub);
    }
    sdsfreesplitres(tokens, count);

    if (job->n_peers == 0) {
        zfree(job->hosts);
        zfree(job->ports);
        zfree(job);
        serverLog(LL_WARNING,
            "CHAIN: rdma-chain-followers had no valid entries");
        return;
    }

    pthread_t tid;
    if (pthread_create(&tid, NULL, chainEstablishThread, job) != 0) {
        serverLog(LL_WARNING,
            "CHAIN: pthread_create for chainEstablishThread failed");
        for (int i = 0; i < job->n_peers; i++) sdsfree(job->hosts[i]);
        zfree(job->hosts);
        zfree(job->ports);
        zfree(job);
        return;
    }
    pthread_detach(tid);
    serverLog(LL_NOTICE,
        "CHAIN: spawned chainEstablishThread sess=%lld n_followers=%d "
        "pool_bytes=%lld",
        src_mig_id, job->n_peers, pool_bytes);
}

/* ---- Connection cache ---------------------------------------------------- */

/* Cache an RDMA connection keyed by client id, so subsequent RPCs from the
 * same control client can recover the cm_id and slot-buffer metadata. */
static void rdmaAddConnection(client *c, struct rdmamig_server *s_rdma) {
    rdmaCachedConnection *cs = zmalloc(sizeof(*cs));
    cs->s = s_rdma;
    cs->db = c->db;
    cs->c = c;
    cs->number_of_assigned_slots = 0;

    sds key = sdsfromlonglong(c->id);
    dictAdd(server.rdma_cached_connections, key, cs);
}

static rdmaCachedConnection *rdmaGetConnection(client *c) {
    sds key = sdsfromlonglong(c->id);
    rdmaCachedConnection *cs = dictFetchValue(server.rdma_cached_connections, key);
    sdsfree(key);
    return cs;
}

/* ---- INIT-CLIENT / INIT-SERVER ------------------------------------------ */

void rdmaInitClientCommand(client *c) {
    /* argv[0]=RDMA argv[1]=INIT-CLIENT argv[2]=ip argv[3]=port */
    char *ip = c->argv[2]->ptr;
    char *port = c->argv[3]->ptr;

    struct rdmamig_client *ci = rdmamig_client_create(ip, port);
    if (ci == NULL) {
        addReplyError(c, "rdmamig_client_create failed");
        return;
    }
    if (rdmamig_client_connect(ci) != 0) {
        addReplyError(c, "RDMA connect failed");
        zfree(ci);
        return;
    }

    if (server.rdma_client != NULL) {
        zfree(server.rdma_client);
    }
    server.rdma_client = ci;
    addReply(c, shared.ok);
}

/* Chunk notices over RDMA (see rdmaChunkLanded / rdmaChunkNoticeRecv below). */
static void rdmaChunkNoticeRecv(const void *data, uint32_t len, void *arg);
static int g_chunk_notice_rx = 0;   /* a migration listener with a receive ring exists */

void rdmaInitServerCommand(client *c) {
    /* argv[0]=RDMA argv[1]=INIT-SERVER argv[2]=port */
    char *rdma_server_port = c->argv[2]->ptr;
    serverLog(LL_NOTICE, "RDMA INIT-SERVER: client_id=%llu requesting RDMA listener on port %s",
              (unsigned long long) c->id, rdma_server_port);

    /* AqRaft roll-forward recovery: PER-PORT idempotent bind. Normal donors each
     * use a distinct rdma_migration_port, so each creates its own listener (no
     * change). But a re-elected donor leader resuming a migration re-uses the
     * SAME shardgroup port as the crashed donor -- whose listener is still bound
     * here, so a fresh rdmamig_server_create would fail to re-bind. Reuse the
     * existing listener for that port; its accept thread takes the resuming
     * donor as a new cm_id (per-cm_id routing, shared PD -> no cross-wiring). */
    static struct { char port[16]; struct rdmamig_server *sv; } port_servers[16];
    static int port_servers_n = 0;
    struct rdmamig_server *s = NULL;
    for (int i = 0; i < port_servers_n; i++)
        if (strcmp(port_servers[i].port, rdma_server_port) == 0) { s = port_servers[i].sv; break; }
    if (s != NULL) {
        serverLog(LL_NOTICE, "RDMA INIT-SERVER: reusing existing RDMA listener on port %s "
                  "for a new peer (resuming donor leader)", rdma_server_port);
    } else {
        s = rdmamig_server_create_recv(rdma_server_port, rdmaChunkNoticeRecv, NULL);
        if (s != NULL) g_chunk_notice_rx = 1;
        if (s == NULL) {
            serverLog(LL_WARNING, "RDMA INIT-SERVER: rdmamig_server_create(%s) failed", rdma_server_port);
            addReplyError(c, "rdmamig_server_create failed");
            return;
        }
        if (port_servers_n < 16) {
            strncpy(port_servers[port_servers_n].port, rdma_server_port, sizeof(port_servers[0].port) - 1);
            port_servers[port_servers_n].port[sizeof(port_servers[0].port) - 1] = '\0';
            port_servers[port_servers_n].sv = s;
            port_servers_n++;
        }
        if (server.rdma_server == NULL) server.rdma_server = s;
        serverLog(LL_NOTICE, "RDMA INIT-SERVER: bound RDMA listener on port %s", rdma_server_port);
    }
    rdmaAddConnection(c, s);
    serverLog(LL_NOTICE, "RDMA INIT-SERVER: client_id=%llu cached connection, awaiting donor",
              (unsigned long long) c->id);
    addReply(c, shared.ok);
}

/* ---- REGISTER-BLOCK-SLOTS ----------------------------------------------- */

/* Phase 4d (callback-RPC variant): registerJob carries the source's call-back
 * host:port + a register_id so the recipient's worker thread, after finishing
 * the heavy ibv_reg_mr loop, can dial back to the source and deliver the
 * results via a fresh hiredis connection issuing `RDMA REGISTER-RESULT`.
 * No blockClient on the recipient — the recipient just replies +OK
 * immediately. */
typedef struct registerJob {
    rdmaCachedConnection *conn;
    int        n_pairs;
    int       *slot_ids;
    int       *n_blocks_per_slot;
    rdmaRemoteBufferInfo *result;
    int        total_buffers;
    int        has_error;
    char       err_msg[256];
    /* Callback target on the source side (parsed from REGISTER-BLOCK-SLOTS). */
    char       register_id[64];     /* unique correlation id */
    char       src_host[128];       /* source's host */
    int        src_port;            /* source's master Redis port */
} registerJob;

static void *registerWorkerThread(void *arg);

/* RDMA REGISTER-BLOCK-SLOTS <register_id> <src-host> <src-port>
 *                            SLOTS <slot> <nblocks> [<slot> <nblocks> ...]
 *
 * Recipient side (Phase 4d callback-RPC variant): records the callback
 * coordinates (register_id + src-host + src-port), enqueues a worker job
 * to do the heavy ibv_reg_mr loop, and replies +OK immediately. The
 * worker thread, when done, opens a fresh TCP connection back to
 * src-host:src-port and issues `RDMA REGISTER-RESULT <register_id>
 * <binary-VA-rkey-tuples>` to deliver the result. */

/* AqRaft --rdma-merge-background: inc/dec recipient_backpatch_in_progress and,
 * on the 0<->1 edges, globally forbid/restore dict resize+rehash.
 *
 * WHY: with background merge the pool worker mutates slot dicts OFF the main
 * thread. A concurrent main-thread dbAdd whose insert triggers an inline rehash
 * step (_dictBucketRehash) races the worker -> the dict.c:548 bucket assert
 * (the per-slot rwlock serializes same-slot dbAdds but does NOT cover the dict's
 * own rehash-state transitions across all interleavings). DICT_RESIZE_FORBID
 * makes _dictBucketRehash a no-op (dict.c) and blocks auto-expand, so NO dict
 * rehashes during the backpatch window and the assert is unreachable. The
 * worker's presize uses EXPLICIT dictExpand, which bypasses the global forbid
 * (it only checks rehash/size), so the empty recipient dicts are still sized
 * correctly; they just don't incrementally rehash until the window ends, when
 * cron catches up. All three transition sites run on the main event loop, so the
 * edge test is race-free. No-op unless server.rdma_merge_background. */
static void recipientBackpatchInProgressAdd(int delta) {
    /* Also called from the follower's apply thread (rdmaMergeResizeHold), so the
     * count and the 0<->1 edge are taken under a mutex. */
    static pthread_mutex_t mu = PTHREAD_MUTEX_INITIALIZER;
    pthread_mutex_lock(&mu);
    if (delta > 0) {
        int prev; atomicGet(server.recipient_backpatch_in_progress, prev);
        atomicIncr(server.recipient_backpatch_in_progress, 1);
        if (server.rdma_merge_background && prev == 0)
            dictSetResizeEnabled(DICT_RESIZE_FORBID);
        /* Key-count (Fenwick) updates stay deferred for as long as any batch is
         * between its registration and its merge_done. They used to be switched
         * back on by chainForwardWorker, i.e. when the round's copy ended -- which,
         * since the forward gate, is exactly when its merge STARTS: every merged
         * key then took kvs->shared_mu and the pool workers queued on it (41 of 64
         * sampled worker stacks in cumulativeKeyCountAdd, 30M run, 2026-10-04). */
        if (prev == 0) kvstoreSetDeferFenwickUpdates(server.db[0].keys, 1);
    } else {
        atomicDecr(server.recipient_backpatch_in_progress, 1);
        int now; atomicGet(server.recipient_backpatch_in_progress, now);
        if (server.rdma_merge_background && now == 0)
            dictSetResizeEnabled(DICT_RESIZE_ENABLE);
        if (now == 0) {
            kvstoreSetDeferFenwickUpdates(server.db[0].keys, 0);
            kvstoreFenwickRebuild(server.db[0].keys);
        }
    }
    pthread_mutex_unlock(&mu);
}

/* The same hold for the FOLLOWER's background merge (chainApplyWorker ->
 * rdmaFollowerMergeSlotBackground). It mutates slot dicts off the main thread
 * exactly like the leader's pool workers, but ran without the resize forbid:
 * the main thread could expand/rehash a slot's dict while the merge thread
 * expanded it (dict.c:1801 'dictIsRehashing(d)' assert on an sg4 follower). */
void rdmaMergeResizeHold(int delta) {
    recipientBackpatchInProgressAdd(delta);
}

/* Registrations whose batch does not exist yet, per first slot (main thread only).
 * Every REGISTER-BLOCK-SLOTS takes a backpatch-in-progress hold, and the batch created
 * at DONE-SLOTS(-INIT) releases it at merge_done. A donor that dies between its
 * registration and DONE-SLOTS-INIT never creates the batch, so its hold was never
 * released: the count stayed > 0 for good, dict resize stayed forbidden and the key-count
 * (Fenwick) index was never rebuilt, so SCAN/DBSIZE missed every key merged afterwards
 * (S2, 2026-10-21: the sg4 leader's SCAN saw 12k of 49.7k keys; its GETs were fine).
 * A newer registration of the same slots (the re-ship) now releases that orphaned hold. */
static int g_reg_hold_pending[CLUSTER_SLOTS];
static void landingPoolOrphanRelease(int lo);   /* below, next to the landing-pool ring */
static void landingPoolToBatch(int lo);

static int regHoldFirstSlot(const int *slots, int n) {
    int lo = -1;
    for (int i = 0; i < n; i++)
        if (slots[i] >= 0 && slots[i] < CLUSTER_SLOTS && (lo < 0 || slots[i] < lo)) lo = slots[i];
    return lo;
}

static void regHoldTake(int lo) {
    if (lo < 0) return;
    if (g_reg_hold_pending[lo] > 0) {
        serverLog(LL_WARNING, "RDMA REGISTER-BLOCK-SLOTS: releasing %d backpatch hold(s) of an earlier "
                  "registration of slot %d that never started (its donor is gone)",
                  g_reg_hold_pending[lo], lo);
        recipientBackpatchInProgressAdd(-g_reg_hold_pending[lo]);
        g_reg_hold_pending[lo] = 0;
        landingPoolOrphanRelease(lo);   /* and its landing pool: it never received data */
    }
    g_reg_hold_pending[lo]++;
}

/* The batch created for a registration takes over its hold (released at merge_done). */
static void regHoldToBatch(int lo) {
    if (lo >= 0 && lo < CLUSTER_SLOTS && g_reg_hold_pending[lo] > 0) g_reg_hold_pending[lo]--;
    landingPoolToBatch(lo);
}

void rdmaRegisterBlockSlotsCommand(client *c) {
    rdmaCachedConnection *cs = rdmaGetConnection(c);
    if (cs == NULL) {
        addReplyError(c, "no RDMA connection cached for this client; call RDMA INIT-SERVER first");
        return;
    }

    /* Phase 4d wire format:
     *   argv[0]=RDMA argv[1]=REGISTER-BLOCK-SLOTS
     *   argv[2]=<register_id> argv[3]=<src-host> argv[4]=<src-port>
     *   argv[5]=SLOTS argv[6..]=<slot> <nblocks> ... */
    if (c->argc < 7 || strcasecmp(c->argv[5]->ptr, "SLOTS") != 0) {
        addReplyError(c,
            "syntax: RDMA REGISTER-BLOCK-SLOTS register_id src_host src_port SLOTS slot nblocks ...");
        return;
    }
    long long src_port_ll;
    if (getLongLongFromObject(c->argv[4], &src_port_ll) != C_OK ||
        src_port_ll <= 0 || src_port_ll > 65535) {
        addReplyError(c, "src_port out of range");
        return;
    }
    int start_idx = 6;
    if (((c->argc - start_idx) % 2) != 0) {
        addReplyError(c, "expected an even number of arguments after SLOTS");
        return;
    }

    int total_requested_blocks = 0;
    for (int idx = start_idx; idx < c->argc; idx += 2) {
        long long n;
        if (getLongLongFromObject(c->argv[idx + 1], &n) != C_OK || n < 0) {
            addReplyError(c, "n-blocks must be a non-negative integer");
            return;
        }
        total_requested_blocks += (int) n;
    }

    int n_pairs = (c->argc - start_idx) / 2;
    const char *register_id = c->argv[2]->ptr;
    const char *src_host    = c->argv[3]->ptr;
    serverLog(LL_NOTICE,
        "RDMA REGISTER-BLOCK-SLOTS: register_id=%s src=%s:%lld enqueueing %d blocks across %d pairs",
        register_id, src_host, src_port_ll, total_requested_blocks, n_pairs);

    /* Build the job. */
    registerJob *job = zmalloc(sizeof(*job));
    job->conn = cs;
    job->n_pairs = n_pairs;
    job->slot_ids = zmalloc((size_t) n_pairs * sizeof(int));
    job->n_blocks_per_slot = zmalloc((size_t) n_pairs * sizeof(int));
    job->result = zmalloc((size_t) total_requested_blocks * sizeof(rdmaRemoteBufferInfo));
    job->total_buffers = 0;
    job->has_error = 0;
    job->err_msg[0] = '\0';
    snprintf(job->register_id, sizeof(job->register_id), "%s", register_id);
    snprintf(job->src_host, sizeof(job->src_host), "%s", src_host);
    job->src_port = (int) src_port_ll;

    int pi = 0;
    for (int idx = start_idx; idx + 1 < c->argc; idx += 2, pi++) {
        long long slot_id, n_blocks;
        if (getLongLongFromObject(c->argv[idx], &slot_id) != C_OK ||
            slot_id < 0 || slot_id >= CLUSTER_SLOTS) {
            zfree(job->slot_ids); zfree(job->n_blocks_per_slot);
            zfree(job->result); zfree(job);
            addReplyError(c, "slot id out of range");
            return;
        }
        if (getLongLongFromObject(c->argv[idx + 1], &n_blocks) != C_OK || n_blocks < 0) {
            zfree(job->slot_ids); zfree(job->n_blocks_per_slot);
            zfree(job->result); zfree(job);
            addReplyError(c, "n-blocks must be a non-negative integer");
            return;
        }
        job->slot_ids[pi] = (int) slot_id;
        job->n_blocks_per_slot[pi] = (int) n_blocks;
    }

    /* Aqueduct: pause databasesCron on this recipient while the backpatch is in
     * flight. databasesCron's expire/defrag/resize/rehash all iterate the
     * recipient's kvstore internals (kvs->rehashing list, per-slot dict
     * resize, allocator slot_blocks) that the backpatch thread is concurrently
     * mutating via dbAdd. Per-slot rwlock doesn't cover this cross-slot
     * shared state. Reset in rdmaReshardRecvFlipCommand once the backpatch
     * completes and ownership swaps. */
    regHoldTake(regHoldFirstSlot(job->slot_ids, job->n_pairs));   /* releases an orphaned earlier hold */
    recipientBackpatchInProgressAdd(1);   /* +FORBID dict resize on 0->1 (bg-merge) */

    /* Aqueduct: defer Fenwick-tree updates on the keys kvstore while backpatch
     * is in flight. Each dbAdd would otherwise hit the cross-slot Fenwick
     * mutex, serializing the backpatch worker against concurrent main-thread
     * inserts. The tree only feeds RANDOMKEY / SCAN-style weighted picks
     * (not used by YCSB), so transient staleness is fine. Cleared + rebuilt
     * once at BACKPATCH_DONE. */
    kvstoreSetDeferFenwickUpdates(server.db[0].keys, 1);

    /* Aqueduct slot-state: flip each slot to MIGRATING with the donor's
     * host:port as the peer endpoint *before* replying +OK, so the donor
     * sees the recipient already in MIGRATING when it sets its own state
     * (closes the PREP race). Also set importing_slots_from[slot] so
     * Path B narrow keyspace wraps in db.c kick in for the backpatch window —
     * main-thread reads/writes on the recipient take clusterSlotLockRead
     * (or Write) while the backpatch thread holds clusterSlotLockWrite for its
     * dbAdd, serializing kvstore mutations through the per-slot rwlock. */
    char donor_endpoint[NET_HOST_PORT_STR_LEN];
    snprintf(donor_endpoint, sizeof(donor_endpoint), "%s:%lld",
             src_host, src_port_ll);

    /* Find the donor clusterNode by addr — needed for importing_slots_from. */
    clusterNode *donor_node = NULL;
    if (server.cluster != NULL && server.cluster->nodes != NULL) {
        dictIterator *di = dictGetSafeIterator(server.cluster->nodes);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            clusterNode *n = dictGetVal(de);
            if (n != NULL && strcmp(n->ip, src_host) == 0 &&
                (int) n->tcp_port == (int) src_port_ll) {
                donor_node = n;
                break;
            }
        }
        dictReleaseIterator(di);
    }
    for (int i = 0; i < n_pairs; i++) {
        int slot = job->slot_ids[i];
        slotMigStateSet(slot, SLOT_STATE_MIGRATING, donor_endpoint);
        if (donor_node != NULL) {
            clusterSlotLockWrite(slot);
            server.cluster->importing_slots_from[slot] = donor_node;
            clusterSlotUnlock(slot);
        }
    }

    /* Spawn the detached worker thread. */
    pthread_t tid;
    int err = pthread_create(&tid, NULL, registerWorkerThread, job);
    if (err != 0) {
        addReplyErrorFormat(c, "RDMA REGISTER-BLOCK-SLOTS: pthread_create failed: %s",
                            strerror(err));
        zfree(job->slot_ids); zfree(job->n_blocks_per_slot);
        zfree(job->result); zfree(job);
        return;
    }
    pthread_detach(tid);

    /* Reply immediately. The actual result lands on the source later via
     * RDMA REGISTER-RESULT delivered by the worker on a fresh connection. */
    addReplyStatusFormat(c, "OK register_id=%s enqueued n_pairs=%d total_blocks=%d",
                         register_id, n_pairs, total_requested_blocks);
}

/* ---- TRANSFER-SLOTS (donor) --------------------------------------------- */

/* Encode entries in the simple flat format described at the top of the file.
 * Returns the number of entries packed. Bails when the next entry would
 * overflow buf_size. Caller passes *cursor pointing at the start of the
 * buffer; on return *cursor points at the last written byte + 1 and the
 * leading uint32 count is filled in. */
static uint32_t rdmaEncodeSlotEntries(redisDb *db, int slot, char *buf, size_t buf_size) {
    if (buf_size < sizeof(uint32_t)) return 0;
    char *p = buf + sizeof(uint32_t);   /* leave room for n_entries header */
    char *end = buf + buf_size;
    uint32_t n_entries = 0;

    if (kvstoreDictSize(db->keys, slot) == 0) {
        memset(buf, 0, sizeof(uint32_t));
        return 0;
    }

    kvstoreDictIterator it;
    kvstoreInitDictIterator(&it, db->keys, slot);
    dictEntry *de;
    while ((de = kvstoreDictIteratorNext(&it)) != NULL) {
        kvobj *kv = (kvobj *) dictGetKey(de);  /* in 8.6.2 the kvobj is stored as the dict key */
        sds key_sds = (sds) kvobjGetKey(kv);
        size_t klen = sdslen(key_sds);

        /* Only OBJ_STRING values are supported in this slim port. */
        if (kv->type != OBJ_STRING) continue;
        size_t vlen;
        char *vptr;
        char vbuf[LONG_STR_SIZE];
        if (kv->encoding == OBJ_ENCODING_INT) {
            vlen = ll2string(vbuf, sizeof(vbuf), (long)(intptr_t)kv->ptr);
            vptr = vbuf;
        } else {
            vptr = kv->ptr;
            vlen = sdslen((sds) kv->ptr);
        }

        size_t need = sizeof(uint32_t) + klen + sizeof(uint32_t) + vlen;
        if (p + need > end) break;

        uint32_t klen32 = (uint32_t) klen;
        uint32_t vlen32 = (uint32_t) vlen;
        memcpy(p, &klen32, sizeof(klen32)); p += sizeof(klen32);
        memcpy(p, key_sds, klen);            p += klen;
        memcpy(p, &vlen32, sizeof(vlen32)); p += sizeof(vlen32);
        memcpy(p, vptr, vlen);                p += vlen;
        n_entries++;
    }
    kvstoreResetDictIterator(&it);

    memcpy(buf, &n_entries, sizeof(n_entries));
    return n_entries;
}

/* Send `cmd` (formatted as RESP protocol bytes in `buf`) to the recipient
 * and read a single line of reply into `reply` (caller-allocated). Returns
 * C_OK / C_ERR. */
static int rdmaSendAndReadLine(connection *conn, sds buf, char *reply, size_t reply_size) {
    if (connSyncWrite(conn, buf, sdslen(buf), 1000) != (ssize_t) sdslen(buf)) return C_ERR;
    if (connSyncReadLine(conn, reply, reply_size, 5000) <= 0) return C_ERR;
    if (reply[0] == '-') return C_ERR;
    return C_OK;
}

/* RDMA TRANSFER-SLOTS <recip-ip> <recip-port> <slot> [<slot> ...]
 *
 * Donor side. Slim 8.6.2 replacement for the source's 819-line
 * migrateRDMASlotsCommandThread. Steps:
 *   1. Open a regular Redis (cluster-bus) connection to the recipient.
 *   2. Allocate one local RDMA-registered staging block per slot, encode
 *      that slot's keys into it in the flat format.
 *   3. RPC: RDMA REGISTER-BLOCK-SLOTS SLOTS <slot> 1 ... to the recipient
 *      (one block per slot). Receive the (VA, rkey) array back.
 *   4. RDMA-write each staging block into the corresponding recipient buffer.
 *   5. RPC: RDMA DONE-SLOTS <slot> ... to trigger the backpatch.
 *   6. Reply +OK to the original caller.
 *
 * No ownership flip, no thread, no batching. */
void rdmaTransferSlotsCommand(client *c) {
    /* argv[0]=RDMA argv[1]=TRANSFER-SLOTS argv[2]=ip argv[3]=port argv[4..]=slots */
    if (server.rdma_client == NULL) {
        addReplyError(c, "RDMA client not initialized; call RDMA INIT-CLIENT first");
        return;
    }

    char *recip_ip = c->argv[2]->ptr;
    long long recip_port_ll;
    if (getLongLongFromObject(c->argv[3], &recip_port_ll) != C_OK || recip_port_ll <= 0 || recip_port_ll > 65535) {
        addReplyError(c, "invalid recipient port");
        return;
    }
    int recip_port = (int) recip_port_ll;

    int n_slots = c->argc - 4;
    if (n_slots <= 0) { addReplyError(c, "no slots specified"); return; }

    int *slots = zmalloc(n_slots * sizeof(int));
    for (int i = 0; i < n_slots; i++) {
        long long s;
        if (getLongLongFromObject(c->argv[4 + i], &s) != C_OK ||
            s < 0 || s >= CLUSTER_SLOTS) {
            zfree(slots);
            addReplyError(c, "slot id out of range");
            return;
        }
        slots[i] = (int) s;
    }

    /* Open a control connection to the recipient. */
    connection *conn = connCreate(server.el, connTypeOfCluster());
    if (connBlockingConnect(conn, recip_ip, recip_port, 1000) != C_OK) {
        zfree(slots);
        connClose(conn);
        addReplyError(c, "could not connect to recipient");
        return;
    }
    connEnableTcpNoDelay(conn);

    /* Build "RDMA REGISTER-BLOCK-SLOTS SLOTS s 1 s 1 ..." (one block per slot). */
    rio cmd;
    rioInitWithBuffer(&cmd, sdsempty());
    int n_args = 3 + 1 + (n_slots * 2);  /* RDMA REGISTER-BLOCK-SLOTS SLOTS [s 1]... */
    rioWriteBulkCount(&cmd, '*', n_args);
    rioWriteBulkString(&cmd, "RDMA", 4);
    rioWriteBulkString(&cmd, "REGISTER-BLOCK-SLOTS", 20);
    rioWriteBulkString(&cmd, "SLOTS", 5);
    for (int i = 0; i < n_slots; i++) {
        rioWriteBulkLongLong(&cmd, slots[i]);
        rioWriteBulkLongLong(&cmd, 1);
    }
    sds buf = cmd.io.buffer.ptr;

    if (connSyncWrite(conn, buf, sdslen(buf), 5000) != (ssize_t) sdslen(buf)) {
        sdsfree(buf); zfree(slots); connClose(conn);
        addReplyError(c, "could not write REGISTER-BLOCK-SLOTS to recipient");
        return;
    }
    sdsfree(buf);

    /* Read the bulk-string reply: $<len>\r\n<bytes>\r\n */
    char hdr[64];
    if (connSyncReadLine(conn, hdr, sizeof(hdr), 5000) <= 0 || hdr[0] != '$') {
        zfree(slots); connClose(conn);
        addReplyError(c, "unexpected reply header from REGISTER-BLOCK-SLOTS");
        return;
    }
    long long blen = strtoll(hdr + 1, NULL, 10);
    if (blen != (long long) (n_slots * sizeof(rdmaRemoteBufferInfo))) {
        zfree(slots); connClose(conn);
        addReplyError(c, "unexpected reply size from REGISTER-BLOCK-SLOTS");
        return;
    }
    rdmaRemoteBufferInfo *remote = zmalloc(blen);
    if (connSyncRead(conn, (char *) remote, blen, 5000) != blen) {
        zfree(remote); zfree(slots); connClose(conn);
        addReplyError(c, "short read on REGISTER-BLOCK-SLOTS reply body");
        return;
    }
    /* Drain trailing CRLF + the final +OK. */
    char ok_line[16];
    connSyncReadLine(conn, ok_line, sizeof(ok_line), 5000);  /* CRLF after bulk */
    connSyncReadLine(conn, ok_line, sizeof(ok_line), 5000);  /* +OK */

    /* Stage each slot's keys into a local RDMA-registered buffer and push. */
    int rdma_errors = 0;
    for (int i = 0; i < n_slots; i++) {
        char *staging = zmalloc(RDMAMIG_BLOCK_SIZE_BYTES);
        rdmaEncodeSlotEntries(c->db, slots[i], staging, RDMAMIG_BLOCK_SIZE_BYTES);

        struct rdmamig_buffer *rb = rdmamig_buffer_create(
            rdmamig_client_cm_id(server.rdma_client),
            staging, RDMAMIG_BLOCK_SIZE_BYTES, 0);
        if (rb == NULL) {
            zfree(staging);
            rdma_errors++;
            continue;
        }
        int rc = rdmamig_client_post_write(rb, staging, remote[i].ptr,
                                              remote[i].rkey, RDMAMIG_BLOCK_SIZE_BYTES);
        if (rc != 0) rdma_errors++;
        else rdmamig_client_wait_send(server.rdma_client);
        /* Note: not freeing staging or rb here -- the recipient may still be
         * reading. For a research prototype this leaks one buffer per slot
         * per call; acceptable until a teardown command is added. */
    }
    zfree(remote);

    if (rdma_errors > 0) {
        zfree(slots); connClose(conn);
        addReplyErrorFormat(c, "%d RDMA write error(s) during transfer", rdma_errors);
        return;
    }

    /* Send DONE-SLOTS to trigger backpatch. */
    rioInitWithBuffer(&cmd, sdsempty());
    rioWriteBulkCount(&cmd, '*', 2 + n_slots);
    rioWriteBulkString(&cmd, "RDMA", 4);
    rioWriteBulkString(&cmd, "DONE-SLOTS", 10);
    for (int i = 0; i < n_slots; i++) rioWriteBulkLongLong(&cmd, slots[i]);
    buf = cmd.io.buffer.ptr;
    if (rdmaSendAndReadLine(conn, buf, ok_line, sizeof(ok_line)) != C_OK) {
        sdsfree(buf); zfree(slots); connClose(conn);
        addReplyError(c, "DONE-SLOTS failed on recipient");
        return;
    }
    sdsfree(buf);

    zfree(slots);
    connClose(conn);
    addReply(c, shared.ok);
}

/* ---- DONE-SLOTS (recipient backpatch) --------------------------------------- */

/* Parse one entry from the buffer. Returns the number of bytes consumed,
 * or 0 if the buffer is malformed / truncated. On success *key_out and
 * *val_out are freshly created robjs the caller must decrRefCount. */
static size_t rdmaDecodeEntry(const char *buf, size_t remaining, robj **key_out, robj **val_out) {
    if (remaining < sizeof(uint32_t)) return 0;
    uint32_t klen;
    memcpy(&klen, buf, sizeof(klen));
    if (remaining < sizeof(uint32_t) + klen + sizeof(uint32_t)) return 0;
    const char *kptr = buf + sizeof(uint32_t);
    uint32_t vlen;
    memcpy(&vlen, kptr + klen, sizeof(vlen));
    if (remaining < sizeof(uint32_t) + klen + sizeof(uint32_t) + vlen) return 0;
    const char *vptr = kptr + klen + sizeof(uint32_t);

    *key_out = createStringObject(kptr, klen);
    *val_out = createStringObject(vptr, vlen);
    return sizeof(uint32_t) + klen + sizeof(uint32_t) + vlen;
}

/* Diagnostic byte dump for RDMA RESHARD-TRANSFER / rdmaBackpatchSlot. Logs first 32
 * and last 32 bytes of `buf` (length = RDMAMIG_BLOCK_SIZE_BYTES) at LL_NOTICE
 * along with the leading u32 entry count, so source/recipient log lines can
 * be cross-checked byte-for-byte. Gated on server.rdma_reshard_debug_bytes
 * (CONFIG SET cluster-rdma-reshard-debug-bytes yes to enable). `tag` is
 * "SRC" on the sender, "RCV" on the recipient. */
/* CRC accumulator over the USED kvobj segments of an r_allocator block. */
typedef struct { uint64_t crc; uint32_t nseg; size_t bytes; } rdmaSegCrcCtx;
static void rdmaSegCrcCb(void *seg_payload, size_t seg_payload_size, void *user) {
    rdmaSegCrcCtx *c = (rdmaSegCrcCtx *) user;
    /* CRC only the embedded key+value DATA (everything after the kvobj header).
     * The header carries type/encoding/refcount/ptr and the LRU access bits,
     * which Redis ticks on every READ — so including them makes a read-touched
     * key's CRC differ even though its key+value bytes are identical. Skipping
     * the header (same fixed size on donor and recipient) makes the CRC depend
     * ONLY on the migrated data. */
    kvobj *kv = (kvobj *) seg_payload;
    size_t hdr = (size_t)((char *)(kv + 1) - (char *)kv);
    c->nseg++;
    if (seg_payload_size <= hdr) return;
    c->crc = crc64(c->crc, (const unsigned char *)(kv + 1), seg_payload_size - hdr);
    c->bytes += seg_payload_size - hdr;
}

static void rdmaDebugDumpSlotBytes(const char *tag, int slot, const char *buf) {
    if (!server.rdma_reshard_debug_bytes) return;
    /* CRC ONLY the migrated payload: walk the block\'s USED kvobj segments and
     * checksum each segment\'s bytes. This deliberately excludes (a) the
     * allocator free space (garbage) and (b) the segment HEADERS, whose
     * freelist next/prev are absolute VAs that differ donor<->recipient by
     * design. The used-segment payloads are byte-identical across the wire
     * (allocator.h: "bytes-identical to what r_allocator_insert_kvobj produced
     * on the donor, just at a different VA"), so a correct transfer yields
     * matching SRC/RCV crc64 for every slot. */
    rdmaSegCrcCtx cc = { 0, 0, 0 };
    r_allocator_walk_used_segments((char *) buf, rdmaSegCrcCb, &cc);
    serverLog(LL_NOTICE,
        "RDMA RESHARD-TRANSFER %s: slot=%d used_segments=%u used_bytes=%zu crc64=%016llx",
        tag, slot, cc.nseg, cc.bytes, (unsigned long long) cc.crc);
}

/* Iterate the donor-staged blocks for a single slot from the recipient's
 * slot-keyed allocator, decode the flat-format entries, and dbAdd new keys
 * into the keyspace. Returns the number of keys added. If out_clobbered is
 * non-NULL, also reports how many staged entries were discarded because the
 * key already lived in the dict (don't-clobber rule: post-FLIP client writes
 * are fresher than the staged TRANSFER value). */
static int rdmaBackpatchSlotWithStats(redisDb *db, int slot, int *out_clobbered) {
    int n_blocks = 0;
    char **block_buffers = r_allocator_get_block_buffers_for_slot(slot, &n_blocks);
    if (block_buffers == NULL || n_blocks == 0) return 0;

    /* Pre-size the per-slot dict to 4x the total key count across all blocks
     * BEFORE doing any dbAdd. The 4x factor gives a load factor of ~25%,
     * making bucket collisions extremely rare — important now that we run
     * backpatch dbAdds concurrently with main-thread inserts WITHOUT a
     * per-slot lock. With sparse buckets, the chance that backpatch and a
     * main-thread insert touch the same bucket chain at the same time is
     * tiny. Combined with dbAdd's skip-if-present semantics, this is the
     * fast/lockless path. */
    unsigned long total_entries = 0;
    for (int b = 0; b < n_blocks; b++) {
        char *buf = block_buffers[b];
        if (buf == NULL) continue;
        uint32_t n;
        memcpy(&n, buf, sizeof(n));
        total_entries += n;
    }

    /* Pre-size + pause MUST happen under the per-slot write lock. dictExpand
     * mutates the dict's table pointers / rehashidx, and the main thread's
     * Path B lookups (lookupKey → dictFindLink → _dictRehashStepIfNeeded)
     * also mutate rehashidx — if they interleave with the expand, the bucket
     * chain corrupts (cycle → lookup walks forever; or dict.c:423 assert).
     * Once paused, _dictRehashStepIfNeeded is a no-op for both threads, so
     * the per-key dbAdd loop below stays race-free with just the per-key
     * lock. dictPauseRehashing/AutoResize are not undone until the loop ends. */
    clusterSlotLockWriteNoTopology(slot);
    cluster_slot_lock_held_by_thread++;
    if (total_entries > 0) {
        kvstoreDictExpand(db->keys, slot, total_entries * 4);
    }
    dict *slot_dict = kvstoreGetDict(db->keys, slot);
    if (slot_dict) {
        dictPauseRehashing(slot_dict);
        dictPauseAutoResize(slot_dict);
    }
    cluster_slot_lock_held_by_thread--;
    clusterSlotUnlockNoTopology(slot);

    int total_added = 0;
    int cross_slot_skipped = 0;
    for (int b = 0; b < n_blocks; b++) {
        char *buf = block_buffers[b];
        if (buf == NULL) continue;
        if (b == 0) rdmaDebugDumpSlotBytes("RCV", slot, buf);
        uint32_t n_entries;
        memcpy(&n_entries, buf, sizeof(n_entries));
        if (n_entries == 0) continue;

        size_t cursor = sizeof(uint32_t);
        size_t cap = RDMAMIG_BLOCK_SIZE_BYTES;
        for (uint32_t i = 0; i < n_entries; i++) {
            robj *key = NULL, *val = NULL;
            size_t consumed = rdmaDecodeEntry(buf + cursor, cap - cursor, &key, &val);
            if (consumed == 0) {
                serverLog(LL_WARNING,
                    "RDMA backpatch: malformed entry at slot=%d block=%d entry=%u offset=%zu",
                    slot, b, i, cursor);
                break;
            }
            cursor += consumed;
            /* Per-key write lock on the slot. Without this, our lookup+dbAdd
             * races with main-thread Path B reads/writes (which take the same
             * lock at db.c:295 / db.c:448), corrupting the dict bucket chain
             * and leaving lookupKeyImpl walking a cycle forever. The lock is
             * held only for one lookup+insert (~microseconds), so the main
             * event loop is never starved. cluster_slot_lock_held_by_thread
             * is set so nested Path B wraps in dbAddInternal/lookupKey skip
             * the (non-recursive) self-lock. */
            /* Lock the KEY's actual slot, not the backpatch `slot` param.
             * A staged block fetched for slot S can hold a key that hashes
             * to a different slot (donor-side block classification ≠ CRC16
             * slot). dbAdd/lookupKeyWrite always act on getKeySlot(key)'s
             * dict, so the lock must be on that same slot or we'd mutate an
             * unlocked dict and race the main thread → corrupted bucket chain.
             * Use keyHashSlot (pure CRC16) rather than getKeySlot — the
             * latter reads server.current_client, which is unsafe off the
             * main thread. */
            int kslot = keyHashSlot(key->ptr, (int)sdslen(key->ptr));
            if (kslot != slot) {
                /* This staged entry doesn't hash to the slot being migrated.
                 * Adding it would touch a *different* slot's dict (kslot) that
                 * this backpatch neither pre-sized nor paused. Worse, if kslot
                 * is a stable (already-owned) slot, main-thread accessors skip
                 * the per-slot lock entirely (clusterSlotIsImporting is false),
                 * so our insert races them lock-free and corrupts the dict —
                 * the intermittent dict.c:423 crash. Skip it: if kslot is also
                 * migrating, its own block carries the key; otherwise it isn't
                 * part of this migration. */
                cross_slot_skipped++;
                decrRefCount(val);
                decrRefCount(key);
                continue;
            }
            clusterSlotLockWriteNoTopology(kslot);
            cluster_slot_lock_held_by_thread++;
            if (lookupKeyWrite(db, key) == NULL) {
                /* dbAdd takes the value by ref and consumes it. */
                dbAdd(db, key, &val);
                total_added++;
            } else {
                /* DON'T-CLOBBER RULE: key already exists in live dict — a
                 * post-FLIP client write was fresher than this staged value.
                 * Drop the staged value; the live one wins. */
                if (out_clobbered) (*out_clobbered)++;
                decrRefCount(val);
            }
            cluster_slot_lock_held_by_thread--;
            clusterSlotUnlockNoTopology(kslot);
            decrRefCount(key);
        }
    }
    if (slot_dict) {
        dictResumeRehashing(slot_dict);
        dictResumeAutoResize(slot_dict);
    }
    if (cross_slot_skipped > 0) {
        serverLog(LL_WARNING,
            "RDMA backpatch: slot=%d skipped %d staged entries that hash to "
            "other slots (donor block misclassification)", slot, cross_slot_skipped);
    }
    zfree(block_buffers);
    return total_added;
}

/* ====================================================================== *
 *  RDMA DONE-SLOTS  (recipient side, chunked main-thread backpatch)
 *
 *  Reverted from pthread workers because the kvstore isn't thread-safe at
 *  the dict-resize / bucket level vs main-thread READ paths.
 *
 *  Two attempts were made to thread this on branch aqueduct-thread-migration:
 *
 *    Attempt 1: worker started in initServerConfig — silently lost because
 *      that runs BEFORE daemonize() forks. Pthreads don't survive fork.
 *    Attempt 2: worker started in initServer (post-fork) with a
 *      `recipient_backpatch_mu` that processCommand acquires for commands
 *      hitting importing slots. The worker reached slot ~1120 on the first
 *      DONE-SLOTS batch, then segfaulted at address 0x48 (NULL field
 *      access) — a race against one of the many non-`processCommand`
 *      main-thread paths that also touch `db->keys` / `migrating_slots_to`
 *      / `importing_slots_from`: clusterCron, the RDMA RESHARD-RECV-FLIP
 *      RPC handler, AOF, expiration, replication. The mutex only covered
 *      the command-dispatch path.
 *
 *  Properly threading the backpatch requires either (a) a broad audit + lock
 *  on every keyspace mutation path, or (b) a kvstore redesign with per-
 *  slot mutexes. Both are out of scope for this PR. Sticking with the
 *  chunked-tick approach in the meantime.
 *
 *  Concretely:
 *    rdmaDoneSlotsCommand: parse slots → push (db, slot_list) onto a
 *      pending list → reply +OK immediately. If no timer is running, arm
 *      a 1 ms time event that calls migrationBackpatchTick.
 *    migrationBackpatchTick: take the head pending item, call rdmaBackpatchSlot
 *      for the next SLOTS_PER_TICK slots, advance the per-item index.
 *      When the item is exhausted, free it and try the next. When the list
 *      is empty, return AE_NOMORE to drop the timer.
 * ====================================================================== */

typedef struct pendingBackpatch {
    redisDb *db;
    int *slots;
    int n_slots;
    int idx;                       /* next slot index to process */
    long long applied;             /* running total added */
    long long clobber_skipped;     /* don't-clobber: staged keys discarded
                                    * because the live dict already had them
                                    * (post-FLIP client write was fresher). */
} pendingBackpatch;

#define MIGRATION_SLOTS_PER_TICK 8     /* small enough to yield often,
                                         large enough to make progress */
#define MIGRATION_TICK_DELAY_MS 1      /* 1 ms reschedule; ample for the
                                         event loop to drain client work */

static list *pending_applies = NULL;
static long long migration_backpatch_timer_id = -1;

static int migrationBackpatchTick(struct aeEventLoop *el, long long id, void *clientData) {
    UNUSED(el); UNUSED(id); UNUSED(clientData);

    if (pending_applies == NULL || listLength(pending_applies) == 0) {
        migration_backpatch_timer_id = -1;
        return AE_NOMORE;
    }

    listNode *ln = listFirst(pending_applies);
    pendingBackpatch *p = listNodeValue(ln);

    int processed = 0;
    while (processed < MIGRATION_SLOTS_PER_TICK && p->idx < p->n_slots) {
        int clobbered = 0;
        p->applied += rdmaBackpatchSlotWithStats(p->db, p->slots[p->idx],
                                                 &clobbered);
        p->clobber_skipped += clobbered;
        p->idx++;
        processed++;
    }

    if (p->idx >= p->n_slots) {
        /* NOTE: importing_slots_from[] cleanup reverted — see donor
         * MIGRATE-DONE site for rationale. */
        serverLog(LL_NOTICE,
            "RDMA DONE-SLOTS (chunked): finished %d slots, applied %lld keys total, "
            "clobber_skipped=%lld",
            p->n_slots, p->applied, p->clobber_skipped);
        zfree(p->slots);
        zfree(p);
        listDelNode(pending_applies, ln);
    }

    return MIGRATION_TICK_DELAY_MS;
}

/* ====================================================================== *
 *  Phase 4d types + statics (definitions used by rdmaDoneSlotsCommand
 *  below and the backpatch-thread / status code further down).               *
 * ====================================================================== */

#include <semaphore.h>
#include <fcntl.h>
#include <unistd.h>

/* TEST HOOK for the crash scenarios (ansible/crash/run_crash_scenario.sh, HOOKS): with
 * /tmp/rdma_hook_<name> present on the host, pause here for the milliseconds the file
 * holds (1500 if none) and delete it, so it fires once. It widens a window of a few ms
 * (e.g. between two protocol steps) enough for an external kill -9 to land in it. The
 * line logged here is what the injector arms on. Absent file: one access() call. */
static long long g_test_hook_release_id = -1;
void rdmaTestHook(const char *name, long long id) {
    char path[96];
    snprintf(path, sizeof(path), "/tmp/rdma_hook_%s", name);
    if (access(path, F_OK) != 0) return;
    int ms = 1500;
    FILE *f = fopen(path, "r");
    if (f) { if (fscanf(f, "%d", &ms) != 1 || ms <= 0) ms = 1500; fclose(f); }
    if (unlink(path) != 0) return;   /* another thread took it */
    serverLog(LL_WARNING, "TEST HOOK %s: id=%lld pausing %d ms", name, id, ms);
    /* follower_forward (S12/C6) only has to keep F2 without the round until F2 is
     * elected. A new leader's pull for this session (CHAIN-STATUS SEND) ends the
     * pause, so the run measures the protocol's fetch, not the rest of the sleep. */
    int releasable = strcmp(name, "follower_forward") == 0;
    long long t0 = mstime();
    while (mstime() - t0 < ms) {
        if (releasable && __atomic_load_n(&g_test_hook_release_id, __ATOMIC_ACQUIRE) == id) {
            serverLog(LL_WARNING, "TEST HOOK %s: id=%lld released after %lld ms "
                      "(a new leader asked for this round)", name, id, mstime() - t0);
            return;
        }
        usleep(5000);
    }
}

/* Called by the CHAIN-STATUS SEND handler: a new leader asks this node for round `id`. */
void rdmaTestHookRelease(long long id) {
    __atomic_store_n(&g_test_hook_release_id, id, __ATOMIC_RELEASE);
}

/* Same value bio.c uses for its worker threads. */
#define BACKPATCH_THREAD_STACK_SIZE (1024*1024*4)

/* Phase 4d callback-RPC variant: no shared globals needed on the recipient
 * for the deferred REGISTER-BLOCK-SLOTS path — each worker thread owns its
 * own job struct end-to-end (parse → ibv_reg_mr → callback hiredis to source
 * → free) without main-thread coordination after enqueue. */

/* dictType for backpatch_batches_by_key: sds key, backpatchBatch* value (free
 * the key sds, leave the value to the dispose path). */
extern dictType sdsHashDictType;

typedef enum {
    BACKPATCH_QUEUED   = 0,
    BACKPATCH_RUNNING  = 1,
    BACKPATCH_DONE     = 2,
    BACKPATCH_FAILED   = 3
} backpatchBatchState;

typedef struct backpatchBatch {
    redisDb *db;
    int     *slots;
    int      n_slots;
    char     src_node_id[CLUSTER_NAMELEN + 1];
    long long src_mig_id;
    /* Recipient-synthesized GLOBALLY-UNIQUE chain session id for this batch.
     * Donors number their own migrations, so three concurrent donors all send
     * src_mig_id=1; keying the chain (establish/forward/ack/pool) by that
     * collides all batches into ONE follower session — the follower's
     * per-session `applied` retry-guard then skips every batch after the
     * first ("already applied — skipping re-apply"), leaving followers
     * missing 2/3 of the migrated data, and later batches' RDMA-writes reuse
     * (overwrite) the first batch's single landing pool while its shadow-fill
     * may still be decoding. A unique per-batch chain session gives each
     * batch its own follower state + landing pool: the applied-guard becomes
     * correct and the overwrite race disappears. 7e17 namespace keeps it
     * disjoint from the warm sentinel (9e17) and donor re-home ids (8e17). */
    long long chain_sess;
    /* The session's slot range (the key of the recipient session in the Raft
     * log), -1 if the donor did not send it. Its chain view is kept under it. */
    int sess_lo, sess_hi;
    _Atomic int          idx;        /* Slots completed so far (pool path); was in-order
                                        position in the single-thread path. */
    _Atomic long long    applied;
    _Atomic long long    clobber_skipped;  /* don't-clobber: staged keys discarded
                                             * because the live dict already had them
                                             * (a post-FLIP client write was fresher).
                                             * Aggregated from per-merge-work tickers
                                             * and from the legacy dbAdd path. */
    _Atomic int          state;
    _Atomic int          remaining;  /* Slots still to complete. Init = n_slots; the
                                        pool worker that decrements to 0 transitions
                                        the batch to BACKPATCH_DONE and disposes. */
    sds                  err;
    pthread_mutex_t      err_mu;
    time_t               t_started;
    time_t               t_ended;
    /* Phase B.5: chain replication coordination. chain_forwarded=1 once we've
     * issued rdmaLeaderChainForward for this batch's data; gates MGN_RECP_DURABLE
     * on chain-majority CHAIN-ACK arriving. */
    int                  chain_forwarded;
    int                  chain_acked;
    int                  indx_wait_logged;   /* logged once: RECP_DURABLE waiting for merge */
    long long            chain_baseline_ack_count; /* ack_count snapshot when forward was issued */
    /* AqRaft 3-flag DONE invariant: BACKPATCH-STATUS reports "done" only when
     * ALL THREE are true — leader merge complete (merge_done), chain replicated
     * to majority (chain_acked), and MGN_RECP_DURABLE raft log committed
     * (indx_applied). Otherwise the donor leader could release its slots while
     * the recipient followers haven't received the migrated bytes yet → a
     * recipient-leader crash would silently lose data. */
    _Atomic int          merge_done;
    /* AqRaft S2 fix: exactly-once guard for releasing this batch's
     * recipient_backpatch_in_progress hold. A session abandoned mid-transfer
     * (donor-leader crash -> chain STALL-ABORT) otherwise never finalizes, so its
     * +1 leaks and the merge-drain barrier can never reach 0 -> NARROW/reconcile
     * never run. Released once by whichever of {finalize, merge-drain, abandon}
     * reaches it first. */
    _Atomic int          bp_inprog_released;
    _Atomic int          indx_applied;
    /* AqRaft parallel-chain: incremented by each backpatch pool worker after
     * it captures its slot's chain snapshot (before shadow-merge would
     * overwrite the landing block's segment headers). When this reaches
     * n_slots all snapshots are safe to chain-forward, so we spawn
     * chainForwardWorker IN PARALLEL with the remaining shadow build + merge
     * instead of waiting for mergeBackpatchTick. chain_spawn_initiated is a
     * CAS gate so we spawn exactly once across the racing pool-worker and
     * mergeBackpatchTick-fallback paths. */
    _Atomic int          snapshots_captured;
    _Atomic int          chain_spawn_initiated;
    /* AqRaft chain-pipeline (rdma-chain-pipeline): per-slot "snapshot captured"
     * flags, indexed by covered_slots position. A pool worker sets
     * snapshot_ready[i]=1 right after it memcpys covered_slots[i]'s raw block
     * into donor_snapshot_pool[i]; the pipelined forward thread scans this and
     * RDMA-forwards each block to F1 as soon as it's ready, overlapping the
     * forward with the ongoing transfer + merge. pipeline_spawn_initiated is a
     * CAS gate so the pipelined forward thread is spawned exactly once. */
    _Atomic uint8_t     *snapshot_ready;
    _Atomic int          pipeline_spawn_initiated;
    /* AqRaft zero-copy chain forward: per-slot pointer (indexed by covered_slots
     * position) to the donor's landing block in the ring buffer. Captured by the
     * pool worker when it sets snapshot_ready[i] (the block is still registered +
     * pristine then), so the forwarder RDMA-WRITEs straight from these pages
     * instead of from a snapshot copy. Stays valid because (a) the merge copies
     * kvobjs OUT (never overwrites the landing block) and (b) the per-buffer
     * refcount (landing_consumers) keeps the pages mapped until the forward is
     * also done. Allocated alongside snapshot_ready; NULL when no chain. */
    void               **landing_va;
    /* Stable record (set once at batch init, never mutated) of whether a chain
     * FORWARD consumer was counted in landing_consumers — i.e. a chain is
     * configured AND landing_va allocated. The forward-side decrement gates on
     * THIS (not on landing_va, which finalize frees), so the refcount can never
     * underflow on alloc failure or leak after an inline finalize. */
    int                  landing_fwd_counted;
    /* AqRaft forward gate: the zero-copy forward RDMA-reads the landing blocks,
     * but FillShadow rewrites their segment headers and the adopt-in-place merge
     * makes their kvobjs live (a client overwrite / DEL then decrRefCounts them in
     * place). So no FillShadow/merge may touch a session's landing blocks until
     * EVERY forward of it (incl. a re-form re-forward) is over: otherwise the
     * followers receive corrupted blocks (illegal decrRefCount on a refcount-0
     * kvobj, "NO valid kvobjs staged", missing keys). fwd_final is set (under
     * backpatch_work_mu) where the forward consumer drops its landing hold; work
     * items reaching FillShadow before that wait in fwd_held. */
    int                  fwd_final;
    list                *fwd_held;    /* backpatchSlotWork* parked by the gate */
    /* Per-slot gate (2026-10-05): the gate used to open only when the whole round
     * had been forwarded, so the leader's merge started where the replication to
     * the follower ended (0.5 s per round, 30M). A block the head holds is not read
     * again by this forward, so its slot can be merged at once: fwd_blk_done[i] is
     * set when block i's write to the head completed, fwd_slot_ok[slot] when all
     * blocks of the slot have. Both under backpatch_work_mu. If the forward then
     * FAILS (the head died), the re-forward to the next follower reads blocks that
     * are being merged: the forwarder first opens the whole gate and waits for
     * merge_done, as chainRepairWorker does ("readable before the merge starts or
     * after it finished, never during"). */
    unsigned char       *fwd_blk_done;
    unsigned char       *fwd_slot_ok;
    int                  fwd_released;
    /* AqRaft zero-copy chain forward refcount: number of live consumers of this
     * session's landing ring buffer — the local merge (+1) and the chain forward
     * (+1, only when a chain is configured). The ring slot is returned to
     * g_lp_free ONLY when this hits 0, so the next donor's RDMA-write can't race
     * either reader. Init in DONE-SLOTS(-INIT); decremented by landingConsumerDone
     * from the merge_done site and from the forwarder. */
    _Atomic int          landing_consumers;
    /* Phase C: slots covered by this batch's DONE-SLOTS-CHUNK calls. The
     * leader iterates these at BACKPATCH_DONE to encode kvstore content
     * for chain forwarding. Allocated in DONE-SLOTS-INIT (size = n_slots
     * = total_slots), appended in DONE-SLOTS-CHUNK; ordering matches the
     * order chunks were delivered. */
    int                 *covered_slots;
    int                  covered_slot_count;
    pthread_mutex_t      covered_mu;
    /* AqRaft Stage 3 (multi-block chain forward): the chain "position" space is
     * one entry per BLOCK, not per slot. covered_slots/landing_va/snapshot_ready
     * are sized to total_blocks and a fat slot occupies n consecutive positions
     * (its slot id repeated, its blocks oldest→newest). total_blocks == n_slots
     * when every slot is single-block (the common case → identical to pre-Stage-3
     * behaviour). slot_pos_base[s] = first position of slot s (-1 if not covered);
     * slot_pos_nb[s] = how many positions (blocks) slot s occupies. Both are
     * CLUSTER_SLOTS-sized, allocated at INIT, filled in Phase C, read at capture so
     * the pool worker can place each of the slot's block VAs at its position. */
    int                  total_blocks;
    int                 *slot_pos_base;
    int                 *slot_pos_nb;
    /* Slots already announced landed (DONE-SLOTS-CHUNK over TCP or a chunk notice
     * over RDMA; the same chunk may come both ways): CLUSTER_SLOTS bits, under
     * g_chunk_announce_mu. Allocated with the batch, never freed (like slot_pos_base). */
    unsigned char       *announced;
    /* Per-chunk timing log (PERCHUNK REPL / INDEX ... done): the chunk of each slot, the
     * slots of each chunk, and how many of them reached F1 / were merged. Allocated with
     * the batch, never freed. */
#define RDMA_PERCHUNK_MAX 1024
    short               *pc_chunk_of;      /* CLUSTER_SLOTS, -1 = none */
    unsigned short      *pc_size;          /* RDMA_PERCHUNK_MAX */
    _Atomic int         *pc_repl, *pc_idx; /* RDMA_PERCHUNK_MAX */
    /* Per-chunk start-timestamp instrumentation: chunk_slots = the uniform chunk
     * size (first DONE-SLOTS-CHUNK's n_slots), so a covered_slots position idx
     * maps to chunk seq = idx / chunk_slots. bp_/ch_chunk_logged are bitmasks
     * (bit per seq, <64) so the first slot of each chunk logs its BACKPATCH-start
     * (pool worker) and CHAIN-start (forwarder) exactly once. */
    int                  chunk_slots;
    _Atomic uint64_t     bp_chunk_logged;
    _Atomic uint64_t     ch_chunk_logged;
    /* Pass-through chain snapshot: r_allocator's per-slot blocks get
     * corrupted by rdmaBackpatchSlotFillShadow (kvobj segments are
     * written on top of the donor's encoded data). To preserve the
     * donor's raw 2 MiB blocks for chain forwarding, we snapshot each
     * slot's block[0] into this pool BEFORE shadow-merge runs. Layout:
     * slot at covered_slots[i] sits at offset i * RDMAMIG_BLOCK_SIZE_BYTES.
     * Allocated in DONE-SLOTS-INIT / legacy DONE-SLOTS (sized to
     * n_slots * RDMAMIG_BLOCK_SIZE_BYTES), freed in backpatch dispose. */
    char                *donor_snapshot_pool;
    size_t               donor_snapshot_pool_bytes;
    /* AqRaft pool-free: the donor's landing pool (mmap base + size) for this
     * session, copied from the cached connection at batch creation. Reclaimed
     * via madvise(MADV_DONTNEED) in backpatchFinalize, after the migrated
     * kvobjs have been copied into the recipient's own managed blocks. */
    void                *landing_pool_base;
    size_t               landing_pool_bytes;
    struct rdmamig_buffer *landing_pool_buf;   /* for dereg+madvise at finalize */
    /* AqRaft lever #4 fix: the landing pool must NOT be reclaimed until the
     * main-thread merge has fully drained — mergeBackpatchTick reads each
     * migrated value (v = src->ptr) directly out of the landing pool, so a
     * dereg+madvise(DONTNEED) while merges are still queued drops the pages
     * under the main thread → SIGSEGV in r_allocator_insert_kvobj. The
     * snapshot-capture-triggered chain spawn can reach backpatchFinalize
     * BEFORE merge_done, so the release is now driven by whichever of
     * {mergeBackpatchTick @ merge_done, backpatchFinalize} runs last. This CAS
     * guard ensures exactly one of them performs the release. */
    _Atomic int          landing_pool_released;
    /* Chain repair (chainPendingTick): how many followers held the batch when
     * the count last grew, and when; a repair runs when it stalls short of a
     * majority. repair_running keeps the batch (and landing_va) alive while a
     * repair thread uses it. */
    int                  repair_last_have;
    long long            repair_progress_ms;
    int                  repair_count;
    _Atomic int          repair_running;
} backpatchBatch;

/* chain-pipeline: spawn the pipelined forwarder for a batch (defined far below,
 * after the chain-forward machinery; called from rdmaDoneSlotsInitCommand). */
static void rdmaSpawnPipelineForward(backpatchBatch *b);

/* chain-pipeline: capture one slot's landing-block snapshot (defined far below,
 * near backpatchPoolWorkerMain). Called from rdmaDoneSlotsChunkCommand at
 * chunk-arrival so the forwarder can post without waiting on the pool workers. */
static void captureSlotSnapshot(backpatchBatch *b, int slot);
/* Set around a capture made on the MAIN thread (rdmaDoneSlotsChunkCommand): no
 * landing barrier there. The barrier checksums each block at least twice; with
 * full 2 MiB blocks (30M keys, ~1800 per slot) that is ~0.7 ms per slot, 244 ms
 * for a 342-slot chunk, twelve times per 3 -> 4 migration, with the recipient
 * leader's event loop stopped: the fault-free run fell from ~142k to ~18k ops/s
 * (2026-10-04; it was ~150k -> ~135k on 2026-10-01). The barrier was added to
 * this capture on 2026-10-02 as a guard while chasing S9; the cause there was
 * the CQ completion accounting. The donor sends DONE-SLOTS-CHUNK only after its
 * RDMA writes are acknowledged, and the local merge keeps its own barrier
 * (FillShadow, off the main thread). */
static __thread int capture_no_barrier = 0;
static int  batchPoolRange(backpatchBatch *b, char **base, size_t *bytes);
static int  landingBlocksInRange(int slot, const char *base, size_t bytes, void **out, int max);

#define BACKPATCH_RING_CAPACITY 64u

static backpatchBatch *backpatch_ring[BACKPATCH_RING_CAPACITY];
static _Atomic uint64_t backpatch_ring_head = 0;
static _Atomic uint64_t backpatch_ring_tail = 0;
static sem_t backpatch_wake;
static pthread_t backpatch_thread_tid;
static _Atomic int backpatch_thread_shutdown = 0;
static int backpatch_thread_started = 0;

static int backpatch_dispose_pipe[2] = {-1, -1};
static pthread_mutex_t backpatch_dispose_mu = PTHREAD_MUTEX_INITIALIZER;
static list *backpatch_dispose_list = NULL;

/* Phase B.5: batches in BACKPATCH_DONE whose MGN_RECP_DURABLE log + dispose are
 * deferred pending CHAIN-ACK from the chain tail. chainPendingTick polls
 * rdmaLeaderChainAckCount; when it crosses the batch's baseline, we log
 * MGN_RECP_DURABLE + RECP_TXN_DONE and dispose. */
static pthread_mutex_t backpatch_chain_pending_mu = PTHREAD_MUTEX_INITIALIZER;
static list *backpatch_chain_pending = NULL;
static long long chain_pending_timer_id = -1;
#define CHAIN_PENDING_TICK_MS 25
/* AqRaft #4: retired — the leader no longer fires MGN_RECP_DURABLE on a deadline
 * (it faked durability; the real CHAIN-ACK always arrives, just after ~5s). Kept
 * defined for reference / possible future "probe the tail" cadence. */
#define CHAIN_PENDING_TIMEOUT_MS 5000   /* (unused) former fake-durability deadline */

/* Aqueduct: per-slot work threadpool. The dispatcher (the single consumer of
 * the SPSC backpatch_ring) fans a batch's slots out across N pool workers;
 * the worker that decrements backpatchBatch.remaining to 0 transitions the
 * batch to DONE and hands it to the dispose pipe.
 *
 * Pool size is server.rdma_backpatch_pool_size, read at thread-start time
 * and stored in backpatch_pool_size (config range is 1..BACKPATCH_POOL_MAX,
 * enforced by the config layer). */
#define BACKPATCH_POOL_MAX 32

typedef struct backpatchSlotWork {
    backpatchBatch *batch;   /* parent batch (back-pointer for completion accounting) */
    redisDb        *db;      /* cached from batch->db (avoids load in tight loop) */
    int             slot;
    /* AqRaft chain∥merge decouple: the pool worker does TWO things per item —
     * (1) capture the donor landing-block VA for the chain forwarder (read-only,
     * safe to run for any session) and (2) FillShadow+merge (must stay serialized
     * across sessions via the merge gate). `captured`=0 means do (1) then gate (2);
     * a PENDING session's item is then buffered in held_items and re-enqueued at
     * promotion with `captured`=1, so the second pass skips (1) and does only (2).
     * This lets a pending session's CHAIN forward start with its transfer instead
     * of waiting for the prior session's whole merge. */
    int             captured;
    int             chunk_seq;   /* DONE-SLOTS-CHUNK seq this slot belongs to (for
                                  * per-chunk backpatch-start timestamps). */
} backpatchSlotWork;

static list            *backpatch_work_queue = NULL;          /* list of backpatchSlotWork* */
static pthread_mutex_t  backpatch_work_mu    = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t   backpatch_work_cv    = PTHREAD_COND_INITIALIZER;

/* AqRaft xsession merge-serialization gate. With N landing pools the donors'
 * TRANSFERs overlap, but the recipient SHADOW-BUILD+MERGE must stay serial across
 * sessions (r_allocator/Fenwick are not session-safe). So only ONE session's
 * per-slot work items may be in backpatch_work_queue at a time: g_active_merge_batch
 * is that session (NULL = idle); other sessions' DONE-SLOTS-CHUNK items are buffered
 * in a pendingSession.held_items list and promoted (spliced onto the work queue) at
 * the active session's merge_done, in arrival (= dispatch = merge) order. All under
 * backpatch_work_mu. Only used when server.rdma_chain_xsession is on. */
typedef struct pendingSession {
    backpatchBatch *batch;
    list           *held_items;   /* backpatchSlotWork* buffered until this session is promoted */
} pendingSession;
static backpatchBatch  *g_active_merge_batch = NULL;
static list            *g_pending_sessions   = NULL;   /* FIFO of pendingSession* */

static pthread_t        backpatch_pool_tids[BACKPATCH_POOL_MAX];
static int              backpatch_pool_size  = 0;     /* Snapshot of config at start. */
static int              backpatch_pool_started = 0;

static dict *backpatch_batches_by_key = NULL;

/* Recipient-local allocator for per-batch chain session ids (see
 * backpatchBatch.chain_sess). They must be unique across LEADERS, not only within
 * one process: a follower keeps what it received under the old leader's ids, and
 * when it is promoted its own new sessions must not reuse them. With every process
 * counting from BASE+0, a promoted follower's first re-ship got the id of the old
 * leader's first batch, its own "received" record of that batch counted as a
 * follower ack, and RECP_DURABLE was committed with no follower holding the data
 * (C11, 2026-10-22: one copy for 33 s; the forwarder then ran on the freed batch
 * and stalled the next rounds 20 s). Each process starts its counter at its start
 * time in microseconds (mod 1e14, far below the 800000000000000000 re-ship ids). */
#define RDMA_CHAIN_SESS_BASE 700000000000000000LL
static _Atomic long long g_chain_sess_seq = -1;
static long long chainSessAlloc(void) {
    long long s = atomic_load_explicit(&g_chain_sess_seq, memory_order_acquire);
    if (s < 0) {
        long long seed = ustime() % 100000000000000LL;
        atomic_compare_exchange_strong(&g_chain_sess_seq, &s, seed);
    }
    return RDMA_CHAIN_SESS_BASE +
           atomic_fetch_add_explicit(&g_chain_sess_seq, 1, memory_order_relaxed);
}
static pthread_mutex_t backpatch_batches_mu = PTHREAD_MUTEX_INITIALIZER;

/* ====================================================================== *
 *  Double-buffer backpatch (option 3).
 *
 *  Pool worker fills a per-slot SHADOW dict (worker-private) instead of
 *  touching db->keys. When a slot's shadow is full, the worker enqueues a
 *  merge job; the main thread's mergeBackpatchTick drains the queue
 *  MERGE_KEYS_PER_TICK keys per tick, moving entries from shadow into the
 *  live slot dict (or freeing them if live already has the key — live wins
 *  because that's a client write that landed during the migration window).
 *  A slot is counted as applied (batch->idx, ->applied, ->remaining) at
 *  MERGE completion, not at shadow-fill completion, so BACKPATCH-STATUS
 *  reports DONE only after the live dict has every staged key.
 *
 *  Concurrency invariants:
 *    - Worker writes only to its slot's shadow. No live access. No locks
 *      on live, no rehash pause, no cross-slot guard needed.
 *    - Main thread owns live entirely (client traffic + merge). Single
 *      writer to live → no dict races.
 *    - The shadow handoff is via backpatch_merge_queue under
 *      backpatch_merge_mu; the worker writes one byte to the existing
 *      backpatch_dispose_pipe to wake the main thread, which arms the
 *      merge timer if not already armed.
 * ====================================================================== */

typedef struct backpatchMergeWork {
    backpatchBatch *batch;     /* parent batch */
    redisDb        *db;        /* cached from batch->db */
    int             slot;
    dict           *shadow;    /* worker-filled, main-thread drains */
    dictIterator   *iter;      /* persistent across ticks; NULL until first tick */
    int             total;     /* shadow size at handoff (stats) */
    int             moved;     /* entries transferred into live so far */
    int             skipped_existing; /* don't-clobber: key already in live dict;
                                       * the staged value was discarded because a
                                       * post-FLIP client write is fresher. Aggregated
                                       * into batch->clobber_skipped at BACKPATCH_DONE. */
    int             already_drained;  /* AqRaft --rdma-merge-background: the pool worker
                                       * already drained shadow->live under per-slot locks
                                       * (moved/skipped_existing preset, shadow freed).
                                       * mergeBackpatchTick then skips the drain loop and
                                       * only runs the completion accounting on the main
                                       * thread. */
} backpatchMergeWork;

#define MERGE_KEYS_PER_TICK 512
#define MERGE_TICK_DELAY_MS 1

static list           *backpatch_merge_queue   = NULL; /* list of backpatchMergeWork* */
static pthread_mutex_t backpatch_merge_mu      = PTHREAD_MUTEX_INITIALIZER;
static long long       backpatch_merge_timer_id = -1;

/* AqRaft --rdma-merge-background instrumentation: measure the worker-thread merge. */
static _Atomic long long g_bgm_cpu_us   = 0;  /* cumulative pool-worker merge CPU (µs) */
static _Atomic long long g_bgm_moved    = 0;  /* cumulative keys adopted into live */
static _Atomic long long g_bgm_skipped  = 0;  /* cumulative don't-clobber skips */
static _Atomic long long g_bgm_first_us  = 0;  /* ustime() of the first worker drain */
extern dictType        dbDictType;             /* server.c — shadow uses same type as live */

static sds backpatchBatchKey(const char *src_node_id, long long src_mig_id) {
    return sdscatfmt(sdsempty(), "%s:%I", src_node_id, src_mig_id);
}

/* Phase 4d format: RDMA DONE-SLOTS <src_node_id> <src_mig_id> <s1> ... <sN>
 * Older format (no src_node_id/src_mig_id, just slots) is detected by trying
 * to interpret argv[2] as a slot number: if it parses as 0..CLUSTER_SLOTS-1
 * AND argv[3] (if present) ALSO parses similarly, we treat the entire tail
 * as slots (legacy). Otherwise we expect the new format. The legacy path
 * still enqueues onto the SPSC ring, just without tracking metadata. */
void rdmaDoneSlotsCommand(client *c) {
    if (c->argc < 3) {
        addReplyError(c, "DONE-SLOTS: at least one slot required");
        return;
    }

    /* Try to parse the new format: argv[2] = src_node_id (40 chars),
     * argv[3] = src_mig_id, argv[4..] = slots. */
    const char *src_node_id = "";
    long long src_mig_id = 0;
    int slot_arg_start = 2;
    if (c->argc >= 5) {
        sds maybe_id = c->argv[2]->ptr;
        long long maybe_mig;
        if (sdslen(maybe_id) == CLUSTER_NAMELEN &&
            getLongLongFromObject(c->argv[3], &maybe_mig) == C_OK)
        {
            src_node_id = maybe_id;
            src_mig_id = maybe_mig;
            slot_arg_start = 4;
        }
    }
    int n_slots = c->argc - slot_arg_start;
    if (n_slots <= 0) {
        addReplyError(c, "DONE-SLOTS: no slot ids");
        return;
    }

    /* Allocate the backpatchBatch up front; ownership transfers to the
     * backpatch thread on successful enqueue. */
    backpatchBatch *b = zmalloc(sizeof(*b));
    b->db = c->db;
    b->n_slots = n_slots;
    b->slots = zmalloc((size_t) n_slots * sizeof(int));
    memcpy(b->src_node_id, src_node_id, strlen(src_node_id));
    b->src_node_id[strlen(src_node_id)] = '\0';
    b->src_mig_id = src_mig_id;
    b->chain_sess = chainSessAlloc();
    b->sess_lo = b->sess_hi = -1;
    atomic_store(&b->idx, 0);
    atomic_store(&b->applied, 0);
    atomic_store(&b->clobber_skipped, 0);
    atomic_store(&b->state, BACKPATCH_QUEUED);
    atomic_store(&b->remaining, n_slots);
    atomic_store(&b->bp_inprog_released, 0);
    b->err = NULL;
    pthread_mutex_init(&b->err_mu, NULL);
    /* AqRaft pool-free: capture this donor's landing-pool region (set at
     * REGISTER-BLOCK-SLOTS) so backpatchFinalize can reclaim it. */
    {
        rdmaCachedConnection *cc = rdmaGetConnection(c);
        b->landing_pool_base  = cc ? cc->landing_pool_base  : NULL;
        b->landing_pool_bytes = cc ? cc->landing_pool_bytes : 0;
        b->landing_pool_buf   = cc ? cc->aqueduct_pool_buf  : NULL;
    }
    b->t_started = time(NULL);
    b->t_ended = 0;
    for (int j = 0; j < n_slots; j++) {
        long long s;
        if (getLongLongFromObject(c->argv[slot_arg_start + j], &s) != C_OK ||
            s < 0 || s >= CLUSTER_SLOTS) {
            zfree(b->slots);
            pthread_mutex_destroy(&b->err_mu);
            zfree(b);
            addReplyError(c, "slot id out of range");
            return;
        }
        b->slots[j] = (int) s;
    }
    regHoldToBatch(regHoldFirstSlot(b->slots, n_slots));   /* this batch takes over its registration's hold */
    /* Phase C: legacy DONE-SLOTS knows all slots up front; mirror them
     * into covered_slots so the chain-encode path sees the same list. */
    b->chain_forwarded = 0;
    b->chain_acked = 0;
    b->chain_baseline_ack_count = 0;
    b->repair_last_have = 0;
    b->repair_progress_ms = 0;
    b->repair_count = 0;
    atomic_store(&b->repair_running, 0);
    /* AqRaft 3-flag DONE + parallel chain spawn — see backpatchBatch struct. */
    atomic_store_explicit(&b->merge_done, 0, memory_order_relaxed);
    atomic_store_explicit(&b->indx_applied, 0, memory_order_relaxed);
    atomic_store_explicit(&b->snapshots_captured, 0, memory_order_relaxed);
    atomic_store_explicit(&b->chain_spawn_initiated, 0, memory_order_relaxed);
    atomic_store_explicit(&b->pipeline_spawn_initiated, 0, memory_order_relaxed);
    b->snapshot_ready = NULL;   /* legacy bulk DONE-SLOTS: no streaming → no pipeline */
    b->landing_va = NULL;
    atomic_store_explicit(&b->landing_pool_released, 0, memory_order_relaxed);
    b->covered_slots = zmalloc((size_t) n_slots * sizeof(int));
    memcpy(b->covered_slots, b->slots, (size_t) n_slots * sizeof(int));
    b->covered_slot_count = n_slots;
    /* AqRaft Stage 3: the legacy bulk path is single-block per slot (covered_slots
     * == b->slots). Make the per-block fields consistent: one position per slot,
     * slot_pos_base[slot]=its index, nb=1, so capture/forward behave as before. */
    b->total_blocks = n_slots;
    b->announced = zcalloc(CLUSTER_SLOTS / 8);
    b->pc_chunk_of = zmalloc(CLUSTER_SLOTS * sizeof(short));
    for (int s_ = 0; s_ < CLUSTER_SLOTS; s_++) b->pc_chunk_of[s_] = -1;
    b->pc_size = zcalloc(RDMA_PERCHUNK_MAX * sizeof(unsigned short));
    b->pc_repl = zcalloc(RDMA_PERCHUNK_MAX * sizeof(_Atomic int));
    b->pc_idx  = zcalloc(RDMA_PERCHUNK_MAX * sizeof(_Atomic int));
    b->slot_pos_base = zmalloc((size_t) CLUSTER_SLOTS * sizeof(int));
    b->slot_pos_nb   = zcalloc((size_t) CLUSTER_SLOTS * sizeof(int));
    for (int s = 0; s < CLUSTER_SLOTS; s++) b->slot_pos_base[s] = -1;
    for (int i = 0; i < n_slots; i++) {
        int s = b->slots[i];
        if (s >= 0 && s < CLUSTER_SLOTS) { b->slot_pos_base[s] = i; b->slot_pos_nb[s] = 1; }
    }
    pthread_mutex_init(&b->covered_mu, NULL);
    b->chunk_slots = 0;
    atomic_store_explicit(&b->bp_chunk_logged, 0, memory_order_relaxed);
    atomic_store_explicit(&b->ch_chunk_logged, 0, memory_order_relaxed);
    /* AqRaft zero-copy chain forward: no snapshot pool. When a chain is
     * configured, allocate the per-slot landing-VA array (n_slots pointers); the
     * pool worker fills it with the donor block VAs and the (non-pipelined)
     * PerSlot forwarder RDMA-reads them directly. landing_consumers = 2 so the
     * ring buffer is recycled only after both merge and forward finish. */
    int chain_cfg = (server.rdma_chain_followers != NULL &&
                     sdslen(server.rdma_chain_followers) > 0);
    b->donor_snapshot_pool = NULL;
    b->donor_snapshot_pool_bytes = 0;
    if (chain_cfg) {
        b->landing_va = zcalloc((size_t) n_slots * sizeof(void *));
        if (b->landing_va == NULL) {
            serverLog(LL_WARNING,
                "DONE-SLOTS: landing_va zcalloc(%zu ptrs) failed", (size_t) n_slots);
        }
    }
    b->landing_fwd_counted = (chain_cfg && b->landing_va != NULL) ? 1 : 0;
    b->fwd_final = 0;
    b->fwd_held = NULL;
    b->fwd_released = 0; b->fwd_blk_done = NULL; b->fwd_slot_ok = NULL;
    atomic_store_explicit(&b->landing_consumers, 1 + b->landing_fwd_counted,
                          memory_order_relaxed);

    /* Index by (src_node_id, src_mig_id) for BACKPATCH-STATUS lookups. The dict
     * stores the batch under the key sds; we drop+re-add if a previous
     * batch with the same key is still hanging around (rare; admin retry). */
    if (backpatch_batches_by_key != NULL && strlen(src_node_id) == CLUSTER_NAMELEN) {
        sds key = backpatchBatchKey(src_node_id, src_mig_id);
        pthread_mutex_lock(&backpatch_batches_mu);
        dictReplace(backpatch_batches_by_key, key, b);
        pthread_mutex_unlock(&backpatch_batches_mu);
    }

    /* AqRaft chain: when rdma-chain-followers is set, kick off chain
     * establishment to those followers. Mirrors the DONE-SLOTS-INIT hook —
     * legacy DONE-SLOTS path needs it too since not every donor sends
     * DONE-SLOTS-INIT (depends on cluster-rdma-transfer-overlap on the donor).
     * Pool sized to n_slots * 2 MiB so the leader can pass-through each
     * raw block plus per-block padding to the follower's landing pool. */
    if (server.rdma_chain_followers != NULL &&
        sdslen(server.rdma_chain_followers) > 0) {
        long long pool_bytes = (long long) n_slots * RDMAMIG_BLOCK_SIZE_BYTES;
        /* Chain is keyed by the batch's UNIQUE chain_sess, not the donor's
         * colliding src_mig_id — each batch gets its own follower session +
         * landing pool (see backpatchBatch.chain_sess). */
        for (int _i = 0; _i < n_slots; _i++) {
            if (b->sess_lo < 0 || b->slots[_i] < b->sess_lo) b->sess_lo = b->slots[_i];
            if (b->slots[_i] > b->sess_hi) b->sess_hi = b->slots[_i];
        }
        serverLog(LL_NOTICE,
            "AqRaft chain: batch node=%.8s mig_id=%lld -> chain_sess=%lld (legacy DONE-SLOTS)",
            src_node_id, src_mig_id, b->chain_sess);
        rdmaChainSpawnEstablish(b->chain_sess, pool_bytes,
                                server.rdma_chain_followers, b->sess_lo, b->sess_hi);
    }

    /* Try to enqueue on the SPSC ring. Safe to run on a dedicated backpatch
     * thread now that databasesCron is paused for the migration window
     * (see server.recipient_backpatch_in_progress in databasesCron). Main-
     * thread reads on importing slots still serialize against the backpatch
     * thread's dbAdd via the per-slot rwlock (Path B narrow wraps in db.c). */
    /* AqRaft --rdma-merge-background: mark all of this batch's slots as
     * background-merging on the main thread before the backpatch thread fans
     * them out to workers (see rdmaDoneSlotsChunkCommand for the rationale). */
    if (server.rdma_merge_background) {
        for (int i = 0; i < n_slots; i++) bgMergeSlotSetActive(b->slots[i], 1);
    }

    int enqueued = 0;
    if (backpatch_thread_started) {
        uint64_t head = atomic_load_explicit(&backpatch_ring_head, memory_order_relaxed);
        uint64_t tail = atomic_load_explicit(&backpatch_ring_tail, memory_order_acquire);
        if (head - tail < BACKPATCH_RING_CAPACITY) {
            backpatch_ring[head & (BACKPATCH_RING_CAPACITY - 1)] = b;
            atomic_store_explicit(&backpatch_ring_head, head + 1, memory_order_release);
            sem_post(&backpatch_wake);
            enqueued = 1;
        }
    }

    if (!enqueued) {
        /* Ring full or thread not running — fall back to the chunked main-
         * thread tick path. Convert backpatchBatch into pendingBackpatch and let
         * migrationBackpatchTick handle it. */
        pendingBackpatch *p = zmalloc(sizeof(*p));
        p->db = c->db;
        p->n_slots = n_slots;
        p->slots = zmalloc((size_t) n_slots * sizeof(int));
        memcpy(p->slots, b->slots, (size_t) n_slots * sizeof(int));
        p->idx = 0;
        p->applied = 0;
        if (pending_applies == NULL) pending_applies = listCreate();
        listAddNodeTail(pending_applies, p);
        if (migration_backpatch_timer_id == -1) {
            migration_backpatch_timer_id = aeCreateTimeEvent(server.el,
                MIGRATION_TICK_DELAY_MS, migrationBackpatchTick, NULL, NULL);
        }
        /* The backpatchBatch we allocated for tracking is left in the index
         * dict; mark it as BACKPATCH_DONE inline so BACKPATCH-STATUS reports it
         * correctly once the chunked tick finishes the work. Note: this
         * inline state transition is unsynchronized with the actual
         * chunked backpatch progress — it's a coarse "queued / done" view in
         * the fallback path. The fallback is taken only on overflow, so
         * this is best-effort. */
        atomic_store(&b->state, BACKPATCH_DONE);
        atomic_store(&b->remaining, 0);  /* No pool worker will touch this batch. */
        b->t_ended = time(NULL);
        /* Re-enable databasesCron — backpatch is done. Paired with the incr in
         * rdmaRegisterBlockSlotsCommand (moved out of RECV-FLIP for early-FLIP). */
        if (atomic_exchange(&b->bp_inprog_released, 1) == 0)
            recipientBackpatchInProgressAdd(-1);   /* restore dict resize on 1->0 (bg-merge); exactly-once */
        /* The Fenwick tree is re-enabled + rebuilt by recipientBackpatchInProgressAdd. */
        /* Note: recipient's slot meta is already STABLE (set in RECV-FLIP).
         * The MIGRATING→STABLE transition here was tried but caused
         * concurrent-mutation issues with main-thread Path B; reverted. */
        serverLog(LL_NOTICE,
            "RDMA DONE-SLOTS (chunked fallback): queued %d slots; %lu in-flight",
            n_slots, listLength(pending_applies));
    } else {
        serverLog(LL_NOTICE,
            "RDMA DONE-SLOTS (backpatch-thread): enqueued %d slots from %.*s mig_id=%lld",
            n_slots, CLUSTER_NAMELEN, src_node_id, src_mig_id);
    }
    addReply(c, shared.ok);
}

/* Aqueduct TRANSFER/BACKPATCH overlap path.
 *
 * RDMA DONE-SLOTS-INIT <src_node_id> <src_mig_id> <total_slots>[:<slot_lo>-<slot_hi>]
 *
 * slot_lo/slot_hi (optional, in the same argument: the command's arity is fixed
 * in the committed commands.def): the session's slot range, the key of the recipient session
 * in the Raft log (MGN_RECP_TXN_START); this batch's chain view is kept under
 * it.
 *
 * Pre-allocate a backpatchBatch sized to total_slots so per-chunk DONE-SLOTS-CHUNK
 * RPCs can append per-slot work items onto the pool work queue without needing
 * to know the final batch size up front. State starts as BACKPATCH_RUNNING so
 * the donor's BACKPATCH-STATUS poll sees "running" immediately after INIT.
 * The pool worker that decrements remaining → 0 (cluster_rdma.c around :1258)
 * transitions to BACKPATCH_DONE and runs the existing dispose path. */
static void xferGateActivity(void);   /* recipient transfer gate (defined below) */
static void xferGateRelease(void);

void rdmaDoneSlotsInitCommand(client *c) {
    xferGateActivity();   /* the active transfer is alive (transfer gate idle check) */
    if (c->argc != 5) {
        addReplyError(c, "DONE-SLOTS-INIT: expected <src_node_id> <src_mig_id> "
                         "<total_slots>[:<slot_lo>-<slot_hi>]");
        return;
    }
    sds src_node_id = c->argv[2]->ptr;
    if (sdslen(src_node_id) != CLUSTER_NAMELEN) {
        addReplyError(c, "src_node_id must be 40 chars");
        return;
    }
    long long src_mig_id, total_slots_ll;
    if (getLongLongFromObject(c->argv[3], &src_mig_id) != C_OK) {
        addReplyError(c, "src_mig_id must be an integer");
        return;
    }
    int rlo = -1, rhi = -1;
    {
        const char *ts = c->argv[4]->ptr;
        int nf = sscanf(ts, "%lld:%d-%d", &total_slots_ll, &rlo, &rhi);
        if (nf < 1) total_slots_ll = -1;
        if (nf != 3 || rlo < 0 || rhi < rlo || rhi >= CLUSTER_SLOTS) rlo = rhi = -1;
    }
    if (total_slots_ll <= 0 || total_slots_ll > CLUSTER_SLOTS) {
        addReplyError(c, "total_slots out of range");
        return;
    }
    int total_slots = (int) total_slots_ll;

    backpatchBatch *b = zmalloc(sizeof(*b));
    b->db = c->db;
    b->n_slots = total_slots;
    b->slots = NULL;   /* No eager slot list — CHUNK RPCs deliver work items directly. */
    memcpy(b->src_node_id, src_node_id, CLUSTER_NAMELEN);
    b->src_node_id[CLUSTER_NAMELEN] = '\0';
    b->src_mig_id = src_mig_id;
    b->chain_sess = chainSessAlloc();
    b->sess_lo = b->sess_hi = -1;
    b->sess_lo = rlo;
    b->sess_hi = rhi;
    regHoldToBatch(rlo);
    atomic_store(&b->idx, 0);
    atomic_store(&b->applied, 0);
    atomic_store(&b->clobber_skipped, 0);
    atomic_store(&b->state, BACKPATCH_RUNNING);
    atomic_store(&b->remaining, total_slots);
    atomic_store(&b->bp_inprog_released, 0);
    b->err = NULL;
    pthread_mutex_init(&b->err_mu, NULL);
    /* AqRaft pool-free: capture this donor's landing-pool region for reclaim. */
    {
        rdmaCachedConnection *cc = rdmaGetConnection(c);
        b->landing_pool_base  = cc ? cc->landing_pool_base  : NULL;
        b->landing_pool_bytes = cc ? cc->landing_pool_bytes : 0;
        b->landing_pool_buf   = cc ? cc->aqueduct_pool_buf  : NULL;
        /* AqRaft Stage 3: per-BLOCK chain-forward position count. Falls back to
         * total_slots (one block/slot) if the connection didn't record it. */
        size_t tb = cc ? cc->landing_pool_total_blocks : 0;
        b->total_blocks = (tb >= (size_t) total_slots) ? (int) tb : (int) total_slots;
    }
    b->t_started = time(NULL);
    b->t_ended = 0;
    /* Phase C tracking. */
    b->chain_forwarded = 0;
    b->chain_acked = 0;
    b->chain_baseline_ack_count = 0;
    b->repair_last_have = 0;
    b->repair_progress_ms = 0;
    b->repair_count = 0;
    atomic_store(&b->repair_running, 0);
    /* AqRaft 3-flag DONE + parallel chain spawn — see backpatchBatch struct. */
    atomic_store_explicit(&b->merge_done, 0, memory_order_relaxed);
    atomic_store_explicit(&b->indx_applied, 0, memory_order_relaxed);
    atomic_store_explicit(&b->snapshots_captured, 0, memory_order_relaxed);
    atomic_store_explicit(&b->chain_spawn_initiated, 0, memory_order_relaxed);
    atomic_store_explicit(&b->pipeline_spawn_initiated, 0, memory_order_relaxed);
    b->snapshot_ready = NULL;
    b->landing_va = NULL;
    atomic_store_explicit(&b->landing_pool_released, 0, memory_order_relaxed);
    /* AqRaft Stage 3: covered_slots is the per-BLOCK position array (a fat slot
     * appears at total_blocks >= total_slots positions). slot_pos_base/nb map a
     * slot id → its position range, filled in Phase C, read at capture. */
    b->covered_slots = zmalloc((size_t) b->total_blocks * sizeof(int));
    b->covered_slot_count = 0;
    b->announced = zcalloc(CLUSTER_SLOTS / 8);
    b->pc_chunk_of = zmalloc(CLUSTER_SLOTS * sizeof(short));
    for (int s_ = 0; s_ < CLUSTER_SLOTS; s_++) b->pc_chunk_of[s_] = -1;
    b->pc_size = zcalloc(RDMA_PERCHUNK_MAX * sizeof(unsigned short));
    b->pc_repl = zcalloc(RDMA_PERCHUNK_MAX * sizeof(_Atomic int));
    b->pc_idx  = zcalloc(RDMA_PERCHUNK_MAX * sizeof(_Atomic int));
    b->slot_pos_base = zmalloc((size_t) CLUSTER_SLOTS * sizeof(int));
    b->slot_pos_nb   = zcalloc((size_t) CLUSTER_SLOTS * sizeof(int));
    for (int s = 0; s < CLUSTER_SLOTS; s++) b->slot_pos_base[s] = -1;
    pthread_mutex_init(&b->covered_mu, NULL);
    b->chunk_slots = 0;
    atomic_store_explicit(&b->bp_chunk_logged, 0, memory_order_relaxed);
    atomic_store_explicit(&b->ch_chunk_logged, 0, memory_order_relaxed);
    /* AqRaft zero-copy chain forward: no snapshot pool. When a chain is
     * configured, allocate the per-slot landing-VA array (tiny: total_slots
     * pointers) and the readiness flags; the pool worker fills landing_va[i] with
     * the donor block VA and the forwarder RDMA-reads it directly. landing_consumers
     * = 2 (merge + forward) so the ring buffer is recycled only when BOTH are done;
     * 1 (merge only) when no chain. */
    int chain_cfg = (server.rdma_chain_followers != NULL &&
                     sdslen(server.rdma_chain_followers) > 0);
    b->donor_snapshot_pool = NULL;          /* removed: forward reads landing buf */
    b->donor_snapshot_pool_bytes = 0;
    if (chain_cfg) {
        /* AqRaft Stage 3: one landing-VA + ready flag per BLOCK position. */
        b->landing_va = zcalloc((size_t) b->total_blocks * sizeof(void *));
        if (b->landing_va == NULL) {
            serverLog(LL_WARNING,
                "DONE-SLOTS-INIT: landing_va zcalloc(%zu ptrs) failed", (size_t) b->total_blocks);
        }
        /* chain-pipeline: per-block ready flags (zero-init = not captured). */
        if (server.rdma_chain_pipeline && b->landing_va != NULL)
            b->snapshot_ready = zcalloc((size_t) b->total_blocks * sizeof(_Atomic uint8_t));
    }
    b->landing_fwd_counted = (chain_cfg && b->landing_va != NULL) ? 1 : 0;
    b->fwd_final = 0;
    b->fwd_held = NULL;
    b->fwd_released = 0;
    b->fwd_blk_done = NULL; b->fwd_slot_ok = NULL;
    if (b->landing_fwd_counted && b->snapshot_ready != NULL && server.rdma_fwd_slot_gate) {
        b->fwd_blk_done = zcalloc((size_t) b->total_blocks);
        b->fwd_slot_ok = zcalloc(CLUSTER_SLOTS);
    }
    atomic_store_explicit(&b->landing_consumers, 1 + b->landing_fwd_counted,
                          memory_order_relaxed);

    if (backpatch_batches_by_key != NULL) {
        sds key = backpatchBatchKey(src_node_id, src_mig_id);
        pthread_mutex_lock(&backpatch_batches_mu);
        dictReplace(backpatch_batches_by_key, key, b);
        pthread_mutex_unlock(&backpatch_batches_mu);
    } else {
        /* Backpatch infrastructure not initialized — caller is using the
         * legacy path or running outside cluster mode. Fail loudly. */
        zfree(b);
        addReplyError(c, "backpatch infrastructure not initialized");
        return;
    }

    /* xsession merge-serialization gate: DONE-SLOTS-INIT arrives in dispatch order
     * (sg1, sg2, sg3) = merge order. The first session in becomes the ACTIVE merge
     * session (its CHUNK items flow straight to the work queue); later sessions are
     * queued PENDING so their CHUNK items are buffered until the prior session's
     * merge_done promotes them. Off → no-op (items always flow to the queue). */
    if (server.rdma_chain_xsession) {
        pthread_mutex_lock(&backpatch_work_mu);
        if (g_active_merge_batch == NULL) {
            g_active_merge_batch = b;
        } else {
            pendingSession *ps = zmalloc(sizeof(*ps));
            ps->batch = b;
            ps->held_items = listCreate();
            listAddNodeTail(g_pending_sessions, ps);
        }
        pthread_mutex_unlock(&backpatch_work_mu);
    }

    serverLog(LL_NOTICE,
        "RDMA DONE-SLOTS-INIT: batch from %.*s mig_id=%lld total_slots=%d "
        "(TRANSFER/BACKPATCH overlap)",
        CLUSTER_NAMELEN, b->src_node_id, src_mig_id, total_slots);

    /* Pass-through chain: if rdma-chain-followers is configured, kick off
     * chain establishment to those followers in the background so the chain
     * landing pools + QPs are up by the time the leader's backpatch finishes
     * and wants to forward. Pool sized to total_BLOCKS * 2 MiB (AqRaft Stage 3)
     * so it fits every block of every slot the leader RDMA-WRITEs through —
     * total_blocks == total_slots when all slots are single-block. Single
     * detached pthread per session; leaderEstablishChain is internally protected
     * against duplicate setup for the same src_mig_id. */
    if (server.rdma_chain_followers != NULL &&
        sdslen(server.rdma_chain_followers) > 0) {
        long long pool_bytes = (long long) b->total_blocks * RDMAMIG_BLOCK_SIZE_BYTES;
        /* Chain is keyed by the batch's UNIQUE chain_sess, not the donor's
         * colliding src_mig_id — each batch gets its own follower session +
         * landing pool (see backpatchBatch.chain_sess). */
        serverLog(LL_NOTICE,
            "AqRaft chain: batch node=%.8s mig_id=%lld -> chain_sess=%lld (DONE-SLOTS-INIT)",
            src_node_id, src_mig_id, b->chain_sess);
        rdmaChainSpawnEstablish(b->chain_sess, pool_bytes,
                                server.rdma_chain_followers, b->sess_lo, b->sess_hi);
        /* chain-pipeline: spawn the dedicated forwarder NOW (not at merge-done)
         * so it RDMA-forwards each block to F1 as the backpatch workers capture
         * it, overlapping the forward with the transfer + merge. */
        rdmaSpawnPipelineForward(b);
    }
    /* "NOTICE": this node takes chunk notices over RDMA (rdmaChunkNoticeRecv). */
    if (g_chunk_notice_rx) addReplyStatus(c, "OK NOTICE");
    else addReply(c, shared.ok);
}

/* RDMA DONE-SLOTS-CHUNK <src_node_id> <src_mig_id> <chunk_seq> <s1> ... <sK>
 *
 * Append K per-slot work items onto backpatch_work_queue for the batch
 * created by a prior DONE-SLOTS-INIT. Pool workers pick them up immediately;
 * the worker that decrements remaining → 0 finalizes the batch (no change
 * from the existing single-batch flow). chunk_seq is currently advisory (for
 * logs/debugging); ordering is not enforced. */
/* A chunk of a batch has landed in our landing pool: enqueue its slots for the
 * backpatch workers (shared by DONE-SLOTS-CHUNK over TCP and the chunk notice over
 * RDMA, see rdmaChunkNoticeRecv). Slots already announced are skipped, so the same
 * chunk arriving both ways is applied once. Main thread. Returns NULL, or an error
 * message for the TCP reply. */
static pthread_mutex_t g_chunk_announce_mu = PTHREAD_MUTEX_INITIALIZER;
static const char *rdmaChunkLanded(const char *src_node_id, long long src_mig_id,
                                   long long chunk_seq, const int *slots_in, int n_in,
                                   const char *via) {
    xferGateActivity();   /* the active transfer is alive (transfer gate idle check) */
    sds key = backpatchBatchKey(src_node_id, src_mig_id);
    pthread_mutex_lock(&backpatch_batches_mu);
    backpatchBatch *b = backpatch_batches_by_key
        ? dictFetchValue(backpatch_batches_by_key, key) : NULL;
    pthread_mutex_unlock(&backpatch_batches_mu);
    sdsfree(key);
    if (b == NULL) return "no such backpatch batch — DONE-SLOTS-INIT first";
    for (int j = 0; j < n_in; j++)
        if (slots_in[j] < 0 || slots_in[j] >= CLUSTER_SLOTS) return "slot id out of range";

    /* Validate + build all work items before taking the queue lock, so we
     * hold the lock only long enough to splice the tail. */
    backpatchSlotWork **items = zmalloc((size_t) (n_in > 0 ? n_in : 1) * sizeof(*items));
    int n_slots = 0;
    pthread_mutex_lock(&g_chunk_announce_mu);
    for (int j = 0; j < n_in; j++) {
        int s = slots_in[j];
        if (b->announced != NULL) {
            if (b->announced[s >> 3] & (1u << (s & 7))) continue;   /* came the other way */
            b->announced[s >> 3] |= (unsigned char) (1u << (s & 7));
        }
        backpatchSlotWork *w = zmalloc(sizeof(*w));
        w->batch = b;
        w->db    = b->db;
        w->slot  = s;
        w->captured = 0;
        w->chunk_seq = (int) chunk_seq;
        items[n_slots++] = w;
    }
    if (b->pc_chunk_of != NULL && chunk_seq >= 0 && chunk_seq < RDMA_PERCHUNK_MAX) {
        for (int j = 0; j < n_slots; j++) b->pc_chunk_of[items[j]->slot] = (short) chunk_seq;
        b->pc_size[chunk_seq] = (unsigned short) (b->pc_size[chunk_seq] + n_slots);
    }
    pthread_mutex_unlock(&g_chunk_announce_mu);
    if (n_slots == 0) { zfree(items); return NULL; }
    /* First chunk's slot count = the uniform chunk size, used to map a
     * covered_slots position to a chunk seq in the forwarder. */
    if (chunk_seq == 0) b->chunk_slots = n_slots;

    /* Local inventory (apply-then-mark): the donor RDMA-WROTE this chunk's
     * blocks into our landing pool BEFORE sending DONE-SLOTS-CHUNK, so the
     * bytes are physically present on this node as of now. */
    for (int j = 0; j < n_slots; j++)
        rdmaInvMarkReceived(src_mig_id, items[j]->slot);

    /* Phase C: append this chunk's slots to covered_slots BEFORE enqueuing
     * the worker items. The pass-through chain snapshot in the backpatch
     * worker looks up the slot's index in covered_slots; if we enqueue
     * first, the worker can race and find the slot missing (snapshot
     * skipped → follower gets zero-filled blocks). */
    if (b->covered_slots != NULL && b->slot_pos_base != NULL && b->slot_pos_nb != NULL) {
        pthread_mutex_lock(&b->covered_mu);
        for (int j = 0; j < n_slots; j++) {
            int s = items[j]->slot;
            if (s < 0 || s >= CLUSTER_SLOTS) continue;
            /* AqRaft Stage 3: append ONE position per landing BLOCK of this slot,
             * not one per slot. The donor registered the slot's blocks at REGISTER
             * time (before transfer), so the count is stable here. A fat slot gets
             * nb consecutive positions carrying the same slot id; the capture step
             * places each block's VA at its position. Record the slot's base so
             * capture can find its positions. slot_pos_base>=0 → already appended
             * (defensive against a slot arriving in two chunks). */
            if (b->slot_pos_base[s] >= 0) continue;
            /* Count only THIS batch's blocks: after a crash a resumed session's
             * slot also has the crashed session's stale landing blocks (another
             * pool). Counting those reserved phantom positions; the capture then
             * filled them with a duplicate that overwrote the NEXT slot's position
             * (positions are contiguous), so followers got a neighbour's block
             * and missed this slot's keys (S2: sg4 leader-only keys). */
            char *pbase = NULL; size_t pbytes = 0;
            int nb = batchPoolRange(b, &pbase, &pbytes)
                   ? landingBlocksInRange(s, pbase, pbytes, NULL, 0)
                   : r_allocator_get_landing_blocks_for_slot(s, NULL, 0);
            if (nb < 1) nb = 1;
            b->slot_pos_base[s] = b->covered_slot_count;
            b->slot_pos_nb[s]   = 0;
            for (int m = 0; m < nb && b->covered_slot_count < b->total_blocks; m++) {
                b->covered_slots[b->covered_slot_count++] = s;
                b->slot_pos_nb[s]++;
            }
        }
        pthread_mutex_unlock(&b->covered_mu);
    }

    /* xsession merge-serialization gate: only the ACTIVE merge session's items may
     * enter the work queue (where pool workers shadow-build+merge them). A PENDING
     * session's items are buffered in its held_items list — no broadcast — until the
     * prior session's merge_done promotes it. covered_slots above stays ungated so
     * the snapshot lookup still finds the slot once items are promoted. */
    /* AqRaft chain∥merge decouple: ALWAYS enqueue chunk items to the work queue
     * (no per-session held-buffering here anymore). The pool worker captures every
     * session's landing VAs immediately — so a PENDING session's CHAIN forward
     * starts with its transfer instead of waiting for the prior session's whole
     * merge — and gates only FillShadow+merge by the serialization (buffering a
     * pending item in held_items AFTER capture; see backpatchPoolWorkerMain). */
    /* AqRaft --rdma-merge-background: mark these slots as background-merging on
     * the MAIN THREAD, BEFORE the workers can pick them up. This makes
     * clusterSlotIsImporting(slot) true so every subsequent main-thread keyspace
     * accessor takes the per-slot lock — closing the TOCTOU with the worker's
     * locked drain (the worker clears the flag after draining each slot). */
    if (server.rdma_merge_background) {
        for (int j = 0; j < n_slots; j++) bgMergeSlotSetActive(items[j]->slot, 1);
    }

    /* AqRaft chain-pipeline: capture each slot's landing-block snapshot NOW on the
     * MAIN THREAD (the chunk's data has just landed), BEFORE enqueuing the work
     * items — so the pipelined chain forwarder can post immediately, instead of
     * waiting for a pool worker (which may be saturated draining the ACTIVE
     * session's merge) to reach this chunk. This decouples chain-forward start
     * from the merge pipeline: a PENDING/last session's forward overlaps its own
     * backpatch (previously it was serialized behind the active session's merge,
     * leaving the chain wire idle ~1s). Mark captured=1 so the worker skips its
     * now-redundant capture and jumps to FillShadow. Chain-configured only
     * (landing_va != NULL). Must precede the enqueue: once enqueued, a worker
     * could FillShadow the slot and overwrite the block before we capture it. */
    if (b->landing_va != NULL) {
        for (int j = 0; j < n_slots; j++) {
            capture_no_barrier = 1;   /* main thread: see capture_no_barrier */
            captureSlotSnapshot(b, items[j]->slot);
            capture_no_barrier = 0;
            items[j]->captured = 1;
        }
    }

    pthread_mutex_lock(&backpatch_work_mu);
    for (int j = 0; j < n_slots; j++) listAddNodeTail(backpatch_work_queue, items[j]);
    pthread_cond_broadcast(&backpatch_work_cv);
    pthread_mutex_unlock(&backpatch_work_mu);
    zfree(items);

    serverLog(LL_NOTICE,
        "RDMA DONE-SLOTS-CHUNK: from %.*s mig_id=%lld seq=%lld n_slots=%d via=%s",
        CLUSTER_NAMELEN, b->src_node_id, src_mig_id, chunk_seq, n_slots, via);
    return NULL;
}

/* RDMA DONE-SLOTS-CHUNK <src_node_id> <src_mig_id> <chunk_seq> <s1> ... <sK>
 *
 * Append K per-slot work items onto backpatch_work_queue for the batch
 * created by a prior DONE-SLOTS-INIT (rdmaChunkLanded). chunk_seq is advisory
 * (for logs/debugging); ordering is not enforced. */
void rdmaDoneSlotsChunkCommand(client *c) {
    if (c->argc < 6) {
        addReplyError(c, "DONE-SLOTS-CHUNK: expected <src_node_id> <src_mig_id> <chunk_seq> <slot> [<slot> ...]");
        return;
    }
    sds src_node_id = c->argv[2]->ptr;
    if (sdslen(src_node_id) != CLUSTER_NAMELEN) {
        addReplyError(c, "src_node_id must be 40 chars");
        return;
    }
    long long src_mig_id, chunk_seq;
    if (getLongLongFromObject(c->argv[3], &src_mig_id) != C_OK) {
        addReplyError(c, "src_mig_id must be an integer");
        return;
    }
    if (getLongLongFromObject(c->argv[4], &chunk_seq) != C_OK) {
        addReplyError(c, "chunk_seq must be an integer");
        return;
    }
    int n_slots = c->argc - 5;
    int *slots = zmalloc((size_t) n_slots * sizeof(int));
    for (int j = 0; j < n_slots; j++) {
        long long s;
        if (getLongLongFromObject(c->argv[5 + j], &s) != C_OK || s < 0 || s >= CLUSTER_SLOTS) {
            zfree(slots);
            addReplyError(c, "slot id out of range");
            return;
        }
        slots[j] = (int) s;
    }
    const char *err = rdmaChunkLanded(src_node_id, src_mig_id, chunk_seq, slots, n_slots, "tcp");
    zfree(slots);
    if (err) addReplyError(c, err);
    else addReply(c, shared.ok);
}

/* ---- Chunk notices over RDMA ----------------------------------------------------
 * The donor announces each landed chunk with a small SEND on the migration QP that
 * carried the chunk's data, instead of DONE-SLOTS-CHUNK on its TCP control link:
 * a TCP-only partition between the leaders then no longer holds back a chunk whose
 * data has already arrived (C15, 2026-10-22: chunks 42-56 were announced 6.4 s late),
 * and on an RC QP the notice arrives only after the chunk's writes have been placed.
 * The listener's receive thread (rdmamig_server_create_recv) queues each notice and
 * wakes the main thread through backpatch_dispose_pipe; rdmaChunkNoticeDrain runs it
 * there. Advertised in the DONE-SLOTS-INIT reply ("OK NOTICE"). */
#define RDMA_CHUNK_NOTICE_MAGIC 0x4e435141u   /* "AQCN" */
typedef struct __attribute__((packed)) {
    uint32_t  magic;
    uint16_t  ver;
    uint16_t  n;                        /* slots that follow */
    long long mig_id;
    long long seq;
    char      src[CLUSTER_NAMELEN];
    uint16_t  slots[];
} rdmaChunkNoticeWire;
#define RDMA_CHUNK_NOTICE_MAX_SLOTS \
    ((int) ((RDMAMIG_NOTICE_MAX - sizeof(rdmaChunkNoticeWire)) / sizeof(uint16_t)))

typedef struct rdmaChunkNotice {
    struct rdmaChunkNotice *next;
    char src[CLUSTER_NAMELEN + 1];
    long long mig_id, seq;
    int n;
    int slots[];
} rdmaChunkNotice;
static pthread_mutex_t g_chunk_notice_mu = PTHREAD_MUTEX_INITIALIZER;
static rdmaChunkNotice *g_chunk_notice_head = NULL, *g_chunk_notice_tail = NULL;

/* Receive thread of the migration listener. */
static void rdmaChunkNoticeRecv(const void *data, uint32_t len, void *arg) {
    UNUSED(arg);
    const rdmaChunkNoticeWire *w = data;
    if (len < sizeof(*w) || w->magic != RDMA_CHUNK_NOTICE_MAGIC || w->ver != 1 ||
        len < sizeof(*w) + (size_t) w->n * sizeof(uint16_t)) {
        serverLog(LL_WARNING, "RDMA chunk notice: malformed message (%u bytes) — dropped", len);
        return;
    }
    rdmaChunkNotice *m = zmalloc(sizeof(*m) + (size_t) w->n * sizeof(int));
    m->next = NULL;
    memcpy(m->src, w->src, CLUSTER_NAMELEN);
    m->src[CLUSTER_NAMELEN] = '\0';
    m->mig_id = w->mig_id; m->seq = w->seq; m->n = w->n;
    for (int i = 0; i < w->n; i++) m->slots[i] = w->slots[i];
    pthread_mutex_lock(&g_chunk_notice_mu);
    if (g_chunk_notice_tail) g_chunk_notice_tail->next = m; else g_chunk_notice_head = m;
    g_chunk_notice_tail = m;
    pthread_mutex_unlock(&g_chunk_notice_mu);
    char tick = 1;
    ssize_t wr = write(backpatch_dispose_pipe[1], &tick, 1);
    (void) wr;
}

/* Main thread (backpatchDisposePipeHandler). */
static void rdmaChunkNoticeDrain(void) {
    pthread_mutex_lock(&g_chunk_notice_mu);
    rdmaChunkNotice *m = g_chunk_notice_head;
    g_chunk_notice_head = g_chunk_notice_tail = NULL;
    pthread_mutex_unlock(&g_chunk_notice_mu);
    while (m) {
        rdmaChunkNotice *next = m->next;
        const char *err = rdmaChunkLanded(m->src, m->mig_id, m->seq, m->slots, m->n, "rdma");
        if (err)
            serverLog(LL_WARNING, "RDMA chunk notice: mig_id=%lld seq=%lld: %s",
                      m->mig_id, m->seq, err);
        zfree(m);
        m = next;
    }
}

/* Legacy stubs kept for server.c init-time call; the new recipientBackpatch
 * thread API below replaces these in functionality. */
void recipientBackpatchWorkerStart(void)  {}
void recipientBackpatchWorkerStop(void)   {}
void recipientBackpatchMuLock(void)       {}
void recipientBackpatchMuUnlock(void)     {}

/* ====================================================================== *
 *  Phase 4d: Recipient backpatch thread + SPSC lock-free ring                 *
 *                                                                          *
 *  Replaces the main-thread chunked migrationBackpatchTick. Producer is the    *
 *  main event loop (rdmaDoneSlotsCommand) when a DONE-SLOTS RPC lands;     *
 *  consumer is a single dedicated pthread that walks each batch's slots    *
 *  under clusterSlotLockWrite(slot) and calls rdmaBackpatchSlot — the same     *
 *  backpatch primitive the chunked path uses, just on a different thread.     *
 *                                                                          *
 *  Concurrency invariants:                                                 *
 *    - Single producer (main thread) → single consumer (backpatch thread).     *
 *    - Ring slots are backpatchBatch* pointers; ownership transfers on enqueue.*
 *    - backpatch thread sets cluster_slot_lock_held_by_thread = 1 around the   *
 *      slot wrlock so Path B keyspace wraps in db.c skip their own lock    *
 *      (no same-thread recursive rwlock).                                  *
 *    - backpatchBatch is freed by the backpatch thread via a 1-byte pipe message   *
 *      to the main thread; main thread does the zfree to keep             *
 *      malloc/free pairs single-threaded (jemalloc arena friendliness).   *
 *    - On ring overflow the producer falls back to the existing chunked    *
 *      migrationBackpatchTick path so DONE-SLOTS never blocks.                 *
 * ====================================================================== */

/* Pool worker: pull per-slot work items from backpatch_work_queue and apply
 * them. The dispatcher (drainBackpatchRing) pushes one item per slot when a
 * batch lands on the SPSC ring. The worker that decrements b->remaining to 0
 * transitions the batch to BACKPATCH_DONE and pushes to the dispose pipe,
 * inheriting the bookkeeping that the single-thread dispatcher used to do. */
/* Worker-private: read the staged blocks for `slot`, allocate kvobjs into the
 * recipient's r_allocator (its per-slot mutex makes that thread-safe), and
 * insert each kvobj pointer into a fresh `shadow` dict. Returns the populated
 * shadow (caller transfers ownership to the merge queue). Touches *no* live
 * keyspace state, so no Path B locks, no rehash pause, no per-slot wrlock —
 * the shadow is private to this thread until it's enqueued for merge. */
/* Migration-shadow dictType (Patch 9): same as dbDictType but keyDestructor
 * is NULL so dictRelease on the shadow doesn't try to decrRefCount kvobjs
 * whose memory lives inside the donor's RDMA-WRITTEN block (zfree would
 * corrupt the migration block which is registered to r_allocator). Don't-
 * clobber kvobjs left in the shadow at merge end leak into the block; the
 * block itself is intentionally not freed for the session's lifetime
 * (matches the existing register_existing_block contract — see
 * allocator.h:73-75). */
static dictType migrationShadowDictType;
static int migrationShadowDictTypeInited = 0;

static void initMigrationShadowDictType(void) {
    if (migrationShadowDictTypeInited) return;
    migrationShadowDictType = dbDictType;
    migrationShadowDictType.keyDestructor = NULL;
    migrationShadowDictTypeInited = 1;
}

/* Patch 9: pass-through raw-block install on the recipient.
 *
 * The donor's TRANSFER step now ships its r_allocator block byte-for-byte
 * into the recipient's pre-registered block. Each used segment in the block
 * holds a self-contained kvobj (encoding=OBJ_ENCODING_R_ALLOCATOR,
 * data_offset has slot id + value sds in-segment offset). The recipient
 * walks segments, fixes kv->ptr from data_offset, and adds the kvobj to a
 * fresh `shadow` dict that the main thread later merges into the live
 * kvstore. No per-key sdsnewlen + r_allocator_insert_kvobj — the kvobjs
 * are reused in place inside the registered block. */
/* Set around a fill that must skip the landing barrier (promotion merge). */
static __thread int fill_shadow_no_barrier = 0;

/* LANDING BARRIER: spin until the blocks' content stops changing (two reads
 * 50us apart agree), bounded to 200 rounds (~10 ms). DONE-SLOTS-CHUNK arrives on
 * the TCP control channel and can overtake the donor's RDMA WRITE still landing
 * in our memory. Returns the number of rounds, 200 = did not settle. */
static int rdmaLandingSettle(void *const *blocks, int n_blocks) {
    uint64_t prev = 0;
    int it;
    for (it = 0; it < 200; it++) {
        rdmaSegCrcCtx cc = { 0, 0, 0 };
        for (int b = 0; b < n_blocks; b++)
            if (blocks[b])
                r_allocator_walk_used_segments((char *) blocks[b], rdmaSegCrcCb, &cc);
        if (it > 0 && cc.crc == prev) break;
        prev = cc.crc;
        usleep(50);
    }
    return it;
}

static dict *rdmaBackpatchSlotFillShadow(redisDb *db, int slot,
                                         int *out_total, int *out_skipped,
                                         const char *pool_lo, size_t pool_bytes)
{
    UNUSED(db);
    if (out_total)   *out_total = 0;
    if (out_skipped) *out_skipped = 0;

    /* AqRaft fix (thread-safety): this runs OFF the main thread (chainApplyWorker
     * on a follower, backpatch pool workers on the leader). It reads and mutates
     * the slot's r_allocator state — block list (get_block_buffers), segment
     * headers (walk + sanitize_imported_block), and the freelist (reset) — which
     * the MAIN thread also mutates via r_allocator_insert_kv when it raft-applies
     * client SETs to the same migrating slot. Without a shared lock those
     * concurrent doubly-linked-list / freelist mutations corrupted the heap
     * (recursive SIGSEGV under heavy write load, reproduced at 400 YCSB threads).
     * Hold the slot's (recursive) mutex across the whole read-modify-reset so it
     * is mutually exclusive with insert_kv. reset_freelist_for_slot re-locks the
     * same mutex internally — safe because it is recursive. */
    r_allocator_lock_slot(slot);

    /* AqRaft: walk ONLY the slot's landing (registered-existing) blocks — the
     * donor's shipped data. The slot's block list also holds ordinary allocator
     * blocks with kvobjs that post-FLIP client writes (raft-applied SETs) created
     * here; staging those LIVE objects is wrong: if the key is DELeted/overwritten
     * before the merge, the merge finds it absent and installs the FREED segment
     * (freelist words over its header -> "illegal decrRefCount ... refcount 0"
     * on the next write, or a deleted key resurrected). Sanitizing such a block
     * would also mark its free segments used. */
    /* With pool_lo set, only the blocks inside that pool: one batch's merge must
     * not sanitize/adopt another batch's landing blocks (e.g. a resumed
     * session's, not yet forwarded) — the same isolation the chain capture uses. */
    int n_blocks = r_allocator_get_landing_blocks_for_slot(slot, NULL, 0);
    if (n_blocks <= 0) {
        r_allocator_unlock_slot(slot);
        return NULL;
    }
    char **block_buffers = zmalloc((size_t) n_blocks * sizeof(char *));
    int got = r_allocator_get_landing_blocks_for_slot(slot, (void **) block_buffers, n_blocks);
    if (got < n_blocks) n_blocks = got;   /* returns the total; never index past the array */
    if (pool_lo != NULL) {
        int keep = 0;
        for (int i = 0; i < n_blocks; i++) {
            const char *bb = block_buffers[i];
            if (bb >= pool_lo && bb + RDMAMIG_BLOCK_SIZE_BYTES <= pool_lo + pool_bytes)
                block_buffers[keep++] = block_buffers[i];
        }
        n_blocks = keep;
        if (n_blocks == 0) {
            zfree(block_buffers);
            r_allocator_unlock_slot(slot);
            return NULL;
        }
    }

    /* LANDING BARRIER (correctness fix). DONE-SLOTS-CHUNK arrives over a SEPARATE
     * TCP control channel, so a slot\'s RDMA WRITE may still be DMA\'ing into our
     * pinned memory when backpatch begins — observed as ~1 boundary slot per
     * migration reading torn (half-landed), then stable a few ms later. The RC
     * WRITE completion is reaped on the DONOR, but that does not order against
     * this TCP-triggered read on the recipient. Spin until the block content
     * stops changing (two reads 50us apart agree) before applying, so we never
     * install a half-landed block. Bounded (<=10ms) so it can never hang. */
    if (server.rdma_landing_barrier && !fill_shadow_no_barrier) {
        uint64_t prev = 0;
        int it;
        for (it = 0; it < 200; it++) {
            rdmaSegCrcCtx cc = { 0, 0, 0 };
            for (int b = 0; b < n_blocks; b++)
                if (block_buffers[b])
                    r_allocator_walk_used_segments(block_buffers[b], rdmaSegCrcCb, &cc);
            if (it > 0 && cc.crc == prev) break;
            prev = cc.crc;
            usleep(50);
        }
        if (it >= 200)
            serverLog(LL_WARNING,
                "RDMA backpatch: slot=%d landing did not stabilize within barrier (proceeding)", slot);
        else if (it > 1 && server.rdma_reshard_debug_bytes)
            serverLog(LL_NOTICE,
                "RDMA backpatch: slot=%d landing barrier waited %d iters (~%dus) for RDMA to settle",
                slot, it, it * 50);
    }

    initMigrationShadowDictType();
    dict *shadow = dictCreate(&migrationShadowDictType);

    applySlotCtx ctx = { db, slot, 0, 0, 0, shadow };
    for (int b = 0; b < n_blocks; b++) {
        char *buf = block_buffers[b];
        if (buf == NULL) continue;
        r_allocator_walk_used_segments(buf, applySlotCb, &ctx);
        /* AqRaft Patch 17 (RESTORED — DIAGNOSTIC): sanitize the donor block.
         * Removing this caused a SIGSEGV in r_allocator_insert_kvobj on the
         * recipient leader (the merge/alloc path is NOT safe against the
         * donor's stale in-segment freelist pointers without it). The
         * zero-copy forward must therefore read the block BEFORE this runs —
         * see the per-block forward-before-sanitize ordering. */
        r_allocator_sanitize_imported_block(buf);
    }

    /* Reset the per-slot freelist: init_bloc_layout said "whole block is one
     * free segment", but the donor's writes occupy that memory now. Future
     * client writes (post-FLIP) will allocate a fresh block. */
    r_allocator_reset_freelist_for_slot(slot);
    /* End of the slot's allocator critical section; the rest only reads local
     * state (ctx) and frees our private block_buffers copy. */
    r_allocator_unlock_slot(slot);

    if (server.rdma_reshard_debug_bytes)
        serverLog(LL_NOTICE,
            "RDMA RESHARD-TRANSFER RCV-SHADOW: slot=%d used_segments=%u used_bytes=%zu crc64=%016llx",
            slot, ctx.crc_nseg, ctx.crc_bytes, (unsigned long long) ctx.crc);

    /* AqRaft diagnostic: distinguish the two ways a slot can stage zero keys.
     * We reached here with n_blocks > 0 (donor blocks WERE registered for this
     * slot), so installed==0 means the segment walker rejected every used
     * segment as a non-kvobj — i.e. the recipient's r_allocator/registration
     * state was not clean for this migration (the suspected cause of the
     * applied=0 we see on the 2nd/3rd successive migration into one node).
     * Logs n_blocks + skipped so we can tell "saw segments, rejected all"
     * (skipped>0) from "walker found no used segments at all" (skipped==0). */
    if (n_blocks > 0 && ctx.installed == 0) {
        serverLog(LL_WARNING,
            "RDMA shadow-fill: slot=%d n_blocks=%d staged=0 skipped_invalid=%d "
            "— donor blocks present but NO valid kvobjs staged "
            "(allocator/registration state not reset for this migration?)",
            slot, n_blocks, ctx.skipped_invalid);
    }

    zfree(block_buffers);
    if (out_total)   *out_total = ctx.installed;
    if (out_skipped) *out_skipped = ctx.skipped_invalid;
    return shadow;
}

/* Main thread: arm the merge timer if there's queued work and no timer is
 * already running. Called from the dispose-pipe handler (worker writes the
 * pipe after enqueuing) and from mergeBackpatchTick itself when re-queueing
 * is needed. */
static int mergeBackpatchTick(struct aeEventLoop *el, long long id, void *clientData);
static int chainPendingTick(struct aeEventLoop *el, long long id, void *clientData);
static void chainPendingEnqueue(backpatchBatch *b);

/* Add b to backpatch_chain_pending unless it is already there (caller holds
 * backpatch_chain_pending_mu). A batch listed twice is finalized twice, and
 * the second finalize reads freed memory. */
static void chainPendingAddLocked(backpatchBatch *b) {
    if (backpatch_chain_pending == NULL)
        backpatch_chain_pending = listCreate();
    if (listSearchKey(backpatch_chain_pending, b) != NULL) {
        serverLog(LL_WARNING, "chain-pending: batch %p (chain_sess=%lld) already listed; not re-adding",
                  (void *) b, b->chain_sess);
        return;
    }
    listAddNodeTail(backpatch_chain_pending, b);
}

/* Phase B.5: fire MGN_RECP_DURABLE + RECP_TXN_DONE for a finished batch and
 * push it onto the dispose list. Called both from the no-chain immediate
 * path and from chainPendingTick after chain-ack arrives. Caller must hold
 * NO mutex on b. */
/* AqRaft Patch 24: detached worker for the 2.86 GB zfree, so it doesn't
 * block the main thread when backpatchFinalize is called from
 * chainPendingTick. jemalloc's free of a 2.86 GB pool ~165 ms which
 * propagates into Jedis pool exhaustion on YCSB. */
static void *backpatchPoolFreeWorker(void *arg) {
    zfree(arg);
    return NULL;
}


/* AqRaft pool-reuse: ONE persistent recipient landing pool, registered once and
 * reused for every donor and round (mirrors the leader src-pool cache,
 * g_src_pool_cache in cluster_rdma_chain.c). Keyed on the recipient
 * rdmamig_server cm_id. registerWorkerThread reuses it (skipping mmap +
 * ibv_reg_mr — the ~0.4s/donor in-window registration) when a cached pool of
 * sufficient size on the same cm_id exists; otherwise it creates one (padded so
 * the +1 slot of round 2 still fits) and publishes it here. The merge indexes the
 * migrated kvobjs in place, so each pool is RETIRED as live keyspace storage after
 * its merge (never reused) and the landing ring is sized to cover the whole
 * migration without reuse. Donors are
 * serial (orchestrator gates donor N+1 on N's chain_durable), so the pool is
 * free by the time the next donor RDMA-writes into it. */
/* AqRaft landing-pool ring. Without xsession: ONE persistent pool (g_lp[0]),
 * reused serially (the original cached-pool optimization — register once, skip
 * the ~0.4s ibv_reg_mr per donor). With xsession (transfer-done dispatch) TWO
 * donors are in flight at once — donor N merging pool[g], donor N+1 RDMA-writing
 * pool[g^1] — so we keep N_LANDING_POOLS=2 and PING-PONG: registerWorkerThread
 * claims a free pool (round-robin), the merge worker frees it at merge_done. Both
 * pools are created on the FIRST register (in sg1's REGISTERING, which is BEFORE
 * the measured window), so sessions 2..6 alternate with zero merge-wait. A pool
 * is "free" once the prior occupant's keyspace merge has drained it. */
/* AqRaft zero-copy chain forward: a landing buffer is now held until BOTH the
 * local merge AND the chain forward (which RDMA-reads it directly) have drained
 * it — one extra forward-length per buffer — so bump the ring 3 -> 4 to absorb
 * an in-flight forward without stalling the next donor's transfer. */
/* AqRaft: 8 pools so the recipient ring covers a whole migration WITHOUT reuse
 * (n_rounds * n_donors = 2*3 = 6 < 8), matching N_FOLLOWER_LANDING_POOLS. The old
 * value 4 ("one per donor in a round + 1 forward") assumed pools are RECYCLED
 * between rounds; adopt-in-place instead RETIRES each pool as permanent live
 * storage (no recycle), so round 2 would block on the 30s
 * free-wait once round 1's pools are retired/held by the chain forward. */
#define N_LANDING_POOLS 8   /* >= n_rounds * n_donors; no within-migration reuse */
static void                  *g_lp_pool[N_LANDING_POOLS]  = {0};
static size_t                 g_lp_bytes[N_LANDING_POOLS] = {0};
static struct rdmamig_buffer *g_lp_buf[N_LANDING_POOLS]   = {0};

/* AqRaft: the [base, base+bytes) range of batch b's own landing pool, so per-batch
 * steps only touch this batch's blocks (a slot can also hold another session's
 * landing blocks after a crash/resume). 0 if unknown (legacy: no filter). */
static int batchPoolRange(backpatchBatch *b, char **base, size_t *bytes) {
    if (b == NULL || b->landing_pool_buf == NULL) return 0;
    for (int z = 0; z < N_LANDING_POOLS; z++) {
        if (g_lp_buf[z] == b->landing_pool_buf && g_lp_pool[z] != NULL) {
            *base = (char *) g_lp_pool[z]; *bytes = g_lp_bytes[z];
            return 1;
        }
    }
    return 0;
}

/* Landing blocks of `slot` inside [base, base+bytes); returns the count, fills
 * out[0..max-1] (oldest->newest). */
static int landingBlocksInRange(int slot, const char *base, size_t bytes, void **out, int max) {
    int total = r_allocator_get_landing_blocks_for_slot(slot, NULL, 0);
    if (total <= 0) return 0;
    void **all = zmalloc((size_t) total * sizeof(void *));
    int got = r_allocator_get_landing_blocks_for_slot(slot, all, total);
    if (got > total) got = total;
    int n = 0;
    for (int i = 0; i < got; i++) {
        const char *bb = all[i];
        if (bb >= base && bb + RDMAMIG_BLOCK_SIZE_BYTES <= base + bytes) {
            if (out != NULL && n < max) out[n] = all[i];
            n++;
        }
    }
    zfree(all);
    return n;
}
static void                  *g_lp_pd[N_LANDING_POOLS]    = {0};
static int                    g_lp_free[N_LANDING_POOLS]  = {1, 1, 1, 1, 1, 1, 1, 1};
static int                    g_lp_next = 0;     /* round-robin cursor (xsession) */
static pthread_mutex_t        g_lp_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t         g_lp_cv = PTHREAD_COND_INITIALIZER;

/* The landing pool claimed by a registration that has no batch yet, per first slot
 * (index + 1; 0 = none), under g_lp_mu. The batch returns the pool to g_lp_free once its
 * merge and forward are done (landingConsumerDone); a registration whose donor died before
 * DONE-SLOTS-INIT has no batch, so its pool stayed claimed for good: the next round of the
 * migration found no free pool and registered a new 2.2 GB one (~0.6 s in-window, and the
 * pinned memory leaked; S8, 2026-10-21). Released with the orphaned hold (regHoldTake). */
static int g_reg_pool_pending[CLUSTER_SLOTS];

static void landingPoolClaimedFor(int lo, int idx) {   /* caller holds g_lp_mu */
    if (lo >= 0 && lo < CLUSTER_SLOTS) g_reg_pool_pending[lo] = idx + 1;
}

static void landingPoolToBatch(int lo) {
    if (lo < 0 || lo >= CLUSTER_SLOTS) return;
    pthread_mutex_lock(&g_lp_mu);
    g_reg_pool_pending[lo] = 0;
    pthread_mutex_unlock(&g_lp_mu);
}

static void landingPoolOrphanRelease(int lo) {
    if (lo < 0 || lo >= CLUSTER_SLOTS) return;
    pthread_mutex_lock(&g_lp_mu);
    int idx = g_reg_pool_pending[lo] - 1;
    g_reg_pool_pending[lo] = 0;
    if (idx >= 0 && idx < N_LANDING_POOLS && !g_lp_free[idx]) {
        g_lp_free[idx] = 1;
        pthread_cond_broadcast(&g_lp_cv);
        serverLog(LL_WARNING, "RDMA REGISTER-BLOCK-SLOTS: landing pool %d of the registration of "
                  "slot %d that never started returned to the free ring", idx, lo);
    }
    pthread_mutex_unlock(&g_lp_mu);
}

/* AqRaft crash-recovery landing-pool right-sizing. A promoted sg4 leader's
 * donor re-ship (rdmaRecipientRecover) re-pulls exactly ONE session's slot range,
 * so registerWorkerThread needs only ONE landing pool, not the full xsession ring
 * of N_LANDING_POOLS. The normal ring is registered ONCE in the amortized
 * pre-window; a recovery re-ship happens IN the post-promotion critical path,
 * where creating all N pools costs ~1s ibv_reg_mr EACH (~7s serial for the 8-pool
 * ring, all to receive a single ~2.86 GB session — the S1 recovery bottleneck).
 * rdmaRecipientRecover publishes the active recovery slot range here;
 * registerWorkerThread caps n_pools to 1 for a job whose slots fall in it.
 * [lo,hi] during recovery, else [-1,-1]. */
static _Atomic int            g_recov_active_lo = -1;
static _Atomic int            g_recov_active_hi = -1;

/* AqRaft zero-copy chain forward: second registration of each landing-ring
 * buffer against the leader->F1 chain QP's cm_id/PD. The landing pool is
 * registered (g_lp_buf) on the recipient SERVER PD (donor incoming RDMA-write);
 * to RDMA-WRITE the SAME pages out to F1 the local source buffer must be on the
 * F1 client QP's PD. These are MRs over the same pages — no copy. Indexed
 * parallel to g_lp_buf; g_lp_fwd_cm tracks which cm_id each twin is bound to so
 * a fresh F1 connect (new cm_id) re-registers. Guarded by g_lp_mu. */
static struct rdmamig_buffer *g_lp_fwd_buf[N_LANDING_POOLS] = {0};
static struct rdma_cm_id     *g_lp_fwd_cm[N_LANDING_POOLS]  = {0};


/* Register every existing landing-ring buffer a SECOND time against f1_cm (the
 * leader->F1 chain QP's cm_id) so the chain forwarder can RDMA-WRITE the donor
 * bytes straight out of the landing pool — no snapshot, no src_pool. One extra
 * ibv_reg_mr per ring slot over the same pages. Idempotent; re-registers a slot
 * only if its twin is missing or was bound to a different cm_id. Skips ring
 * slots not yet created (registerWorkerThread mmaps them lazily; the forwarder's
 * rdmaLandingFwdBufFor lazy-ensures any slot created after this runs). Safe to
 * call off-main (it's an ibv_reg_mr). */
/* Landing pools retired by adopt-in-place (see landingConsumerDone), remembered
 * so a chain repair can still RDMA-read them: buffer handle -> mapping, plus a
 * lazily registered twin MR for the follower link in use. Guarded by g_lp_mu. */
#define N_RETIRED_LANDING_POOLS 32
static struct rdmamig_buffer *g_lpr_buf[N_RETIRED_LANDING_POOLS];
static void                  *g_lpr_pool[N_RETIRED_LANDING_POOLS];
static size_t                 g_lpr_bytes[N_RETIRED_LANDING_POOLS];
static struct rdmamig_buffer *g_lpr_fwd_buf[N_RETIRED_LANDING_POOLS];
static struct rdma_cm_id     *g_lpr_fwd_cm[N_RETIRED_LANDING_POOLS];
static int                    g_lpr_next = 0;

void rdmaLogIndexUpdateDone(const char *role, long long sess, const int *slots, int n_slots) {
    if (slots == NULL || n_slots <= 0) return;
    int lo = CLUSTER_SLOTS, hi = -1;
    for (int i = 0; i < n_slots; i++) {
        if (slots[i] < lo) lo = slots[i];
        if (slots[i] > hi) hi = slots[i];
    }
    serverLog(LL_NOTICE, "INDEX-UPDATE done: role=%s sess=%lld slots=%d-%d n=%d",
              role, sess, lo, hi, n_slots);
}

void rdmaEnsureLandingFwdReg(struct rdma_cm_id *f1_cm) {
    if (f1_cm == NULL) return;
    /* AqRaft 2026-11-06: register WITHOUT holding g_lp_mu. Pinning the pages of every
     * landing pool (N_LANDING_POOLS x 1.43 GB) takes ~0.3 s, and holding g_lp_mu across
     * it made a newly elected leader's first re-sent round wait to claim its landing pool
     * (S1: copy started 0.30 s after the donor re-shipped, right when "twins ensured" was
     * logged). Each pool is noted under the lock, registered unlocked, and the twin stored
     * only if the slot still holds the same buffer and still lacks a twin for f1_cm. */
    for (int i = 0; i < N_LANDING_POOLS; i++) {
        pthread_mutex_lock(&g_lp_mu);
        struct rdmamig_buffer *lb = g_lp_buf[i];
        int need = (lb != NULL) && !(g_lp_fwd_buf[i] != NULL && g_lp_fwd_cm[i] == f1_cm);
        char *pool = (char *) g_lp_pool[i];
        size_t bytes = g_lp_bytes[i];
        pthread_mutex_unlock(&g_lp_mu);
        if (!need) continue;                               /* not created yet, or done */
        struct rdmamig_buffer *fb = rdmamig_buffer_create_qp_pd(f1_cm, pool, bytes, 0);
        if (fb == NULL) {
            serverLog(LL_WARNING,
                "CHAIN: F1-PD reg of landing pool[%d] (%zu B) failed", i, bytes);
            continue;
        }
        pthread_mutex_lock(&g_lp_mu);
        if (g_lp_buf[i] == lb && !(g_lp_fwd_buf[i] != NULL && g_lp_fwd_cm[i] == f1_cm)) {
            g_lp_fwd_buf[i] = fb;          /* leak old twin: no destroy helper, same
                                              no-destroy contract as the src_pool MR */
            g_lp_fwd_cm[i]  = f1_cm;
        }                                  /* else: slot changed or a lazy register won
                                              the race -- this twin is leaked, unused */
        pthread_mutex_unlock(&g_lp_mu);
    }
}

/* Return the F1-PD twin MR of landing buffer `landing_buf` (a g_lp_buf[i]),
 * lazily registering it against f1_cm if needed. Returns NULL if landing_buf is
 * not a ring buffer or registration failed. Callable from cluster_rdma_chain.c. */
void *rdmaLandingFwdBufFor(void *landing_buf, struct rdma_cm_id *f1_cm) {
    if (landing_buf == NULL || f1_cm == NULL) return NULL;
    pthread_mutex_lock(&g_lp_mu);
    void *out = NULL;
    int found = 0;
    for (int i = 0; i < N_LANDING_POOLS; i++) {
        if (g_lp_buf[i] != (struct rdmamig_buffer *) landing_buf) continue;
        if (g_lp_fwd_buf[i] == NULL || g_lp_fwd_cm[i] != f1_cm) {
            struct rdmamig_buffer *fb =
                rdmamig_buffer_create_qp_pd(f1_cm, (char *) g_lp_pool[i], g_lp_bytes[i], 0);
            if (fb != NULL) { g_lp_fwd_buf[i] = fb; g_lp_fwd_cm[i] = f1_cm; }
        }
        out = g_lp_fwd_buf[i];
        found = 1;
        break;
    }
    /* A retired pool (now live keyspace storage) is still a valid source for a
     * chain repair: its mapping stays, only the ring slot was given up. */
    for (int i = 0; !found && i < N_RETIRED_LANDING_POOLS; i++) {
        if (g_lpr_buf[i] != (struct rdmamig_buffer *) landing_buf) continue;
        if (g_lpr_fwd_buf[i] == NULL || g_lpr_fwd_cm[i] != f1_cm) {
            struct rdmamig_buffer *fb =
                rdmamig_buffer_create_qp_pd(f1_cm, (char *) g_lpr_pool[i], g_lpr_bytes[i], 0);
            if (fb != NULL) { g_lpr_fwd_buf[i] = fb; g_lpr_fwd_cm[i] = f1_cm; }
        }
        out = (g_lpr_fwd_cm[i] == f1_cm) ? g_lpr_fwd_buf[i] : NULL;
        break;
    }
    pthread_mutex_unlock(&g_lp_mu);
    return out;
}

/* AqRaft lever #4 fix: reclaim the batch's donor landing pool exactly once,
 * off-main, and ONLY after the main-thread merge has fully drained. Both
 * mergeBackpatchTick (when it sets merge_done) and backpatchFinalize (when it
 * observes merge_done already set) call this; the CAS on landing_pool_released
 * makes the dereg+madvise happen exactly once. Callers MUST have established
 * that merge_done==1 (no more mergeBackpatchTick reads of v=src->ptr into the
 * pool) before calling — otherwise the pages could be dropped under an
 * in-flight insert. */
static void backpatchReleaseLandingPool(backpatchBatch *b) {
    if (b->landing_pool_buf == NULL) return;
    /* AqRaft adopt-in-place: the landing pool now backs LIVE keyspace kvobjs
     * (indexed in-place). NEVER dereg/madvise it — dropping the pages would lose
     * data. Mark released (so the refcount/finalize bookkeeping is consistent)
     * and keep everything resident. */
    atomic_store_explicit(&b->landing_pool_released, 1, memory_order_release);
}

/* AqRaft zero-copy chain forward: drop one consumer's hold on this batch's
 * landing ring buffer and, when the LAST consumer releases it, return the ring
 * slot to g_lp_free so the next donor can RDMA-write it. Consumers are the local
 * merge (always) and the chain forward (when followers are configured) — see
 * landing_consumers init. This is what prevents the next donor's RDMA-write from
 * racing the forwarder's RDMA-read of the same pages: with zero-copy the
 * forwarder reads the landing buffer directly, so releasing on merge_done alone
 * (the old behavior) would be a use-after-free. Always-on (not xsession-gated):
 * the ring claim now also respects g_lp_free unconditionally. */
/* AqRaft forward gate (see backpatchBatch.fwd_final): every forward of this
 * session's landing blocks is over — let FillShadow/merge touch them, and
 * re-enqueue the work items that reached the gate early. Call where the forward
 * consumer drops its landing hold, BEFORE landingConsumerDone. */
static void chainFwdGateOpen(backpatchBatch *b) {
    pthread_mutex_lock(&backpatch_work_mu);
    b->fwd_final = 1;
    int n = 0;
    if (b->fwd_held != NULL) {
        listIter li; listNode *ln; listRewind(b->fwd_held, &li);
        while ((ln = listNext(&li)) != NULL) {
            listAddNodeTail(backpatch_work_queue, listNodeValue(ln));
            n++;
        }
        listRelease(b->fwd_held);   /* frees nodes only; items now on the work queue */
        b->fwd_held = NULL;
        if (n > 0) pthread_cond_broadcast(&backpatch_work_cv);
    }
    pthread_mutex_unlock(&backpatch_work_mu);
    serverLog(LL_NOTICE, "CHAIN: sess=%lld forward gate open (%d held merge items released, "
              "%d slots released earlier, as their blocks reached the head)",
              b->src_mig_id, n, b->fwd_released);
}

/* Per-slot forward gate: block `idx` of this session is held by the chain head.
 * Called by the pipelined forwarder for every completed write, in its thread. */
/* Per-chunk timing: one more slot of `slot`'s chunk replicated to F1 (what = "REPL") or
 * merged into the leader's keyspace ("INDEX"); logs the chunk once all its slots are. */
static void perChunkCount(backpatchBatch *b, int slot, int repl) {
    if (b == NULL || b->pc_chunk_of == NULL || slot < 0 || slot >= CLUSTER_SLOTS) return;
    int c = b->pc_chunk_of[slot];
    if (c < 0 || c >= RDMA_PERCHUNK_MAX || b->pc_size[c] == 0) return;
    int n = atomic_fetch_add_explicit(repl ? &b->pc_repl[c] : &b->pc_idx[c], 1, memory_order_acq_rel) + 1;
    if (n == b->pc_size[c])
        serverLog(LL_NOTICE, "PERCHUNK %s mig_id=%lld slot0=%d seq=%d done (%d slots)",
                  repl ? "REPL" : "INDEX", b->src_mig_id, b->sess_lo, c, n);
}

static void chainFwdBlockDone(void *ctx, int idx) {
    backpatchBatch *b = ctx;
    if (b->fwd_blk_done == NULL || idx < 0 || idx >= b->total_blocks) return;
    /* a slot with several blocks has its id repeated at consecutive positions */
    pthread_mutex_lock(&b->covered_mu);
    int cnt = b->covered_slot_count;
    int slot = (idx < cnt && b->covered_slots != NULL) ? b->covered_slots[idx] : -1;
    int lo = idx, hi = idx;
    if (slot >= 0) {
        while (lo > 0 && b->covered_slots[lo - 1] == slot) lo--;
        while (hi + 1 < cnt && b->covered_slots[hi + 1] == slot) hi++;
    }
    pthread_mutex_unlock(&b->covered_mu);
    if (slot < 0 || slot >= CLUSTER_SLOTS) return;
    pthread_mutex_lock(&backpatch_work_mu);
    if (b->fwd_final || b->fwd_slot_ok == NULL) { pthread_mutex_unlock(&backpatch_work_mu); return; }
    b->fwd_blk_done[idx] = 1;
    int all = 1;
    for (int i = lo; i <= hi; i++) if (!b->fwd_blk_done[i]) { all = 0; break; }
    if (all && !b->fwd_slot_ok[slot]) {
        b->fwd_slot_ok[slot] = 1;
        perChunkCount(b, slot, 1);   /* the slot is on F1 */
        b->fwd_released++;
        if (b->fwd_held != NULL) {
            listIter li; listNode *ln; listRewind(b->fwd_held, &li);
            int moved = 0;
            while ((ln = listNext(&li)) != NULL) {
                backpatchSlotWork *w = listNodeValue(ln);
                if (w->slot != slot) continue;
                listAddNodeTail(backpatch_work_queue, w);
                listDelNode(b->fwd_held, ln);
                moved++;
            }
            if (moved > 0) pthread_cond_signal(&backpatch_work_cv);
        }
    }
    pthread_mutex_unlock(&backpatch_work_mu);
}

static void landingConsumerDone(backpatchBatch *b) {
    if (b->landing_pool_buf == NULL) return;
    int prev = atomic_fetch_sub_explicit(&b->landing_consumers, 1,
                                         memory_order_acq_rel);
    if (prev != 1) return;   /* other consumers still hold the buffer */
    pthread_mutex_lock(&g_lp_mu);
    for (int i = 0; i < N_LANDING_POOLS; i++) {
        if (g_lp_buf[i] == b->landing_pool_buf) {
            /* AqRaft adopt-in-place: this pool is now live keyspace storage —
             * RETIRE the ring slot instead of recycling it. NULL the slot so
             * registerWorkerThread mmaps a FRESH pool next round; the retired
             * pool's mmap + MR stay resident (the keyspace references them).
             * g_lp_free=1 lets the slot be re-created on demand. */
            {
                int r = g_lpr_next++ % N_RETIRED_LANDING_POOLS;
                g_lpr_buf[r] = g_lp_buf[i];  g_lpr_pool[r] = g_lp_pool[i];
                g_lpr_bytes[r] = g_lp_bytes[i];
                /* keep the twin already registered for the chain head, if any */
                g_lpr_fwd_buf[r] = g_lp_fwd_buf[i]; g_lpr_fwd_cm[r] = g_lp_fwd_cm[i];
            }
            g_lp_pool[i] = NULL; g_lp_buf[i] = NULL; g_lp_pd[i] = NULL;
            g_lp_bytes[i] = 0;   g_lp_free[i] = 1;
            g_lp_fwd_buf[i] = NULL; g_lp_fwd_cm[i] = NULL;  /* stale twin MR */
            break;
        }
    }
    pthread_cond_broadcast(&g_lp_cv);
    pthread_mutex_unlock(&g_lp_mu);
}

static void armChainPendingTimer(void);

typedef struct { long long sess; int lo, hi; backpatchBatch *b; } chainCatchUpJob;
static void *chainRepairWorker(void *arg);
static _Atomic int g_raft_is_leader;   /* defined below (rdmaRaftLeaderState) */
static void *chainCatchUpWorker(void *arg) {
    chainCatchUpJob *cj = arg;
    int lacking = rdmaLeaderChainCatchUp(cj->sess, cj->lo, cj->hi);
    /* A live follower still lacks the committed batch and no other follower
     * could serve it (the one that held it is dead: a 3-replica group that lost
     * the middle of its chain). The leader is then the only source: re-send the
     * blocks itself, as the pre-commit repair does. Without this the follower
     * kept lacking the round, and when it was elected later the group served a
     * keyspace without it (S6: sg6 lost its chain's middle node, redis4 became
     * leader 2 minutes later lacking round 1).
     * The lacking follower may still be claimed by the sender that died while
     * writing it (a claim expires after CHAIN_CLAIM_EXPIRE_MS, 30 s), so try
     * again a few times, ~15 s apart. */
    for (int t = 0; t < 6 && lacking > 0 && cj->b != NULL &&
                    atomic_load(&g_raft_is_leader) != 0; t++) {
        if (atomic_exchange_explicit(&cj->b->repair_running, 1, memory_order_acq_rel) == 0) {
            serverLog(LL_NOTICE, "CHAIN catch-up: sess=%lld slots=%d-%d — no follower can serve "
                      "the %d lacking one(s); the leader re-sends the batch (try %d)",
                      cj->sess, cj->lo, cj->hi, lacking, t + 1);
            (void) chainRepairWorker(cj->b);   /* clears repair_running */
        }
        sleep(12);
        lacking = rdmaLeaderChainCatchUp(cj->sess, cj->lo, cj->hi);   /* re-probe */
    }
    zfree(cj);
    return NULL;
}

static void backpatchFinalize(backpatchBatch *b) {
    /* AqRaft Patch 24: timing probe. backpatchFinalize is called from
     * chainPendingTick on the MAIN thread when chain-ack arrives. The 2.86
     * GB zfree might block the event loop long enough to exhaust YCSB
     * connection pool. Measure to confirm. */
    long long t0 = ustime();

    /* AqRaft fix (2026-06-05): the MGN_RECP_DURABLE / MGN_RECP_TXN_DONE emit below
     * MUST be thread-safe here. backpatchFinalize runs OFF the main thread in
     * the normal path (chainForwardWorker / backpatchFinalizeWorker), but
     * rdmaMgnLogAsync drives ONE shared event-loop async context that is
     * main-thread-only. Concurrent worker-thread sends raced and corrupted that
     * context, so only the first ~2 of N sessions' RECP_DURABLE/RECP_TXN_DONE ever
     * committed — leaving most migrated sessions UNINDEXED on the sg4 followers
     * (reads -MOVED to a follower then miss => mass read failures + post-
     * migration throughput collapse on read-heavy workloads). Fix: emit via the
     * thread-safe SYNC loopback (rdmaMgnLogSync, what migrationWorker uses) when
     * off-main; keep the async path only for the rare main-thread inline
     * fallback (chainPendingTick worker-spawn failure), where SYNC would
     * deadlock the event loop on its own RAFT.MGN-LOG. */
    int off_main = !pthread_equal(pthread_self(), server.main_thread_id);
    if (!off_main) {
        /* Never finalize on the main thread: MGN_RECP_DURABLE must be COMMITTED
         * before the donor is told "done", and waiting for a commit here would
         * deadlock the event loop that commits it. Hand the batch back to
         * chainPendingTick, which finalizes on a worker thread. */
        b->chain_acked = 1;
        pthread_mutex_lock(&backpatch_chain_pending_mu);
        chainPendingAddLocked(b);
        pthread_mutex_unlock(&backpatch_chain_pending_mu);
        armChainPendingTimer();
        return;
    }

    /* The slot RANGE is unique per donor session (session ids collide across
     * donors), so MGN_RECP_DURABLE carries slots=lo-hi: every replica keys the
     * session close, the durable-slot map and the tombstone window on it. */
    int _slot_lo = CLUSTER_SLOTS, _slot_hi = -1;
    if (b->covered_slots != NULL) {
        for (int _s = 0; _s < b->n_slots; _s++) {
            int _sl = b->covered_slots[_s];
            if (_sl < _slot_lo) _slot_lo = _sl;
            if (_sl > _slot_hi) _slot_hi = _sl;
        }
    }

    {
        /* MGN_RECP_DURABLE: a majority of the recipient group holds the range.
         * It says nothing about this leader's merge (index update), which runs
         * independently and may still be going. indx_applied is set only once
         * the entry is committed; BACKPATCH-STATUS answers "done" — so the
         * donor drops its copy — when the entry is committed AND the merge is
         * finished (backpatchBatchDoneGate). If it cannot be committed (this node
         * is no longer the leader), the batch stays un-finalized: the donor never
         * sees "done" from us and re-homes to the new leader. */
        char mgn_payload[192];
        snprintf(mgn_payload, sizeof(mgn_payload),
                 "sess=%lld slots=%d-%d n_slots=%d applied=%lld clobber_skipped=%lld",
                 b->src_mig_id, _slot_lo, _slot_hi, b->n_slots,
                 (long long) atomic_load(&b->applied),
                 (long long) atomic_load(&b->clobber_skipped));
        /* C6: recipient leader crash with the data on a follower, before RECP_DURABLE. */
        rdmaTestHook("before_recp_durable", b->src_mig_id);
        if (rdmaMgnLogSyncRetry("RECP_DURABLE", mgn_payload, 3) != 0) {
            serverLog(LL_WARNING,
                "backpatchFinalize sess=%lld slots=%d-%d: MGN_RECP_DURABLE could NOT be "
                "committed — batch left un-finalized, donor is not told done",
                b->src_mig_id, _slot_lo, _slot_hi);
            return;
        }
        /* C7: recipient leader crash after RECP_DURABLE committed, before the donor can
         * see "done". */
        rdmaTestHook("after_recp_durable", b->src_mig_id);
        atomic_store_explicit(&b->indx_applied, 1, memory_order_release);

        /* The range is durable. Followers the chain had to route around still
         * lack it: bring the live ones up to date in the background. */
        if (server.rdma_chain_followers != NULL && sdslen(server.rdma_chain_followers) > 0 &&
            _slot_hi >= _slot_lo) {
            chainCatchUpJob *cj = zmalloc(sizeof(*cj));
            cj->sess = b->chain_sess; cj->lo = _slot_lo; cj->hi = _slot_hi; cj->b = b;
            pthread_t ctid;
            if (pthread_create(&ctid, NULL, chainCatchUpWorker, cj) == 0) pthread_detach(ctid);
            else zfree(cj);
        }
    }
    long long t1 = ustime();
    size_t pool_size = b->donor_snapshot_pool_bytes;
    /* Free the donor snapshot pool — chain finalize is done, the bytes
     * have been RDMA-forwarded and applied on every follower. The batch
     * itself stays in backpatch_batches_by_key for BACKPATCH-STATUS
     * lookups (per existing dispose convention), but the 2.67 GiB pool
     * is no longer needed.
     *
     * AqRaft Patch 24: spawn a detached pthread for the zfree. Direct
     * zfree blocks the main thread ~165 ms (jemalloc munmaps 2.86 GB
     * across many arenas). Off-main means main thread keeps servicing
     * YCSB requests during the free. */
    if (b->donor_snapshot_pool != NULL) {
        void *pool = b->donor_snapshot_pool;
        b->donor_snapshot_pool = NULL;
        b->donor_snapshot_pool_bytes = 0;
        pthread_t tid;
        if (pthread_create(&tid, NULL, backpatchPoolFreeWorker, pool) == 0) {
            pthread_detach(tid);
        } else {
            zfree(pool); /* fallback: inline if pthread_create fails */
        }
    }
    /* chain-pipeline: the pipelined forwarder is done (CHAIN-FORWARDED was sent
     * before the ack that triggers this finalize), so its snapshot_ready bitmap
     * can be freed now. */
    if (b->snapshot_ready != NULL) {
        void *sr = b->snapshot_ready;
        b->snapshot_ready = NULL;
        zfree(sr);
    }
    if (b->fwd_slot_ok != NULL) {
        pthread_mutex_lock(&backpatch_work_mu);
        void *a1 = b->fwd_slot_ok, *a2 = b->fwd_blk_done;
        b->fwd_slot_ok = NULL; b->fwd_blk_done = NULL;
        pthread_mutex_unlock(&backpatch_work_mu);
        zfree(a1); zfree(a2);
    }
    /* AqRaft zero-copy chain forward: free the per-slot landing-VA array (small —
     * just pointers; the pages they referenced belong to the ring buffer and are
     * recycled by the refcount, not here). The forward consumer has finished. */
    /* With chain followers configured the array is kept (it is reclaimed with the
     * batch): the post-commit catch-up may need the leader to re-send this batch
     * to a live follower that lacks it, and without the array that re-send failed
     * with "leader no longer has the landing blocks". */
    if (b->landing_va != NULL &&
        (server.rdma_chain_followers == NULL || sdslen(server.rdma_chain_followers) == 0)) {
        void *lv = b->landing_va;
        b->landing_va = NULL;
        zfree(lv);
    }
    /* AqRaft Stage 3: slot_pos_base/slot_pos_nb are NOT freed here — they share
     * covered_slots' lifetime (the batch struct lives past finalize, kept for
     * BACKPATCH-STATUS / retried DONE-SLOTS-CHUNK). Freeing them at finalize while
     * covered_slots stays valid let a retried chunk pass the covered_slots!=NULL
     * guard and then deref a freed slot_pos_base → SIGSEGV. They are reclaimed
     * with the batch (same as covered_slots). */
    /* AqRaft pool-free (lever #4 fix): reclaim this session's donor landing
     * pool — but ONLY if the main-thread merge has already drained
     * (merge_done==1). mergeBackpatchTick reads each migrated value straight
     * out of the landing pool (v = src->ptr), so freeing it while merges are
     * still queued drops the pages under the main thread → SIGSEGV in
     * r_allocator_insert_kvobj. backpatchFinalize can be reached BEFORE the
     * merge finishes (the chain forward is spawned on last-snapshot-captured,
     * not last-merge), so here we release only when merge_done is observed; if
     * it isn't set yet, the mergeBackpatchTick path that sets merge_done will
     * perform the release instead. The CAS in backpatchReleaseLandingPool makes
     * this exactly-once regardless of which side wins. */
    if (atomic_load_explicit(&b->merge_done, memory_order_acquire)) {
        backpatchReleaseLandingPool(b);
    }
    long long t2 = ustime();
    pthread_mutex_lock(&backpatch_dispose_mu);
    listAddNodeTail(backpatch_dispose_list, b);
    pthread_mutex_unlock(&backpatch_dispose_mu);
    char tick = 1;
    ssize_t wr = write(backpatch_dispose_pipe[1], &tick, 1);
    (void) wr;
    long long t3 = ustime();

    long long total_us = t3 - t0;
    if (total_us > 50000) {
        serverLog(LL_WARNING,
            "backpatchFinalize sess=%lld: total=%lld us "
            "(mgn_log=%lld us, zfree(%zu B)=%lld us, dispose=%lld us) — main-thread blocked",
            b->src_mig_id, total_us, t1 - t0, pool_size, t2 - t1, t3 - t2);
    }
}

/* AqRaft Patch 16(D): pthread-friendly wrapper for backpatchFinalize.
 * Casting a `void (*)(backpatchBatch*)` to `void *(*)(void *)` is undefined
 * behavior under strict C; this shim keeps the conversion well-defined. */
static void *backpatchFinalizeWorker(void *arg) {
    backpatchFinalize((backpatchBatch *) arg);
    return NULL;
}

/* AqRaft Patch 16(B/C/D): one-shot detached pthread that takes a batch from
 * BACKPATCH_DONE through chain-forward + finalize without touching the main
 * thread. Replaces the inline mergeBackpatchTick code path that previously
 * did kvstoreFenwickRebuild (~100 ms) + rdmaLeaderChainForwardPerSlot (2.86
 * GB memcpy + 1365 RDMA-WRITE WR posts, ~1+ sec). The raft check-quorum
 * mechanism trips at election_timeout * 2 = 2 s of zero AppendEntries acks,
 * so any sub-2-sec main-thread block could leave the leader without quorum
 * and force a step-down. Running this off-main keeps the event loop free
 * to send/receive heartbeats throughout the migration window. */
typedef struct chainForwardJob {
    backpatchBatch *batch;        /* not owned: lives in backpatch_batches_by_key */
    int            *slots_copy;   /* owned: zfree on exit */
    int             n_slots;
    int             chain_configured;
} chainForwardJob;

static void *chainForwardWorker(void *arg) {
    chainForwardJob *job = arg;
    backpatchBatch *b = job->batch;

    /* The Fenwick tree stays deferred until the merge is done: see
     * recipientBackpatchInProgressAdd. */

    serverLog(LL_NOTICE,
        "RDMA backpatch-merge: batch DONE from %.*s mig_id=%lld "
        "n_slots=%d applied=%lld clobber_skipped=%lld [off-main]",
        CLUSTER_NAMELEN, b->src_node_id, b->src_mig_id, b->n_slots,
        (long long) atomic_load(&b->applied),
        (long long) atomic_load(&b->clobber_skipped));

    if (server.rdma_chain_pipeline && b->snapshot_ready != NULL &&
        (job->chain_configured ||
         atomic_load_explicit(&b->pipeline_spawn_initiated, memory_order_acquire))) {
        /* chain-pipeline: the dedicated pipeline forwarder (spawned at
         * DONE-SLOTS-INIT) owns the forward + BACKPATCH_DONE handoff and runs
         * concurrently with this merge. We only did the Fenwick rebuild + log
         * above; do NOT forward again here. It owns them also when its chain is
         * not up yet at merge-done (it waits for the chain): falling through to
         * the "no chain" branch below set chain_acked and committed RECP_DURABLE
         * with no follower holding the batch (C11, 2026-10-22: a new leader's
         * chain to a restarted follower came up 0.2 s after the merge; one copy
         * for 33 s, and the forwarder then ran on the finalized batch). */
        zfree(job->slots_copy);
        zfree(job);
        return NULL;
    }

    if (job->chain_configured) {
        /* (B) Chain forward off-main. rdmaLeaderChainForwardPerSlot is the
         * 2.86 GB memcpy + RDMA-WRITE WR posts that used to block main. */
        char errbuf[256] = {0};
        int frc = rdmaLeaderChainForwardPerSlot(b->chain_sess,
                                                job->slots_copy, job->n_slots,
                                                b->landing_va,
                                                b->landing_pool_buf,
                                                errbuf, sizeof(errbuf));
        /* AqRaft #4 Part B: if the forward to the head (F1) failed, F1 is dead.
         * Re-form the chain to the surviving follower and re-forward BEFORE we
         * drop the landing hold (the re-forward RDMA-reads the same landing
         * buffer). NEVER fake durability: if no live follower remains, leave the
         * batch un-finalized so the donor's poll fails the migration loudly. */
        if (frc != C_OK) {
            serverLog(LL_WARNING,
                "CHAIN: sess=%lld leader forward failed (%s) — attempting chain "
                "RE-FORM (never faking durability)", b->src_mig_id, errbuf);
            char rfe[256] = {0};
            if (rdmaLeaderChainDropDeadHead(b->chain_sess, rfe, sizeof(rfe)) == C_OK) {
                chainViewPublish(b->chain_sess, b->sess_lo, b->sess_hi, "reform");
                char fe2[256] = {0};
                frc = rdmaLeaderChainForwardPerSlot(b->chain_sess,
                                                    job->slots_copy, job->n_slots,
                                                    b->landing_va, b->landing_pool_buf,
                                                    fe2, sizeof(fe2));
                if (frc != C_OK)
                    serverLog(LL_WARNING,
                        "CHAIN: sess=%lld re-forward after RE-FORM also failed (%s) — NOT "
                        "firing MGN_RECP_DURABLE; fail loud rather than fake durability",
                        b->src_mig_id, fe2);
            } else {
                serverLog(LL_WARNING,
                    "CHAIN: sess=%lld chain RE-FORM impossible (%s) — no live majority; NOT "
                    "firing MGN_RECP_DURABLE (fail loud)", b->src_mig_id, rfe);
            }
        }
        /* Forwarder is done RDMA-reading the landing buffer (success OR give-up) —
         * drop the chain forward consumer's hold BEFORE any (possibly disposing)
         * finalize below, to avoid a use-after-free of b. Only in NON-pipelined
         * mode is this worker the forward consumer (pipelined:
         * chainPipelineForwardWorker is). */
        if (!server.rdma_chain_pipeline && b->landing_fwd_counted) {
            chainFwdGateOpen(b);
            landingConsumerDone(b);
        }
        if (frc == C_OK) {
            b->chain_forwarded = 1;
            pthread_mutex_lock(&backpatch_chain_pending_mu);
            chainPendingAddLocked(b);
            pthread_mutex_unlock(&backpatch_chain_pending_mu);
            /* armChainPendingTimer() is main-thread-only (aeCreateTimeEvent
             * is not thread-safe). Poke the dispose pipe to wake main; the
             * dispose handler arms the timer. */
            char tick = 1;
            ssize_t wr = write(backpatch_dispose_pipe[1], &tick, 1);
            (void) wr;
            serverLog(LL_NOTICE,
                "CHAIN: sess=%lld batch BACKPATCH_DONE -> "
                "pass-through forwarded %d slots (%zu B), MGN_RECP_DURABLE deferred [off-main]",
                b->src_mig_id, job->n_slots,
                (size_t) job->n_slots * (size_t) RDMAMIG_BLOCK_SIZE_BYTES);
        }
        /* else: frc != C_OK even after re-form → leave b un-finalized so the
         * donor's 60s BACKPATCH-STATUS poll fails the migration loudly. */
    } else {
        /* No chain forward ran here (no chain configured, or chain not ready).
         * In NON-pipelined mode this worker is the forward consumer, so drop its
         * hold now, BEFORE finalize disposes b. In pipelined mode the dedicated
         * chainPipelineForwardWorker owns the decrement — don't double-count. */
        if (!server.rdma_chain_pipeline && b->landing_fwd_counted) {
            chainFwdGateOpen(b);
            landingConsumerDone(b);
        }
        /* AqRaft 3-flag DONE: with no chain configured, MGN_RECP_DURABLE raft
         * replication is the sole durability path. Set chain_acked=1 so the
         * BACKPATCH-STATUS handler doesn't gate on a chain that doesn't exist. */
        b->chain_acked = 1;
        if (server.rdma_indx_upd_after_merge &&
            !atomic_load_explicit(&b->merge_done, memory_order_acquire))
            chainPendingEnqueue(b);   /* RECP_DURABLE after the merge (tick) */
        else
            backpatchFinalize(b);
    }

    zfree(job->slots_copy);
    zfree(job);
    return NULL;
}

/* AqRaft chain-pipeline: dedicated forwarder thread, spawned at DONE-SLOTS-INIT
 * (NOT at merge-done). It RDMA-forwards each slot's snapshot to F1 as soon as
 * the backpatch worker captures it (snapshot_ready[]), overlapping the forward
 * with the ongoing transfer + merge. On success it does the same BACKPATCH_DONE
 * handoff as chainForwardWorker's success path (chain_forwarded=1 → pending list
 * → poke dispose pipe so chainPendingTick finalizes on CHAIN-ACK). The
 * merge-done chainForwardWorker still runs for the Fenwick rebuild but SKIPS the
 * forward (this thread owns it). covered_slots is allocated at INIT and only
 * grows in count, so the pointer is stable; the forward reads slots[] only after
 * every block is posted, by which time covered_slots is fully populated. */
typedef struct { backpatchBatch *batch; } chainPipelineJob;
static void *chainPipelineForwardWorker(void *arg) {
    chainPipelineJob *job = arg;
    backpatchBatch *b = job->batch;
    char errbuf[256] = {0};
    /* AqRaft Stage 3: iterate over BLOCK positions (total_blocks), not slots, so
     * every block of a fat slot is forwarded. total_blocks == n_slots in the
     * common single-block case. */
    int frc = rdmaLeaderChainForwardPipelined(
                  b->chain_sess, b->sess_lo, b->covered_slots, b->total_blocks,
                  b->landing_va, b->landing_pool_buf,
                  b->snapshot_ready, &b->chunk_slots, &b->ch_chunk_logged,
                  chainFwdBlockDone, b,
                  errbuf, sizeof(errbuf));
    /* AqRaft #4 Part B: if the forward to the head (F1) failed, F1 is dead.
     * Re-form the chain to the surviving follower and re-forward BEFORE dropping
     * the landing hold (the re-forward RDMA-reads the same landing buffer).
     * NEVER fake durability: on a genuine re-form + re-forward, a REAL majority
     * (leader + F2) ends up holding the bytes and chainPendingTick finalizes on
     * F2's real CHAIN-ACK; if no live follower remains, leave the batch
     * un-finalized so the donor's poll fails the migration loudly. */
    if (frc != C_OK && strncmp(errbuf, "STALL-ABORT:", 12) == 0) {
        /* The crashed donor's snapshots never completed — a dead F1 is not the
         * cause, so re-forming to a follower is pointless (it would stall the
         * same way and re-hold the forward mutex). Abandon this superseded batch;
         * the recovery session's own forward carries the data. */
        serverLog(LL_WARNING,
            "CHAIN: sess=%lld forward abandoned (%s) — NOT re-forming (donor dead, "
            "superseded by recovery); batch left un-finalized",
            b->src_mig_id, errbuf);
        /* AqRaft S2 fix: this abandoned batch's merge will never finalize (donor
         * dead), so release its backpatch-in-progress hold here — else it leaks +1
         * forever and the recipient merge-drain barrier never reaches 0, blocking
         * NARROW/EVICT/reconcile for the donors that DID complete. */
        if (atomic_exchange(&b->bp_inprog_released, 1) == 0)
            recipientBackpatchInProgressAdd(-1);
    } else if (frc != C_OK) {
        serverLog(LL_WARNING,
            "CHAIN: sess=%lld pipelined forward failed (%s) — attempting chain "
            "RE-FORM (never faking durability)", b->src_mig_id, errbuf);
        char rfe[256] = {0};
        /* Per-slot gate: slots whose block reached the dead head are being merged.
         * The re-forward must not read a block in the middle of its merge, so let
         * the whole round merge first (see fwd_blk_done). */
        int merge_ok = 1;
        if (b->fwd_blk_done != NULL) {
            pthread_mutex_lock(&backpatch_work_mu);
            int rel = b->fwd_released;
            pthread_mutex_unlock(&backpatch_work_mu);
            if (rel > 0) {
                chainFwdGateOpen(b);
                long long t0 = mstime();
                while (!atomic_load_explicit(&b->merge_done, memory_order_acquire) &&
                       mstime() - t0 < 60000) usleep(2000);
                merge_ok = atomic_load_explicit(&b->merge_done, memory_order_acquire) != 0;
                serverLog(merge_ok ? LL_NOTICE : LL_WARNING,
                    "CHAIN: sess=%lld re-forward after a failed forward: %d slots were already "
                    "merging; waited %lld ms for the merge (%s)", b->src_mig_id, rel,
                    mstime() - t0, merge_ok ? "done" : "NOT done, not re-forwarding");
            }
        }
        if (!merge_ok) {
            /* leave the batch un-finalized (fail loud) */
        } else if (rdmaLeaderChainDropDeadHead(b->chain_sess, rfe, sizeof(rfe)) == C_OK) {
            chainViewPublish(b->chain_sess, b->sess_lo, b->sess_hi, "reform");
            char fe2[256] = {0};
            frc = rdmaLeaderChainForwardPipelined(
                      b->chain_sess, b->sess_lo, b->covered_slots, b->total_blocks,
                      b->landing_va, b->landing_pool_buf,
                      b->snapshot_ready, &b->chunk_slots, &b->ch_chunk_logged,
                      NULL, NULL,
                      fe2, sizeof(fe2));
            if (frc == C_OK)
                serverLog(LL_NOTICE,
                    "CHAIN: sess=%lld RE-FORMED + re-forwarded to surviving follower — "
                    "MGN_RECP_DURABLE deferred (awaiting REAL CHAIN-ACK from new tail)",
                    b->src_mig_id);
            else
                serverLog(LL_WARNING,
                    "CHAIN: sess=%lld re-forward after RE-FORM also failed (%s) — NOT "
                    "firing MGN_RECP_DURABLE; fail loud rather than claim false durability",
                    b->src_mig_id, fe2);
        } else {
            serverLog(LL_WARNING,
                "CHAIN: sess=%lld chain RE-FORM impossible (%s) — no live majority; NOT "
                "firing MGN_RECP_DURABLE (fail loud, never fake durability)",
                b->src_mig_id, rfe);
        }
    }
    /* All RDMA-reads of the landing buffer are done (success OR give-up) — drop
     * the chain-forward consumer's hold BEFORE adding to pending, to avoid a
     * use-after-free of b once chainPendingTick can dispose it. */
    if (b->landing_fwd_counted) {
        chainFwdGateOpen(b);
        landingConsumerDone(b);
    }
    if (frc == C_OK) {
        b->chain_forwarded = 1;
        pthread_mutex_lock(&backpatch_chain_pending_mu);
        chainPendingAddLocked(b);
        pthread_mutex_unlock(&backpatch_chain_pending_mu);
        char tick = 1; ssize_t wr = write(backpatch_dispose_pipe[1], &tick, 1); (void) wr;
        serverLog(LL_NOTICE,
            "CHAIN: sess=%lld pipelined forward complete -> BACKPATCH_DONE "
            "(MGN_RECP_DURABLE deferred)", b->src_mig_id);
    }
    /* else: frc != C_OK even after re-form → leave b un-finalized (fail loud). */
    zfree(job);
    return NULL;
}

/* Spawn the pipelined forwarder exactly once for batch `b` (CAS guard). Called
 * from DONE-SLOTS-INIT when rdma-chain-pipeline is on and a chain is configured. */
static void rdmaSpawnPipelineForward(backpatchBatch *b) {
    if (!server.rdma_chain_pipeline || b->snapshot_ready == NULL ||
        b->landing_va == NULL) return;
    int expected = 0;
    if (!atomic_compare_exchange_strong_explicit(
            &b->pipeline_spawn_initiated, &expected, 1,
            memory_order_acq_rel, memory_order_relaxed)) return;
    chainPipelineJob *job = zmalloc(sizeof(*job));
    job->batch = b;
    pthread_t tid;
    if (pthread_create(&tid, NULL, chainPipelineForwardWorker, job) != 0) {
        serverLog(LL_WARNING, "CHAIN: pthread_create(chainPipelineForwardWorker) failed");
        zfree(job);
        atomic_store_explicit(&b->pipeline_spawn_initiated, 0, memory_order_release);
        /* The chain-forward consumer was counted at init but the forwarder won't
         * run → release its hold so the ring slot isn't pinned forever. */
        if (b->landing_fwd_counted) {
            chainFwdGateOpen(b);
            landingConsumerDone(b);
        }
        return;
    }
    pthread_detach(tid);
    serverLog(LL_NOTICE, "CHAIN: sess=%lld spawned pipelined forwarder", b->src_mig_id);
}

/* AqRaft: build a chainForwardJob for batch `b` and spawn chainForwardWorker
 * to do (Fenwick rebuild + chain-forward + finalize) off-main. Safe to call
 * from either the main thread or a backpatch pool worker — chainForwardWorker
 * is detached, takes ownership of the job, and internally hands the batch
 * off to chainPendingTick (chain-ack arrival) or backpatchFinalize (no-chain
 * / failed paths). Caller MUST hold the CAS on b->chain_spawn_initiated so
 * we spawn exactly once across the pool-worker (last-snapshot) and
 * mergeBackpatchTick (last-merge) racing paths. */
/* Queue b for chainPendingTick (thread-safe; wakes main via the dispose pipe,
 * which arms the tick timer). Used by paths that have no chain ack to wait for,
 * so --rdma-indx-upd-after-merge still holds RECP_DURABLE until the merge is done. */
static void chainPendingEnqueue(backpatchBatch *b) {
    pthread_mutex_lock(&backpatch_chain_pending_mu);
    chainPendingAddLocked(b);
    pthread_mutex_unlock(&backpatch_chain_pending_mu);
    char tick = 1;
    ssize_t wr = write(backpatch_dispose_pipe[1], &tick, 1);
    (void) wr;
}

static void spawnChainForwardWorker(backpatchBatch *b) {
    /* Every slot of this batch has landed and been applied: the next queued
     * donor may start its transfer (see the transfer gate). */
    xferGateRelease();
    int chain_configured = (server.rdma_chain_followers != NULL &&
                            sdslen(server.rdma_chain_followers) > 0);
    long long ack_count = chain_configured
        ? rdmaLeaderChainAckCount(b->chain_sess) : -1;
    int chain_ready = (chain_configured && ack_count >= 0 &&
                       b->covered_slots != NULL &&
                       b->covered_slot_count > 0 &&
                       b->landing_va != NULL);

    chainForwardJob *job = zcalloc(sizeof(*job));
    job->batch = b;
    job->chain_configured = chain_ready;
    if (chain_ready) {
        b->chain_baseline_ack_count = ack_count;
        int n = b->covered_slot_count;
        job->slots_copy = zmalloc((size_t) n * sizeof(int));
        pthread_mutex_lock(&b->covered_mu);
        memcpy(job->slots_copy, b->covered_slots,
               (size_t) n * sizeof(int));
        pthread_mutex_unlock(&b->covered_mu);
        job->n_slots = n;
    }

    pthread_t tid;
    if (pthread_create(&tid, NULL, chainForwardWorker, job) != 0) {
        serverLog(LL_WARNING,
            "CHAIN: pthread_create(chainForwardWorker) failed for "
            "sess=%lld - falling back to inline finalize",
            b->src_mig_id);
        if (job->slots_copy) zfree(job->slots_copy);
        zfree(job);
        b->chain_acked = 1;
        if (server.rdma_indx_upd_after_merge &&
            !atomic_load_explicit(&b->merge_done, memory_order_acquire))
            chainPendingEnqueue(b);   /* RECP_DURABLE after the merge (tick) */
        else
            backpatchFinalize(b);
    } else {
        pthread_detach(tid);
    }
}

/* Chain repair, leader side (see "Chain recipes" in cluster_rdma_chain.c). One
 * detached thread per repair: the probes and the hand-off are blocking TCP, and
 * a leader-as-source repair is a full RDMA forward. */
static void *chainRepairWorker(void *arg) {
    backpatchBatch *b = arg;
    char errbuf[256] = {0};
    pthread_mutex_lock(&b->covered_mu);
    int n = b->covered_slot_count;
    int *slots = (n > 0 && b->covered_slots != NULL) ? zmalloc((size_t) n * sizeof(int)) : NULL;
    if (slots != NULL) memcpy(slots, b->covered_slots, (size_t) n * sizeof(int));
    pthread_mutex_unlock(&b->covered_mu);

    int need_data = 0;
    int rc = (slots != NULL)
        ? rdmaLeaderChainRepair(b->chain_sess, slots, n, &need_data, errbuf, sizeof(errbuf))
        : C_ERR;
    if (rc == C_OK && need_data) {
        /* No follower holds the batch: the leader is the source again. Its
         * landing blocks are readable before its own merge starts or after it
         * finished, never during; by now the merge has started, so wait for it. */
        long long t0 = mstime();
        while (!atomic_load_explicit(&b->merge_done, memory_order_acquire) &&
               mstime() - t0 < 60000) usleep(5000);
        if (!atomic_load_explicit(&b->merge_done, memory_order_acquire)) {
            rc = C_ERR;
            snprintf(errbuf, sizeof(errbuf), "leader merge not finished after 60 s");
        } else if (b->landing_va == NULL || b->landing_pool_buf == NULL) {
            rc = C_ERR;
            snprintf(errbuf, sizeof(errbuf), "leader no longer has the landing blocks");
        } else {
            rc = rdmaLeaderChainForwardPerSlot(b->chain_sess, slots, n, b->landing_va,
                                               b->landing_pool_buf, errbuf, sizeof(errbuf));
        }
    }
    if (rc == C_OK) {
        serverLog(LL_NOTICE, "CHAIN repair: sess=%lld repair #%d issued (%s)", b->src_mig_id,
                  b->repair_count, need_data ? "leader re-sent the blocks" : "recipe to a holder");
        chainViewPublish(b->chain_sess, b->sess_lo, b->sess_hi, "repair");
    } else
        serverLog(LL_WARNING, "CHAIN repair: sess=%lld repair #%d could not be issued (%s) — "
                  "will retry; MGN_RECP_DURABLE stays unlogged until a real majority holds "
                  "the batch", b->src_mig_id, b->repair_count,
                  errbuf[0] ? errbuf : "no slots");
    if (slots) zfree(slots);
    atomic_store_explicit(&b->repair_running, 0, memory_order_release);
    return NULL;
}

/* Whether this node is its shard group's Raft leader: -1 unknown (no RedisRaft),
 * 0 no, 1 yes. Set by the redisraft module on every role change (weak symbol).
 * A node that was the recipient leader and has been deposed must stop driving
 * the migration: no chain repairs, no closing of sessions, and it must tell the
 * donor so (BACKPATCH-STATUS) instead of answering "running" for a minute. */
static _Atomic int g_raft_is_leader = -1;
void rdmaRaftLeaderState(int is_leader) {
    atomic_store(&g_raft_is_leader, is_leader ? 1 : 0);
}
static int rdmaNotRaftLeader(void) { return atomic_load(&g_raft_is_leader) == 0; }

/* Followers that must hold a batch, besides the leader, for a majority of the
 * shard group. The group is the leader plus the CONFIGURED followers
 * (rdma-chain-followers), not the followers still alive in the chain: dropping a
 * dead follower must not lower the bar. floor(N/2) for a group of N. */
static int chainFollowersForMajority(void) {
    int n_followers = 0;
    if (server.rdma_chain_followers != NULL) {
        const char *p = server.rdma_chain_followers;
        while (*p) {
            while (*p == ' ') p++;
            if (*p == '\0') break;
            n_followers++;
            while (*p && *p != ' ') p++;
        }
    }
    return (n_followers + 1) / 2;
}

/* Main thread: poll the per-batch chain-ack state. For each pending batch:
 *   - if the real CHAIN-ACK arrived (ack_count > baseline) → fire MGN_RECP_DURABLE
 *     and proceed with dispose.
 * AqRaft #4: there is NO deadline fallback. A committed MGN_RECP_DURABLE must mean a
 * live majority physically holds the bytes, so we wait for the real ack as long
 * as it takes (the follower merge of the ~2.86 GB pool legitimately runs longer
 * than the old 5s window). If the ack never comes, we do NOT fake it — the batch
 * stays pending and the donor's BACKPATCH-STATUS poll fails the migration loudly
 * (correct: never claim durability we don't have). A genuinely dead chain member
 * is handled by the forward-failure re-form path (Part B), not here. */
static int chainPendingTick(struct aeEventLoop *el, long long id, void *clientData) {
    UNUSED(el); UNUSED(id); UNUSED(clientData);
    pthread_mutex_lock(&backpatch_chain_pending_mu);
    if (backpatch_chain_pending == NULL ||
        listLength(backpatch_chain_pending) == 0) {
        pthread_mutex_unlock(&backpatch_chain_pending_mu);
        chain_pending_timer_id = -1;
        return AE_NOMORE;
    }
    /* Move ready batches to a local list under the lock; finalize outside. */
    list *ready = listCreate();
    listIter li;
    listNode *ln;
    listRewind(backpatch_chain_pending, &li);
    while ((ln = listNext(&li)) != NULL) {
        backpatchBatch *b = listNodeValue(ln);
        /* Durable = a majority of the 2f+1 group holds the batch: the leader
         * plus f DISTINCT followers that reported it. */
        int have = rdmaLeaderChainAckedFollowers(b->chain_sess);
        int need = chainFollowersForMajority();
        int acked = (have >= need);
        /* Chain repair: the batch was forwarded, but the followers holding it
         * are short of a majority and no new one has reported for a while (the
         * recipe token was lost, or could not get past a failed follower).
         * Re-issue the recipe off the main thread. This only costs liveness:
         * the gate below still needs real reports. */
        if (!acked && !b->chain_acked && have >= 0 && server.rdma_chain_repair_timeout_ms > 0 &&
            !rdmaNotRaftLeader()) {
            long long now_ms = mstime();
            if (b->repair_progress_ms == 0 || have > b->repair_last_have) {
                b->repair_last_have = have;
                b->repair_progress_ms = now_ms;
            } else if (now_ms - b->repair_progress_ms >= server.rdma_chain_repair_timeout_ms &&
                       atomic_exchange(&b->repair_running, 1) == 0) {
                b->repair_progress_ms = now_ms;
                b->repair_count++;
                serverLog(LL_WARNING,
                    "CHAIN: sess=%lld held by the leader + %d followers (need %d), no new "
                    "follower for %d ms — repairing the chain (repair #%d)",
                    b->src_mig_id, have, need, server.rdma_chain_repair_timeout_ms,
                    b->repair_count);
                pthread_t rtid;
                if (pthread_create(&rtid, NULL, chainRepairWorker, b) == 0) pthread_detach(rtid);
                else atomic_store(&b->repair_running, 0);
            }
        }
        /* EXPERIMENT (paper naive baseline): if rdma-naive-durability is set,
         * fire MGN_RECP_DURABLE on the 5s deadline even WITHOUT a real ack — the
         * pre-Part-A "faked durability" behaviour. Off by default (honest). */
        int naive_fire = 0;
        if (!acked && server.rdma_naive_durability) {
            long long now_ms = mstime();
            if ((now_ms - (long long) b->t_ended * 1000LL) > CHAIN_PENDING_TIMEOUT_MS) {
                serverLog(LL_WARNING,
                    "CHAIN: sess=%lld pending CHAIN-ACK timeout after %dms — firing "
                    "MGN_RECP_DURABLE anyway (NAIVE durability baseline: faked)",
                    b->src_mig_id, CHAIN_PENDING_TIMEOUT_MS);
                naive_fire = 1;
            }
        }
        /* AqRaft #4: NEVER fire MGN_RECP_DURABLE on a deadline. A committed
         * RECP_DURABLE MUST mean a live majority physically holds the bytes, so we
         * wait for the real CHAIN-ACK as long as it takes. The ack DOES arrive
         * — the follower merge of the ~2.86 GB pool simply runs longer than the
         * old 5s window, which faked durability on every session (observed:
         * clean baseline fired "anyway" 3/3 while CHAIN-ACK count still climbed
         * afterwards). A genuinely dead chain member is handled by the
         * forward-failure re-form path, not by faking an ack here. */
        /* A batch queued without a chain (no chain configured / not ready)
         * arrives with chain_acked already set. */
        if (b->chain_acked) acked = 1;
        if (acked || naive_fire) {
            if (acked && !b->chain_acked) serverLog(LL_NOTICE,
                "CHAIN: sess=%lld held by the leader + %d followers (need %d) — "
                "real live-majority durability",
                b->src_mig_id, have, need);
            b->chain_acked = 1;
            /* A majority holds the batch: MGN_RECP_DURABLE is logged now, whether
             * or not the leader's own merge has finished (the donor is told
             * "done" only after both, see backpatchBatchDoneGate).
             * --rdma-indx-upd-after-merge (default off) restores the earlier
             * protocol: the entry also waits for merge_done, and the batch stays
             * here until the first tick after it. */
            if (server.rdma_indx_upd_after_merge &&
                !atomic_load_explicit(&b->merge_done, memory_order_acquire)) {
                if (!b->indx_wait_logged) {
                    b->indx_wait_logged = 1;
                    serverLog(LL_NOTICE,
                        "CHAIN: sess=%lld acked — MGN_RECP_DURABLE waits for the leader merge "
                        "to finish", b->src_mig_id);
                }
                continue;
            }
            if (atomic_load_explicit(&b->repair_running, memory_order_acquire))
                continue;   /* a repair thread still uses the batch; next tick */
            listAddNodeTail(ready, b);
            listDelNode(backpatch_chain_pending, ln);
        }
    }
    int remaining = (int) listLength(backpatch_chain_pending);
    pthread_mutex_unlock(&backpatch_chain_pending_mu);

    /* AqRaft Patch 16(D): finalize off main. backpatchFinalize does a
     * zfree of the 2.86 GB donor_snapshot_pool which involves kernel
     * page-table teardown (tens of ms) plus rdmaMgnLogAsync calls. With
     * many batches ready in one tick, doing this inline can add up to a
     * noticeable main-thread stall. Spawn a tiny detached thread per
     * batch instead — main thread returns to the event loop immediately. */
    listRewind(ready, &li);
    while ((ln = listNext(&li)) != NULL) {
        backpatchBatch *b = (backpatchBatch *) listNodeValue(ln);
        pthread_t tid;
        if (pthread_create(&tid, NULL, backpatchFinalizeWorker, b) != 0) {
            /* Thread spawn failed: put the batch back and try again next tick
             * (the finalize waits for a Raft commit, so it cannot run here). */
            pthread_mutex_lock(&backpatch_chain_pending_mu);
            chainPendingAddLocked(b);
            pthread_mutex_unlock(&backpatch_chain_pending_mu);
            remaining++;
        } else {
            pthread_detach(tid);
        }
    }
    listRelease(ready);

    if (remaining == 0) {
        chain_pending_timer_id = -1;
        return AE_NOMORE;
    }
    return CHAIN_PENDING_TICK_MS;
}

static void armChainPendingTimer(void) {
    if (chain_pending_timer_id != -1) return;
    chain_pending_timer_id = aeCreateTimeEvent(server.el,
        CHAIN_PENDING_TICK_MS, chainPendingTick, NULL, NULL);
}
static void armMergeTimer(void) {
    if (backpatch_merge_timer_id != -1) return;
    pthread_mutex_lock(&backpatch_merge_mu);
    int empty = (backpatch_merge_queue == NULL || listLength(backpatch_merge_queue) == 0);
    pthread_mutex_unlock(&backpatch_merge_mu);
    if (empty) return;
    backpatch_merge_timer_id = aeCreateTimeEvent(server.el,
        MERGE_TICK_DELAY_MS, mergeBackpatchTick, NULL, NULL);
}

/* Main thread: drain the head merge work item up to MERGE_KEYS_PER_TICK
 * keys per tick. For each shadow entry, move the kvobj into the live slot
 * dict if absent (shadow wins); otherwise leave it in the shadow to be
 * freed at dictRelease (live wins — a client write landed during the
 * window). When the head item is exhausted, free its shadow, mark the slot
 * applied on the batch counter, and drop the item from the queue. */
static int mergeBackpatchTickOne(struct aeEventLoop *el, long long id, void *clientData) {
    UNUSED(el); UNUSED(id); UNUSED(clientData);

    /* AqRaft Patch 24: timing probe to measure how long each main-thread
     * tick takes. YCSB connection pool exhaustion correlates with finalize
     * — this tells us if individual ticks are blocking >10s (YCSB timeout)
     * or if cumulative tick churn is the cause. */
    long long t_enter = ustime();

    /* AqRaft Patch 26 probe: cumulative per-second accounting. Logs how many
     * ticks ran and how many microseconds of main-thread time they consumed
     * each wall-clock second, so we can confirm whether mergeBackpatchTick is
     * the consumer starving raft apply during the migration-window stall. */
    static long long mbt_window_start_us = 0;
    static long long mbt_accum_us = 0;
    static long long mbt_calls = 0;
    if (mbt_window_start_us == 0) mbt_window_start_us = t_enter;
    if (t_enter - mbt_window_start_us >= 1000000) {
        serverLog(LL_NOTICE,
            "mergeBackpatchTick 1s window: calls=%lld main_thread_us=%lld (%.1f%% of 1s)",
            mbt_calls, mbt_accum_us, (double) mbt_accum_us / 10000.0);
        mbt_window_start_us = t_enter;
        mbt_accum_us = 0;
        mbt_calls = 0;
    }
    mbt_calls++;

    pthread_mutex_lock(&backpatch_merge_mu);
    if (backpatch_merge_queue == NULL || listLength(backpatch_merge_queue) == 0) {
        pthread_mutex_unlock(&backpatch_merge_mu);
        backpatch_merge_timer_id = -1;
        return AE_NOMORE;
    }
    int queue_depth = (int) listLength(backpatch_merge_queue);
    listNode *ln = listFirst(backpatch_merge_queue);
    backpatchMergeWork *w = listNodeValue(ln);
    pthread_mutex_unlock(&backpatch_merge_mu);

    /* Lazy iterator init on the first tick that touches this work item. */
    if (w->iter == NULL && w->shadow != NULL) {
        w->iter = dictGetSafeIterator(w->shadow);
    }

    int budget = server.rdma_merge_keys_per_tick > 0 ? server.rdma_merge_keys_per_tick : MERGE_KEYS_PER_TICK;
    if (w->iter != NULL) {
        dictEntry *de;
        while (budget > 0 && (de = dictNext(w->iter)) != NULL) {
            /* dbDictType is no_value=1 so the entry IS the kvobj; pull the
             * lookup sds via kvobjGetKey (used everywhere else: evict.c,
             * cluster.c, keymeta.c). */
            kvobj *src = (kvobj *) dictGetKV(de);
            sds    k   = kvobjGetKey(src);

            /* AqRaft adopt-in-place: index the pool-resident migrated kvobj
             * DIRECTLY into the live keyspace (no per-key memcpy into a fresh
             * managed block). The landing pool is kept registered and retired as
             * permanent live storage, so the keyspace references it directly.
             * Runs on the main thread, throttled by MERGE_KEYS_PER_TICK. */
            if (rdmaMergeSkipKey(w->db, w->slot, k)) {
                /* DON'T-CLOBBER: a post-FLIP client write already populated this
                 * key. Skip WITHOUT building a copy — checking existence first
                 * avoids creating a managed kvobj we'd then have to free (the
                 * direct free path crashed on the recipient). Single-threaded
                 * merge, so find-then-insert is race-free. */
                w->skipped_existing++;
            } else {
                /* AqRaft adopt-in-place: `src` is already a valid r_allocator
                 * kvobj (header+key+value) living in the registered-existing
                 * landing block. Index it DIRECTLY — no per-key memcpy. Safe
                 * because: (a) migrationShadowDictType.keyDestructor==NULL, so
                 * dictRelease(shadow) below won't free src; (b) the landing
                 * block is NOT unregistered (kept as live storage) and the pool
                 * is retired (not recycled/madvised), so these pages stay valid;
                 * (c) is_registered_existing blocks orphan-on-free, so a later
                 * delete/overwrite of this key won't corrupt the allocator. */
                dictEntry *ex = NULL;
                kvstoreDictAddRaw(w->db->keys, w->slot, src, &ex);
                w->moved++;
            }
            budget--;
        }

        if (de == NULL) {
            /* Shadow exhausted. */
            dictReleaseIterator(w->iter);
            w->iter = NULL;
            dictRelease(w->shadow);
            w->shadow = NULL;
        }
    }

    if (w->shadow == NULL) {
        /* This slot is fully applied. Update the batch as the worker used
         * to do, then drop the work item. If this was the last slot of
         * the batch, transition to BACKPATCH_DONE and dispose. */
        backpatchBatch *b = w->batch;
        /* Local inventory (apply-then-mark): this slot's shadow is fully
         * drained into the live keyspace on THIS node. Leader items carry the
         * batch (sess = src_mig_id); follower items have batch==NULL, so the
         * session is resolved from the received bit. */
        if (b != NULL) rdmaInvMarkMerged(b->src_mig_id, w->slot);
        else           rdmaInvMarkMergedBySlot(w->slot);
        rdmaTombstoneSlotMerged(w->slot);
        /* AqRaft Patch 29: recipient FOLLOWERS enqueue merge work with
         * batch == NULL (rdmaFollowerEnqueueSlotMerge). They reuse this same
         * main-thread shadow->live drain, but must NOT run the leader-only
         * batch accounting / BACKPATCH_DONE transition / chainForwardWorker
         * spawn below — the follower forwards downstream via the separate
         * g_chain_worker (CHAIN-FORWARDED) path, not via chainForwardWorker.
         * The dequeue + zfree(w) + timer logic after this block stays
         * unconditional so the follower's work item is still freed. */
        if (b != NULL) {
        /* AqRaft adopt-in-place: do NOT unregister the landing block — it now
         * holds the LIVE keyspace kvobjs (indexed in-place, not copied out).
         * Unlinking it (and retiring the pool) would orphan live data. The block
         * stays in the slot list as permanent (orphan-on-free) storage. */
        atomic_fetch_add_explicit(&b->idx, 1, memory_order_release);
        atomic_fetch_add_explicit(&b->applied, w->moved, memory_order_relaxed);
        atomic_fetch_add_explicit(&b->clobber_skipped,
                                  (long long) w->skipped_existing,
                                  memory_order_relaxed);
        int prev = atomic_fetch_sub_explicit(&b->remaining, 1, memory_order_acq_rel);
        if (prev == 1) {
            /* AqRaft 3-flag DONE: this is condition (2) — leader merge done.
             * We do NOT flip b->state to BACKPATCH_DONE here anymore: the
             * BACKPATCH-STATUS handler reports "done" only when all three
             * flags (merge_done, chain_acked, indx_applied) are set, so the
             * donor's poll correctly waits until chain has replicated to
             * majority AND MGN_RECP_DURABLE has committed. */
            atomic_store_explicit(&b->merge_done, 1, memory_order_release);
            /* chunked batches carry no eager slot list (b->slots == NULL): the slots that
             * arrived are in covered_slots, as for MGN_RECP_DURABLE */
            rdmaLogIndexUpdateDone("leader", b->src_mig_id,
                                   b->slots ? b->slots : b->covered_slots, b->n_slots);
            /* Local inventory: session merge FULLY applied on this node —
             * the local "mgn executed" watermark advances (no Raft involved). */
            rdmaInvMarkExecuted(b->src_mig_id);
            if (server.rdma_merge_background) {
                long long first = atomic_load_explicit(&g_bgm_first_us, memory_order_relaxed);
                serverLog(LL_NOTICE,
                    "AqRaft bg-merge: session mig_id=%lld merge_done — cumulative "
                    "worker_cpu=%lldms moved=%lld skipped=%lld wall_since_first=%lldms",
                    b->src_mig_id,
                    atomic_load_explicit(&g_bgm_cpu_us, memory_order_relaxed) / 1000,
                    atomic_load_explicit(&g_bgm_moved, memory_order_relaxed),
                    atomic_load_explicit(&g_bgm_skipped, memory_order_relaxed),
                    first ? (ustime() - first) / 1000 : 0);
            }
            /* AqRaft zero-copy chain forward: the merge has copied this session's
             * keys OUT of the landing pool, so the MERGE consumer is done with it.
             * Drop its refcount; the ring slot is returned to g_lp_free only once
             * the chain FORWARD consumer (which RDMA-reads the same pages) is also
             * done — see landingConsumerDone. Always-on (not xsession-gated). */
            landingConsumerDone(b);
            /* xsession merge-serialization gate: this active session is done
             * merging — hand the merge token to the next PENDING session (in
             * arrival order) and release its buffered work items onto the queue,
             * so exactly one session is ever in the shadow/merge pipeline. Done
             * under backpatch_work_mu, SEQUENTIAL to (not nested with) g_lp_mu. */
            if (server.rdma_chain_xsession) {
                pthread_mutex_lock(&backpatch_work_mu);
                if (g_active_merge_batch == b) g_active_merge_batch = NULL;
                if (g_pending_sessions != NULL && listLength(g_pending_sessions) > 0) {
                    listNode *head = listFirst(g_pending_sessions);
                    pendingSession *ps = listNodeValue(head);
                    listDelNode(g_pending_sessions, head);
                    g_active_merge_batch = ps->batch;
                    int n = 0;
                    listIter li; listNode *ln; listRewind(ps->held_items, &li);
                    while ((ln = listNext(&li)) != NULL) {
                        listAddNodeTail(backpatch_work_queue, listNodeValue(ln));
                        n++;
                    }
                    if (n > 0) pthread_cond_broadcast(&backpatch_work_cv);
                    serverLog(LL_NOTICE,
                        "xsession: promote merge session mig_id=%lld (%d held items released)",
                        ps->batch->src_mig_id, n);
                    listRelease(ps->held_items);   /* frees nodes only; items now owned by work queue */
                    zfree(ps);
                }
                pthread_mutex_unlock(&backpatch_work_mu);
            }
            b->t_ended = time(NULL);
            if (atomic_exchange(&b->bp_inprog_released, 1) == 0)
                recipientBackpatchInProgressAdd(-1);   /* restore dict resize on 1->0 (bg-merge); exactly-once */

            /* AqRaft lever #4 fix: the merge has now fully drained — no more
             * mergeBackpatchTick reads of v=src->ptr into the landing pool. It
             * is finally safe to reclaim the landing pool. Do it here (rather
             * than only in backpatchFinalize) because the chain-forward spawn
             * fires on last-snapshot-captured and can run backpatchFinalize
             * BEFORE this point; in that case finalize saw merge_done==0 and
             * skipped the release, leaving it to us. CAS-guarded → exactly once. */
            backpatchReleaseLandingPool(b);

            /* Parallel chain: pool worker may already have spawned
             * chainForwardWorker when it captured the last snapshot
             * (snapshots_captured == n_slots). CAS-fallback here in case
             * it hasn't (e.g. no chain configured ⇒ pool workers don't
             * touch snapshots_captured) so the chain/finalize path still
             * runs exactly once. */
            int expected = 0;
            if (atomic_compare_exchange_strong_explicit(
                    &b->chain_spawn_initiated, &expected, 1,
                    memory_order_acq_rel, memory_order_relaxed)) {
                spawnChainForwardWorker(b);
            }
        }
        } /* end if (b != NULL) */

        pthread_mutex_lock(&backpatch_merge_mu);
        listDelNode(backpatch_merge_queue, ln);
        int more = listLength(backpatch_merge_queue) > 0;
        pthread_mutex_unlock(&backpatch_merge_mu);
        zfree(w);

        if (!more) {
            backpatch_merge_timer_id = -1;
            long long t_exit = ustime();
            long long us = t_exit - t_enter;
            mbt_accum_us += us;
            if (us > 50000) {
                serverLog(LL_WARNING,
                    "mergeBackpatchTick LAST: took %lld us (queue_depth=%d) — main-thread blocked",
                    us, queue_depth);
            }
            return AE_NOMORE;
        }
    }

    long long t_exit = ustime();
    long long us = t_exit - t_enter;
    mbt_accum_us += us;
    if (us > 50000) {
        serverLog(LL_WARNING,
            "mergeBackpatchTick: took %lld us (queue_depth=%d) — main-thread blocked",
            us, queue_depth);
    }
    return MERGE_TICK_DELAY_MS;
}

/* One timer tick. mergeBackpatchTickOne handles at most one work item (one
 * slot), so a round of 455 slots took 455 ticks, ~0.47 s of wall time for
 * ~0.5 ms of work (with the background merge the item is already merged and
 * only the bookkeeping is left), and MGN_RECP_DURABLE -- hence the donor's
 * TXN_DONE -- waited for all of it: 8 of the 20 s of a 3 -> 6 scale-out
 * (2026-10-03). Keep taking items for up to MERGE_TICK_BUDGET_US per tick. */
#define MERGE_TICK_BUDGET_US 250
static int mergeBackpatchTick(struct aeEventLoop *el, long long id, void *clientData) {
    long long t0 = ustime();
    int rc;
    do {
        rc = mergeBackpatchTickOne(el, id, clientData);
    } while (rc != AE_NOMORE && ustime() - t0 < MERGE_TICK_BUDGET_US);
    return rc;
}

/* AqRaft --rdma-merge-background: drain a worker-built SHADOW dict directly into
 * the live keyspace ON THE POOL WORKER THREAD, under the cluster-independent
 * per-slot rwlock (real under redisraft, where clusterSlot* no-op). Mirrors
 * mergeBackpatchTick's adopt-in-place don't-clobber logic, plus the presize +
 * pause-rehash discipline from rdmaBackpatchSlotWithStats: with rehashing
 * paused, neither our per-key adds nor a concurrent main-thread rdlock'd lookup
 * (which would otherwise take a _dictRehashStepIfNeeded step) can race on the
 * dict's rehashidx / bucket chain. The slot's active flag must already be set
 * (rdmaDoneSlotsChunkCommand) so main-thread Path-B accessors take the lock.
 * Returns keys moved into live; *out_skipped = don't-clobber skips. Frees shadow. */
static int bgMergeDrainShadowLocked(redisDb *db, int slot, dict *shadow, int *out_skipped) {
    int moved = 0, skipped = 0;
    if (out_skipped) *out_skipped = 0;
    if (shadow == NULL) return 0;

    unsigned long staged = dictSize(shadow);

    /* Presize + pause rehashing ONCE under the write lock. */
    clusterSlotLockWriteNoTopology(slot);
    cluster_slot_lock_held_by_thread++;
    if (staged > 0)
        kvstoreDictExpand(db->keys, slot, (kvstoreDictSize(db->keys, slot) + staged) * 2);
    dict *slot_dict = kvstoreGetDict(db->keys, slot);
    if (slot_dict) { dictPauseRehashing(slot_dict); dictPauseAutoResize(slot_dict); }
    cluster_slot_lock_held_by_thread--;
    clusterSlotUnlockNoTopology(slot);

    dictIterator *it = dictGetSafeIterator(shadow);
    dictEntry *de;
    while ((de = dictNext(it)) != NULL) {
        kvobj *src = (kvobj *) dictGetKV(de);
        sds    k   = kvobjGetKey(src);
        /* Per-key write lock: main event loop is never stalled more than one
         * find+add (~µs). Add into `slot` — the donor classified this key's
         * block into it, matching mergeBackpatchTick's semantics. */
        clusterSlotLockWriteNoTopology(slot);
        cluster_slot_lock_held_by_thread++;
        if (rdmaMergeSkipKey(db, slot, k)) {
            skipped++;                                   /* don't-clobber / tombstone: client write wins */
        } else {
            dictEntry *ex = NULL;
            kvstoreDictAddRaw(db->keys, slot, src, &ex); /* adopt-in-place, no memcpy */
            moved++;
        }
        cluster_slot_lock_held_by_thread--;
        clusterSlotUnlockNoTopology(slot);
    }
    dictReleaseIterator(it);

    clusterSlotLockWriteNoTopology(slot);
    cluster_slot_lock_held_by_thread++;
    if (slot_dict) { dictResumeRehashing(slot_dict); dictResumeAutoResize(slot_dict); }
    cluster_slot_lock_held_by_thread--;
    clusterSlotUnlockNoTopology(slot);

    /* migrationShadowDictType.keyDestructor == NULL → releasing the shadow frees
     * only its dictEntries, not the kvobjs (now owned by the live keyspace). */
    dictRelease(shadow);
    if (out_skipped) *out_skipped = skipped;
    return moved;
}

/* AqRaft chain-pipeline: capture ONE slot's landing-block VAs into b->landing_va
 * and publish b->snapshot_ready so the pipelined chain forwarder can RDMA-read
 * the pristine donor bytes straight out of the landing pool. Must run BEFORE any
 * FillShadow of this slot (which overwrites the block's segment headers with
 * kvobj segments). Idempotent-per-slot via the caller (called exactly once per
 * slot — either in rdmaDoneSlotsChunkCommand at chunk-arrival, or in the pool
 * worker for non-chunked paths). Increments snapshots_captured and, on the last
 * slot, spawns the (bulk/fallback) chain forwarder. Safe on the main thread: the
 * landing blocks are registered + stable once DONE-SLOTS-CHUNK has landed and no
 * worker has touched the slot yet. */
static void captureSlotSnapshot(backpatchBatch *b, int slot) {
    if (b->landing_va != NULL) {
        int base = b->slot_pos_base[slot];
        int nb   = b->slot_pos_nb[slot];
        if (base >= 0 && nb > 0) {
            /* In a RECOVERY re-ship (S2 donor-leader roll-forward), a crashed
             * donor's partially-landed blocks for this slot are still registered
             * here, so the total landing-block count can exceed nb. The list is
             * oldest->newest, so the resume's FRESH blocks are at the tail: take
             * the newest nb (skip the stale leading blocks). For a normal
             * migration got==nb and this is identical to the old behaviour. */
            int got = r_allocator_get_landing_blocks_for_slot(slot, NULL, 0);
            int cap = (got > nb) ? got : nb;
            void **blks = zmalloc((size_t) cap * sizeof(void *));
            int fetched = r_allocator_get_landing_blocks_for_slot(slot, blks, cap);
            /* Keep ONLY blocks that lie inside THIS batch's own landing pool (the
             * range the chain-forward twin MR covers). A crashed donor's stale
             * blocks for this slot live in a DIFFERENT pool; capturing one makes
             * the forward RDMA-write from an address outside the twin MR ->
             * IBV_WC_LOC_PROT_ERR (range). Compact in place (order preserved:
             * oldest->newest), then take the newest nb of the in-pool blocks.
             * For a normal migration all fetched blocks are in-pool == no-op. */
            char *pbase = NULL; size_t pbytes = 0;
            for (int z = 0; z < N_LANDING_POOLS; z++) {
                if (g_lp_buf[z] == b->landing_pool_buf) {
                    pbase = (char *) g_lp_pool[z]; pbytes = g_lp_bytes[z]; break;
                }
            }
            int ni = 0;
            for (int q = 0; q < fetched; q++) {
                if (pbase == NULL ||
                    ((char *) blks[q] >= pbase &&
                     (char *) blks[q] + RDMAMIG_BLOCK_SIZE_BYTES <= pbase + pbytes))
                    blks[ni++] = blks[q];
            }
            int off = (ni > nb) ? (ni - nb) : 0;   /* newest nb in-pool blocks */
            int lim = (ni - off < nb) ? (ni - off) : nb;
            /* The chain forward RDMA-reads these blocks straight from landing
             * memory as soon as they are marked ready. Wait for them to settle
             * first, as the local merge does (FillShadow): a block forwarded
             * half-landed reached the followers torn, they skipped its entries as
             * invalid, and their keyspace lacked keys the leader had (S9). */
            if (server.rdma_landing_barrier && !capture_no_barrier && lim > 0 &&
                rdmaLandingSettle(blks + off, lim) >= 200)
                serverLog(LL_WARNING,
                    "CHAIN capture: slot=%d landing did not stabilize within barrier (forwarding anyway)",
                    slot);
            if (ni != fetched)
                serverLog(LL_WARNING,
                    "CHAIN capture: slot=%d sess=%lld pool-filter fetched=%d "
                    "in_pool=%d (skipped %d cross-pool stale block(s))",
                    slot, b->src_mig_id, fetched, ni, fetched - ni);
            for (int m = 0; m < lim; m++) {
                b->landing_va[base + m] = blks[off + m];
                if (b->snapshot_ready != NULL)
                    atomic_store_explicit(&b->snapshot_ready[base + m], 1,
                                          memory_order_release);
            }
            if (ni != nb) {
                serverLog(LL_WARNING,
                    "CHAIN capture: slot=%d block count drift in_pool=%d expected=%d "
                    "(sess=%lld) — using newest %d", slot, ni, nb,
                    b->src_mig_id, lim);
                void *fill = (lim > 0) ? blks[off + lim - 1] : NULL;
                for (int m = lim; m < nb; m++) {
                    b->landing_va[base + m] = fill;
                    if (b->snapshot_ready != NULL)
                        atomic_store_explicit(&b->snapshot_ready[base + m], 1,
                                              memory_order_release);
                }
            }
            zfree(blks);
        }
        int captured = atomic_fetch_add_explicit(
            &b->snapshots_captured, 1, memory_order_acq_rel) + 1;
        if (captured == b->n_slots) {
            int expected = 0;
            if (atomic_compare_exchange_strong_explicit(
                    &b->chain_spawn_initiated, &expected, 1,
                    memory_order_acq_rel, memory_order_relaxed)) {
                spawnChainForwardWorker(b);
            }
        }
    }
}

static void *backpatchPoolWorkerMain(void *arg) {
    long worker_idx = (long) arg;
    while (1) {
        pthread_mutex_lock(&backpatch_work_mu);
        while (listLength(backpatch_work_queue) == 0 &&
               !atomic_load_explicit(&backpatch_thread_shutdown, memory_order_acquire)) {
            pthread_cond_wait(&backpatch_work_cv, &backpatch_work_mu);
        }
        if (atomic_load_explicit(&backpatch_thread_shutdown, memory_order_acquire) &&
            listLength(backpatch_work_queue) == 0) {
            pthread_mutex_unlock(&backpatch_work_mu);
            break;
        }
        listNode *ln = listFirst(backpatch_work_queue);
        backpatchSlotWork *w = listNodeValue(ln);
        listDelNode(backpatch_work_queue, ln);
        pthread_mutex_unlock(&backpatch_work_mu);

        /* AqRaft chain∥merge decouple: a re-enqueued (promoted) item already had
         * its landing VA captured — skip straight to FillShadow+merge. */
        if (w->captured) goto do_fillshadow;

        /* Per-chunk BACKPATCH-start timestamp: the first slot of each chunk to be
         * picked up logs once (atomic bitmask, seq < 64). */
        if (w->chunk_seq >= 0 && w->chunk_seq < 64) {
            uint64_t cbit = 1ULL << (unsigned) w->chunk_seq;
            uint64_t cprev = atomic_fetch_or_explicit(&w->batch->bp_chunk_logged, cbit,
                                                      memory_order_relaxed);
            if (!(cprev & cbit))
                serverLog(LL_NOTICE, "PERCHUNK BACKPATCH sess=%lld seq=%d start",
                          w->batch->src_mig_id, w->chunk_seq);
        }

        /* Pass-through chain snapshot: before the shadow-merge corrupts
         * r_allocator's block[0] for this slot, capture the raw block VAs +
         * publish snapshot_ready. For the chunked path this ALREADY ran on the
         * main thread at chunk-arrival (rdmaDoneSlotsChunkCommand set
         * w->captured=1 and we jumped past this via the goto). This call remains
         * for the non-chunked / legacy paths that don't pre-capture. */
        captureSlotSnapshot(w->batch, w->slot);

        /* AqRaft chain∥merge decouple: capture is done (the chain forwarder can
         * read this slot now). Gate FillShadow+merge by the serialization — only
         * the ACTIVE merge session may proceed; a PENDING session's item is
         * buffered in held_items (still captured=1) and re-enqueued at promotion,
         * where the second pass jumps straight to FillShadow. */
        w->captured = 1;
        if (server.rdma_chain_xsession) {
            pthread_mutex_lock(&backpatch_work_mu);
            if (w->batch != g_active_merge_batch) {
                pendingSession *ps = NULL;
                listIter li2; listNode *ln2; listRewind(g_pending_sessions, &li2);
                while ((ln2 = listNext(&li2)) != NULL) {
                    pendingSession *p = listNodeValue(ln2);
                    if (p->batch == w->batch) { ps = p; break; }
                }
                if (ps != NULL) {
                    listAddNodeTail(ps->held_items, w);   /* FillShadow deferred */
                    pthread_mutex_unlock(&backpatch_work_mu);
                    continue;                              /* w now owned by held_items */
                }
                /* neither active nor pending (shouldn't happen) → FillShadow now */
            }
            pthread_mutex_unlock(&backpatch_work_mu);
        }

    do_fillshadow:;
        /* AqRaft forward gate: don't rewrite/adopt landing blocks the chain
         * forward may still RDMA-read. Park until chainFwdGateOpen re-enqueues. */
        if (w->batch->landing_fwd_counted) {
            pthread_mutex_lock(&backpatch_work_mu);
            if (!w->batch->fwd_final &&
                !(w->batch->fwd_slot_ok != NULL && w->slot >= 0 && w->slot < CLUSTER_SLOTS &&
                  w->batch->fwd_slot_ok[w->slot])) {
                if (w->batch->fwd_held == NULL) w->batch->fwd_held = listCreate();
                listAddNodeTail(w->batch->fwd_held, w);
                pthread_mutex_unlock(&backpatch_work_mu);
                continue;                              /* w now owned by fwd_held */
            }
            pthread_mutex_unlock(&backpatch_work_mu);
        }
        /* Double-buffer backpatch (option 3): the worker fills a SHADOW
         * dict for this slot (no live keyspace access, no locks). When the
         * shadow is full, hand it off to the main thread via the merge
         * queue + dispose pipe. The merge tick (mergeBackpatchTick) is the
         * one that updates batch->idx/applied/remaining and signals DONE,
         * because the slot isn't truly "applied" until live has the data. */
        int total = 0, skipped = 0;
        char *wpool = NULL; size_t wbytes = 0;
        int wfilter = batchPoolRange(w->batch, &wpool, &wbytes);
        dict *shadow = rdmaBackpatchSlotFillShadow(w->db, w->slot, &total, &skipped,
                                                   wfilter ? wpool : NULL, wbytes);
        if (skipped > 0) {
            serverLog(LL_WARNING,
                "RDMA backpatch-shadow: slot=%d skipped %d staged entries "
                "(donor block misclassification)", w->slot, skipped);
        }
        UNUSED(worker_idx);

        /* zcalloc, not zmalloc: skipped_existing is left unset by the field
         * assignments below but read+accumulated into batch->clobber_skipped
         * in mergeBackpatchTick. zmalloc leaked uninitialized stack garbage
         * into that counter (the 7e10 / negative clobber_skipped values in
         * the recipient DONE logs). The follower path already uses zcalloc. */
        backpatchMergeWork *mw = zcalloc(sizeof(*mw));
        mw->batch  = w->batch;
        mw->db     = w->db;
        mw->slot   = w->slot;
        mw->shadow = shadow;       /* may be NULL → merge tick treats as 0-key */
        mw->iter   = NULL;
        mw->total  = total;
        mw->moved  = 0;

        /* AqRaft --rdma-merge-background: drain shadow->live HERE on the worker
         * thread under per-slot locks, rather than handing the shadow to the
         * main-thread mergeBackpatchTick. The tick still runs (batch accounting /
         * BACKPATCH_DONE / chain spawn) but skips the key drain (already_drained).
         * The slot's active flag was set in rdmaDoneSlotsChunkCommand; clear it
         * now that this slot's keys are live and no worker will touch it again. */
        if (server.rdma_merge_background) {
            long long z = 0;
            atomic_compare_exchange_strong_explicit(&g_bgm_first_us, &z, ustime(),
                memory_order_relaxed, memory_order_relaxed);
            long long t0 = ustime();
            int skipped = 0;
            int moved = bgMergeDrainShadowLocked(w->db, w->slot, shadow, &skipped);
            bgMergeSlotSetActive(w->slot, 0);
            perChunkCount(w->batch, w->slot, 0);   /* the slot is merged (indexed) */
            long long us = ustime() - t0;
            atomic_fetch_add_explicit(&g_bgm_cpu_us,  us,      memory_order_relaxed);
            atomic_fetch_add_explicit(&g_bgm_moved,   moved,   memory_order_relaxed);
            atomic_fetch_add_explicit(&g_bgm_skipped, skipped, memory_order_relaxed);
            mw->shadow = NULL;                 /* drained + freed by the helper */
            mw->moved  = moved;
            mw->skipped_existing = skipped;
            mw->already_drained  = 1;
        }

        pthread_mutex_lock(&backpatch_merge_mu);
        if (backpatch_merge_queue == NULL) {
            backpatch_merge_queue = listCreate();
        }
        listAddNodeTail(backpatch_merge_queue, mw);
        pthread_mutex_unlock(&backpatch_merge_mu);

        /* Wake main thread (it arms the merge timer if not running). */
        char tick = 1;
        ssize_t wr = write(backpatch_dispose_pipe[1], &tick, 1);
        (void) wr;
        zfree(w);
    }
    return NULL;
}

/* AqRaft Patch 29: recipient-FOLLOWER per-slot merge enqueue.
 *
 * Converges the follower's chain-apply onto the proven leader design:
 * build the shadow dict OFF-main from the slot's (now r_allocator-registered)
 * blocks, then hand it to the SAME main-thread merge queue the leader uses so
 * the live-keyspace insert happens on the event-loop thread — serialized with
 * raft-apply of client writes by construction (no per-slot lock needed; those
 * locks are no-ops under redisraft anyway).
 *
 * Unlike the leader's backpatchPoolWorkerMain enqueue, the work item carries
 * batch == NULL: the follower has no backpatchBatch and must not trigger the
 * leader-only BACKPATCH_DONE / chainForwardWorker transition in
 * mergeBackpatchTick (guarded there by `if (b != NULL)`). zcalloc zero-inits
 * skipped_existing/moved/iter.
 *
 * Precondition: the slot's landing-pool slice(s) have already been registered
 * via r_allocator_register_existing_block (done in chainApplyWorker), so
 * rdmaBackpatchSlotFillShadow can find them through
 * r_allocator_get_block_buffers_for_slot. Returns the number of staged keys,
 * or 0 if the slot had no blocks. Safe to call from a worker thread OR the
 * main thread (it only appends + writes the wake pipe). */
/* AqRaft: follower merge OFF the main thread (server.rdma_merge_background), the
 * way the leader's pool workers do it: build the shadow and drain it into the
 * live keyspace here, under the per-slot rwlocks (bgMergeDrainShadowLocked, which
 * also honours don't-clobber + tombstones). The slot must already be marked
 * active ON THE MAIN THREAD (rdmaChainForwardedCommand) so main-thread accessors
 * of the slot take the lock; cleared here once the slot is merged. The main-thread
 * mergeBackpatchTick drain made followers spend ~20% of their main thread for
 * ~30 s after a 30M migration, delaying their AppendEntries replies (leader
 * replication round-trip 0.3 -> 1.5 ms, write latency up on the migrated slots).
 * Returns the number of keys staged. Call only from a background thread. */
int rdmaFollowerMergeSlotBackground(redisDb *db, int slot, const char *pool_lo, size_t pool_bytes) {
    int total = 0, skipped_invalid = 0, skipped = 0;
    dict *shadow = rdmaBackpatchSlotFillShadow(db, slot, &total, &skipped_invalid, pool_lo, pool_bytes);
    if (skipped_invalid > 0)
        serverLog(LL_WARNING,
            "RDMA follower-merge: slot=%d skipped %d staged entries "
            "(donor block misclassification)", slot, skipped_invalid);
    long long t0 = ustime();
    int moved = (shadow != NULL) ? bgMergeDrainShadowLocked(db, slot, shadow, &skipped) : 0;
    bgMergeSlotSetActive(slot, 0);
    if (shadow != NULL) rdmaInvMarkMergedBySlot(slot);   /* apply-then-mark */
    if (shadow != NULL) rdmaTombstoneSlotMerged(slot);
    atomic_fetch_add_explicit(&g_bgm_cpu_us, ustime() - t0, memory_order_relaxed);
    atomic_fetch_add_explicit(&g_bgm_moved,   moved,   memory_order_relaxed);
    atomic_fetch_add_explicit(&g_bgm_skipped, skipped, memory_order_relaxed);
    return total;
}

int rdmaFollowerEnqueueSlotMerge(redisDb *db, int slot, const char *pool_lo, size_t pool_bytes) {
    int total = 0, skipped = 0;
    /* pool_lo == NULL: the promotion merge of every held block (MGN-RECOVER on
     * the main thread, inside raft_become_leader). Nothing writes those blocks
     * any more (the old leader is gone, a donor only writes the leader), so the
     * landing barrier is pointless there, and checksumming every held block at
     * least twice kept a new recipient leader's main thread busy for over a
     * second: it missed heartbeats and lost the leadership it had just won. */
    fill_shadow_no_barrier = (pool_lo == NULL);
    dict *shadow = rdmaBackpatchSlotFillShadow(db, slot, &total, &skipped, pool_lo, pool_bytes);
    fill_shadow_no_barrier = 0;
    if (skipped > 0) {
        serverLog(LL_WARNING,
            "RDMA follower-merge: slot=%d skipped %d staged entries "
            "(donor block misclassification)", slot, skipped);
    }
    if (shadow == NULL) return 0;

    backpatchMergeWork *mw = zcalloc(sizeof(*mw));
    mw->batch  = NULL;             /* follower: no batch accounting / no chain-forward */
    mw->db     = db;
    mw->slot   = slot;
    mw->shadow = shadow;
    mw->iter   = NULL;
    mw->total  = total;
    mw->moved  = 0;

    pthread_mutex_lock(&backpatch_merge_mu);
    if (backpatch_merge_queue == NULL) {
        backpatch_merge_queue = listCreate();
    }
    listAddNodeTail(backpatch_merge_queue, mw);
    pthread_mutex_unlock(&backpatch_merge_mu);

    /* Wake the main thread; backpatchDisposePipeHandler arms mergeBackpatchTick. */
    char tick = 1;
    ssize_t wr = write(backpatch_dispose_pipe[1], &tick, 1);
    (void) wr;
    return total;
}

/* Drain the SPSC ring; called by recipientBackpatchThreadMain after sem_wait.
 * For each batch pulled off the ring, fan its slots out to the pool work queue
 * and advance the tail immediately — the last pool worker to finish a slot
 * transitions the batch to DONE and disposes it. */
static void drainBackpatchRing(void) {
    uint64_t tail = atomic_load_explicit(&backpatch_ring_tail, memory_order_relaxed);
    uint64_t head = atomic_load_explicit(&backpatch_ring_head, memory_order_acquire);
    while (tail != head) {
        backpatchBatch *b = backpatch_ring[tail & (BACKPATCH_RING_CAPACITY - 1)];
        atomic_store_explicit(&b->state, BACKPATCH_RUNNING, memory_order_relaxed);
        serverLog(LL_NOTICE,
            "RDMA backpatch-thread: dispatching batch from %.*s mig_id=%lld "
            "n_slots=%d pool=%d",
            CLUSTER_NAMELEN, b->src_node_id, b->src_mig_id, b->n_slots,
            backpatch_pool_size);

        /* Build all items outside the queue lock so we hold the lock only long
         * enough to splice the tail. */
        backpatchSlotWork **items = zmalloc((size_t) b->n_slots * sizeof(*items));
        for (int i = 0; i < b->n_slots; i++) {
            backpatchSlotWork *w = zmalloc(sizeof(*w));
            w->batch = b;
            w->db    = b->db;
            w->slot  = b->slots[i];
            items[i] = w;
        }

        pthread_mutex_lock(&backpatch_work_mu);
        for (int i = 0; i < b->n_slots; i++)
            listAddNodeTail(backpatch_work_queue, items[i]);
        pthread_cond_broadcast(&backpatch_work_cv);
        pthread_mutex_unlock(&backpatch_work_mu);
        zfree(items);

        atomic_store_explicit(&backpatch_ring_tail, tail + 1, memory_order_release);
        tail++;
        head = atomic_load_explicit(&backpatch_ring_head, memory_order_acquire);
    }
}

static void *recipientBackpatchThreadMain(void *arg) {
    UNUSED(arg);
    while (!atomic_load_explicit(&backpatch_thread_shutdown, memory_order_acquire)) {
        sem_wait(&backpatch_wake);
        if (atomic_load_explicit(&backpatch_thread_shutdown, memory_order_acquire))
            break;
        drainBackpatchRing();
    }
    return NULL;
}

/* Main-thread pipe handler: free completed batches. The backpatchBatch records
 * are kept in backpatch_batches_by_key (the BACKPATCH-STATUS handler may still read
 * them); we only ack the pipe tickle here so the backpatch thread can write more.
 * Actual eviction of stale records is via a TTL sweep in clusterCron — kept
 * simple for now: keep last N completed batches indexed by key. */
static void backpatchDisposePipeHandler(aeEventLoop *el, int fd, void *priv, int mask) {
    UNUSED(el); UNUSED(priv); UNUSED(mask);
    char buf[64];
    while (read(fd, buf, sizeof(buf)) > 0) { /* drain */ }
    /* The pipe is shared by two producers:
     *   1. The pool worker after filling a slot's shadow → arms the merge timer.
     *   2. The dispatch tail (last slot of a batch DONE) → batch in dispose_list.
     * Both paths just write a byte; the handler does the cheap thing for each. */
    armMergeTimer();
    rdmaChunkNoticeDrain();   /* chunk notices received over RDMA */
    /* AqRaft Patch 16: chainForwardWorker (off-main) writes the pipe after
     * appending to backpatch_chain_pending. The chain-pending timer is
     * main-thread-only (aeCreateTimeEvent is not thread-safe), so arm it
     * here. Safe to call when there's nothing pending — armChainPendingTimer
     * is a no-op if a timer already exists. */
    armChainPendingTimer();
    /* The completed batches stay in backpatch_batches_by_key until cleanup.
     * For now we don't free here — BACKPATCH-STATUS needs them. */
}

void recipientBackpatchThreadStart(void) {
    if (backpatch_thread_started) return;

    sem_init(&backpatch_wake, 0, 0);

    if (pipe(backpatch_dispose_pipe) != 0) {
        serverLog(LL_WARNING, "recipientBackpatchThreadStart: pipe() failed: %s",
                  strerror(errno));
        return;
    }
    /* Non-blocking on the read end so the handler's drain loop terminates. */
    int flags = fcntl(backpatch_dispose_pipe[0], F_GETFL, 0);
    fcntl(backpatch_dispose_pipe[0], F_SETFL, flags | O_NONBLOCK);
    if (aeCreateFileEvent(server.el, backpatch_dispose_pipe[0], AE_READABLE,
                          backpatchDisposePipeHandler, NULL) == AE_ERR) {
        serverLog(LL_WARNING, "recipientBackpatchThreadStart: aeCreateFileEvent failed");
        close(backpatch_dispose_pipe[0]);
        close(backpatch_dispose_pipe[1]);
        backpatch_dispose_pipe[0] = backpatch_dispose_pipe[1] = -1;
        return;
    }

    backpatch_dispose_list  = listCreate();
    /* sdsHashDictType: sds key (we free it via dictSdsDestructor), opaque
     * value (we don't auto-free it — the dispose path owns the lifetime). */
    backpatch_batches_by_key = dictCreate(&sdsHashDictType);
    backpatch_work_queue     = listCreate();
    g_pending_sessions       = listCreate();   /* xsession merge-serialization gate */

    /* Register-job pipe + list for deferred REGISTER-BLOCK-SLOTS replies. */
    /* No infra init for the REGISTER-BLOCK-SLOTS path — see comment near the
     * registerJob struct: each worker is self-contained. */

    pthread_attr_t attr;
    size_t stacksize;
    pthread_attr_init(&attr);
    pthread_attr_getstacksize(&attr, &stacksize);
    if (!stacksize) stacksize = 1;
    while (stacksize < BACKPATCH_THREAD_STACK_SIZE) stacksize *= 2;
    pthread_attr_setstacksize(&attr, stacksize);

    /* Snapshot the config (clamped to the static array bound) so the rest of
     * this function and Stop see a consistent value. */
    backpatch_pool_size = server.rdma_backpatch_pool_size;
    if (backpatch_pool_size < 1) backpatch_pool_size = 1;
    if (backpatch_pool_size > BACKPATCH_POOL_MAX) backpatch_pool_size = BACKPATCH_POOL_MAX;

    /* Start the pool workers BEFORE the dispatcher so the work queue has
     * consumers before the dispatcher can begin enqueueing. */
    for (long i = 0; i < backpatch_pool_size; i++) {
        int perr = pthread_create(&backpatch_pool_tids[i], &attr,
                                  backpatchPoolWorkerMain, (void *)(long) i);
        if (perr) {
            serverLog(LL_WARNING,
                "recipientBackpatchThreadStart: pool worker %ld pthread_create failed: %s",
                i, strerror(perr));
            /* Tear down whatever pool workers did start. */
            atomic_store_explicit(&backpatch_thread_shutdown, 1, memory_order_release);
            pthread_mutex_lock(&backpatch_work_mu);
            pthread_cond_broadcast(&backpatch_work_cv);
            pthread_mutex_unlock(&backpatch_work_mu);
            for (long j = 0; j < i; j++) pthread_join(backpatch_pool_tids[j], NULL);
            pthread_attr_destroy(&attr);
            return;
        }
    }
    backpatch_pool_started = 1;

    int err = pthread_create(&backpatch_thread_tid, &attr, recipientBackpatchThreadMain, NULL);
    pthread_attr_destroy(&attr);
    if (err) {
        serverLog(LL_WARNING,
                  "recipientBackpatchThreadStart: pthread_create failed: %s",
                  strerror(err));
        /* Pool workers are already running; tear them down so the call site
         * doesn't end up with half-initialized state. */
        atomic_store_explicit(&backpatch_thread_shutdown, 1, memory_order_release);
        pthread_mutex_lock(&backpatch_work_mu);
        pthread_cond_broadcast(&backpatch_work_cv);
        pthread_mutex_unlock(&backpatch_work_mu);
        for (int i = 0; i < backpatch_pool_size; i++)
            pthread_join(backpatch_pool_tids[i], NULL);
        backpatch_pool_started = 0;
        return;
    }
    backpatch_thread_started = 1;
    serverLog(LL_NOTICE,
        "Recipient backpatch dispatcher + %d pool workers started (Phase 4d).",
        backpatch_pool_size);
}

void recipientBackpatchThreadStop(void) {
    if (!backpatch_thread_started) return;
    atomic_store_explicit(&backpatch_thread_shutdown, 1, memory_order_release);

    /* Stop dispatcher first so it stops enqueueing into the pool work queue. */
    sem_post(&backpatch_wake);
    pthread_join(backpatch_thread_tid, NULL);

    /* Now drain-and-exit the pool workers: with no more producer, their loop
     * condition (queue empty AND shutdown) eventually fires. */
    if (backpatch_pool_started) {
        pthread_mutex_lock(&backpatch_work_mu);
        pthread_cond_broadcast(&backpatch_work_cv);
        pthread_mutex_unlock(&backpatch_work_mu);
        for (int i = 0; i < backpatch_pool_size; i++)
            pthread_join(backpatch_pool_tids[i], NULL);
        backpatch_pool_started = 0;
    }
    /* xsession gate: drain any sessions still pending (held items + node). Workers
     * are joined, so no concurrent access — cosmetic leak avoidance on shutdown. */
    if (g_pending_sessions != NULL) {
        listNode *ln;
        while ((ln = listFirst(g_pending_sessions)) != NULL) {
            pendingSession *ps = listNodeValue(ln);
            listIter li; listNode *in;
            listRewind(ps->held_items, &li);
            while ((in = listNext(&li)) != NULL) zfree(listNodeValue(in));
            listRelease(ps->held_items);
            zfree(ps);
            listDelNode(g_pending_sessions, ln);
        }
    }
    g_active_merge_batch = NULL;
    backpatch_thread_started = 0;
}

/* ---- Recipient REGISTER-BLOCK-SLOTS deferred worker (Phase 4d) ---------- */

/* Recipient-side worker for the deferred REGISTER-BLOCK-SLOTS. Does the heavy
 * ibv_reg_mr loop, then opens a hiredis TCP connection BACK to the source
 * (src_host:src_port saved on the job) and delivers the result via:
 *
 *   RDMA REGISTER-RESULT <register_id> <"OK"|"ERR errmsg"> [<binary-payload>]
 *
 * Source-side rdmaRegisterResultCommand looks up the pending registration
 * by register_id, populates L->buffers[], and signals the source's worker
 * (which is condvar-waiting). */
/* AqRaft recipient transfer gate: admit ONE incoming donor transfer at a time.
 * Two or three donors RDMA-writing into this node at once overflowed its NIC
 * receive buffer (rx_discards_phy, no ECN marking on this fabric), and RoCE
 * go-back-N retransmits made each transfer 3-18x slower. Normal migrations are
 * already sequential (the orchestrator dispatches one donor at a time); after a
 * leader crash, independent actors (a resumed session, re-homed donors, playbook
 * re-drives) start transfers together. The gate is taken when a registration is
 * handled (REGISTER-BLOCK-SLOTS worker) and released when that batch's data has
 * all landed (spawnChainForwardWorker: "batch DONE"), or when the registration
 * fails. Waiters are served first-come-first-served; a waiting donor just waits
 * longer for its REGISTER-RESULT (bounded at 120 s while this node answers). If
 * the active transfer shows no chunk activity for XFER_GATE_IDLE_MS (its donor
 * died mid-transfer), the next waiter takes over. */
#define XFER_GATE_IDLE_MS 6000
static pthread_mutex_t g_xfer_gate_mu = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  g_xfer_gate_cv = PTHREAD_COND_INITIALIZER;
static int g_xfer_gate_busy = 0;
static unsigned long long g_xfer_gate_next_ticket = 0, g_xfer_gate_serving = 0;
static _Atomic long long g_xfer_gate_activity_ms = 0;
static int g_xfer_gate_holder_slot = -1;           /* first slot of the active transfer */
static unsigned int g_xfer_gate_holder_gen = 0;    /* its registration generation */

static void xferGateActivity(void) {
    atomic_store(&g_xfer_gate_activity_ms, mstime());
}

static void xferGateAcquire(const char *who, int first_slot) {
    long long t0 = mstime();
    pthread_mutex_lock(&g_xfer_gate_mu);
    unsigned long long ticket = g_xfer_gate_next_ticket++;
    while (g_xfer_gate_busy || ticket != g_xfer_gate_serving) {
        /* The holder's slots were registered again by a newer session (a resumed,
         * re-homed or re-driven donor): the holder's donor is gone. Take over now
         * rather than after the idle timeout. */
        if (g_xfer_gate_busy && g_xfer_gate_holder_slot >= 0 &&
            rdmaSlotRegGen(g_xfer_gate_holder_slot) != g_xfer_gate_holder_gen) {
            serverLog(LL_NOTICE, "RDMA transfer gate: active transfer superseded (slot %d "
                      "re-registered) — releasing it", g_xfer_gate_holder_slot);
            g_xfer_gate_busy = 0;
            continue;
        }
        if (g_xfer_gate_busy &&
            mstime() - atomic_load(&g_xfer_gate_activity_ms) > XFER_GATE_IDLE_MS) {
            serverLog(LL_WARNING, "RDMA transfer gate: active transfer idle for >%d ms "
                      "(donor gone?) — releasing it", XFER_GATE_IDLE_MS);
            g_xfer_gate_busy = 0;
            continue;
        }
        struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_nsec += 100 * 1000000L;
        if (ts.tv_nsec >= 1000000000L) { ts.tv_sec++; ts.tv_nsec -= 1000000000L; }
        pthread_cond_timedwait(&g_xfer_gate_cv, &g_xfer_gate_mu, &ts);
    }
    g_xfer_gate_busy = 1;
    g_xfer_gate_holder_slot = first_slot;
    g_xfer_gate_holder_gen = rdmaSlotRegGen(first_slot);
    g_xfer_gate_serving++;
    pthread_cond_broadcast(&g_xfer_gate_cv);
    pthread_mutex_unlock(&g_xfer_gate_mu);
    xferGateActivity();
    long long waited = mstime() - t0;
    if (waited >= 5)
        serverLog(LL_NOTICE, "RDMA transfer gate: %s admitted after waiting %lld ms for the "
                  "previous transfer", who ? who : "?", waited);
}

static void xferGateRelease(void) {
    pthread_mutex_lock(&g_xfer_gate_mu);
    g_xfer_gate_busy = 0;
    pthread_cond_broadcast(&g_xfer_gate_cv);
    pthread_mutex_unlock(&g_xfer_gate_mu);
}

static void *registerWorkerThread(void *arg) {
    registerJob *job = arg;
    /* These slots now belong to this incoming session: any older forwarder still
     * waiting on them (a dead donor's session) is superseded. */
    rdmaSlotRegGenBump(job->slot_ids, job->n_pairs);
    /* One incoming transfer at a time (see the transfer gate above). */
    xferGateAcquire(job->src_host, (job->n_pairs > 0) ? job->slot_ids[0] : -1);

    /* Aqueduct big-MR PREP: instead of one zmalloc + one ibv_reg_mr per
     * slot (N ioctls into /dev/infiniband/uverbs*), allocate ONE contiguous
     * mmap pool sized for the whole job and register it with a SINGLE
     * ibv_reg_mr. Each slot gets a stride-sized sub-pointer; all slots
     * share the same rkey (standard RDMA semantic — rkey is valid for any
     * VA inside the registered range). The donor's RDMA WRITE path only
     * needs (remote_addr, remote_key) per slot, so the wire format is
     * unchanged. Pool is leaked, matching the existing per-block leak. */
    size_t total_blocks = 0;
    for (int i = 0; i < job->n_pairs; i++) {
        total_blocks += (size_t) job->n_blocks_per_slot[i];
    }
    if (total_blocks == 0) {
        /* Nothing to register; deliver an empty OK reply. */
        goto deliver;
    }

    const size_t stride = r_allocator_block_stride_bytes();
    /* AqRaft landing-pool size bucketing: round the per-donor block count up to a
     * coarse granularity so small per-donor variance collapses to the SAME pool
     * size across ALL donors. Without this, donor N+1's slightly-larger need
     * (e.g. ~34 extra slots that got a 2nd block from post-FLIP client writes)
     * exceeds the first pool's +32-block headroom → misses the cache
     * (g_lp_bytes[i] < pool_bytes) → pays a fresh ~0.8s ibv_reg_mr IN-WINDOW (the
     * sg3 CONNECT bar / TRANSFER gap in the gantt). All donors migrate the same
     * slot count, so they land in the same 512-block (1 GiB) bucket and reuse the
     * first-registered pool. Order-independent (unlike headroom-only, which needs
     * the FIRST registrant to be the largest). ~0.5 GiB extra per pool. */
    #define LP_BLOCK_BUCKET 512
    size_t bucketed_blocks =
        ((total_blocks + LP_BLOCK_BUCKET - 1) / LP_BLOCK_BUCKET) * LP_BLOCK_BUCKET;
    const size_t pool_bytes = bucketed_blocks * stride;

    /* AqRaft landing-pool ring (see g_lp_* globals). n_pools=1 without xsession
     * (original serial single-pool reuse); n_pools=2 with xsession so donor N+1
     * RDMA-writes one pool while donor N's merge drains the other. Pools are
     * registered ONCE (first register of the run, in sg1's excluded REGISTERING),
     * padded so round-2's +1 slot still fits, then reused for the whole run. */
    struct rdma_cm_id *cm = rdmamig_server_cm_id(job->conn->s);
    void *pd = rdmamig_cm_pd(cm);   /* key on the PD, not the per-donor cm_id */
    const size_t alloc_bytes = pool_bytes + (size_t) 32 * stride;
    /* xsession: N_LANDING_POOLS pools (one per donor in a round) so sg2/sg3 can
     * RDMA-WRITE their transfer into a fresh pool while sg1's merge drains its
     * own pool. The merge PROCESSING is kept serial by the merge-serialization
     * gate (g_active_merge_batch / g_pending_sessions) so two sessions never
     * shadow-build+merge at once (that races r_allocator/Fenwick → SIGSEGV — the
     * reason a naive 2-pool ping-pong without the gate crashed). Off → 1 pool. */
    /* Adopt-in-place never recycles pools (each is retired as live storage), so it
     * needs the full ring (>= n_rounds*n_donors) to avoid round-2 blocking on the
     * free-wait. */
    int n_pools = server.rdma_chain_xsession ? N_LANDING_POOLS : 1;
    /* (Removed: crash-recovery "right-sizing" forced n_pools = 1 for a re-ship,
     * which restricted every recovering donor to landing-pool slot 0. With two
     * donors re-shipping, the second waited for the first to release slot 0 and
     * then re-registered it, while the pre-registered pools in slots 1-2 sat idle
     * (S1 +2.8 s, S6 +4.2 s). The claim below already creates at most one pool,
     * and only when no registered pool is free, so the ring never grows eagerly.) */

    /* Claim a USABLE free pool: created, on this PD and big enough. Only when none is
     * free, create ONE pool into an empty (or unusable) slot. Pools are neither
     * created eagerly nor recycled: the old code created every missing slot of the
     * ring on each registration, so the first donor paid for all 8 pools (~7 s) even
     * when pre-registered pools were free, and a slot retired by adopt-in-place was
     * re-created (~0.9 s) for a later donor although other pools were free.
     *
     * The free-gate is ALWAYS-ON (AqRaft zero-copy chain forward): a slot is returned
     * to g_lp_free by landingConsumerDone only once BOTH the merge AND the chain
     * forward (which RDMA-reads the same pages) are done, so the next donor's
     * RDMA-write never races an in-flight forwarder's read. With no usable free pool
     * and no slot to create into, wait up to 30 s; on timeout fail the registration
     * rather than reuse a busy pool (zero-copy would corrupt follower data). */
    #define LP_USABLE(i) (g_lp_pool[i] != NULL && g_lp_pd[i] == pd && g_lp_bytes[i] >= pool_bytes)
    int idx = -1, created_idx = -1;
    {
        struct timespec ts; clock_gettime(CLOCK_REALTIME, &ts); ts.tv_sec += 30;
        pthread_mutex_lock(&g_lp_mu);
        for (;;) {
            int start = g_lp_next % n_pools;
            for (int k = 0; k < n_pools; k++) {
                int i = (start + k) % n_pools;
                if (g_lp_free[i] && LP_USABLE(i)) { idx = i; break; }
            }
            if (idx >= 0) break;
            int slot = -1;
            for (int i = 0; i < n_pools; i++) if (g_lp_free[i] && !LP_USABLE(i)) { slot = i; break; }
            if (slot >= 0) {
                g_lp_free[slot] = 0;                  /* reserve the slot while registering */
                pthread_mutex_unlock(&g_lp_mu);       /* mmap + ibv_reg_mr are slow: no lock */
                void *np = mmap(NULL, alloc_bytes, PROT_READ | PROT_WRITE,
                                MAP_ANONYMOUS | MAP_PRIVATE, -1, 0);
                struct rdmamig_buffer *nb = (np == MAP_FAILED) ? NULL
                    : rdmamig_buffer_create(cm, (char *) np, alloc_bytes, 0);
                pthread_mutex_lock(&g_lp_mu);
                if (nb == NULL) {
                    if (np != MAP_FAILED) munmap(np, alloc_bytes);
                    g_lp_free[slot] = 1;
                    pthread_mutex_unlock(&g_lp_mu);
                    job->has_error = 1;
                    snprintf(job->err_msg, sizeof(job->err_msg),
                        "mmap/ibv_reg_mr(%zu bytes) for landing pool %d failed: check RLIMIT_MEMLOCK",
                        alloc_bytes, slot);
                    goto deliver;
                }
                /* A stale pool in this slot (wrong PD / too small) is leaked: same
                 * no-destroy contract as before. Its forward twin was registered
                 * against the old memory, so invalidate it (critical for S2 re-migration). */
                g_lp_pool[slot] = np; g_lp_buf[slot] = nb; g_lp_bytes[slot] = alloc_bytes;
                g_lp_pd[slot] = pd; g_lp_fwd_buf[slot] = NULL; g_lp_fwd_cm[slot] = NULL;
                idx = created_idx = slot;
                serverLog(LL_NOTICE,
                    "RDMA REGISTER-BLOCK-SLOTS: landing pool %d registered (%zu bytes) — no free pool to reuse",
                    slot, alloc_bytes);
                break;
            }
            if (pthread_cond_timedwait(&g_lp_cv, &g_lp_mu, &ts) == ETIMEDOUT) break;
        }
        if (idx >= 0) {
            g_lp_next = (idx + 1) % n_pools; g_lp_free[idx] = 0;
            landingPoolClaimedFor(regHoldFirstSlot(job->slot_ids, job->n_pairs), idx);
        }
        pthread_mutex_unlock(&g_lp_mu);
    }
    #undef LP_USABLE
    if (idx < 0) {
        job->has_error = 1;
        snprintf(job->err_msg, sizeof(job->err_msg),
            "landing-pool free-wait timed out after 30s (all %d pools busy) — "
            "aborting registration to avoid reusing an in-flight buffer", n_pools);
        serverLog(LL_WARNING, "RDMA REGISTER-BLOCK-SLOTS: %s", job->err_msg);
        goto deliver;
    }
    void *pool = g_lp_pool[idx];
    struct rdmamig_buffer *pool_buf = g_lp_buf[idx];
    size_t this_pool_bytes = g_lp_bytes[idx];
    int reused = (created_idx != idx);

    job->conn->aqueduct_pool_buf = pool_buf;
    /* AqRaft pool-free: record the landing-pool region. The pool is NOT
     * madvise'd/dereg'd (backpatchReleaseLandingPool skips cached bufs). */
    job->conn->landing_pool_base  = pool;
    job->conn->landing_pool_bytes = this_pool_bytes;
    /* AqRaft Stage 3: remember the per-block count so DONE-SLOTS-INIT can size the
     * chain-forward arrays (one position per BLOCK, not per slot) and request a
     * big-enough F1 pool. */
    job->conn->landing_pool_total_blocks = total_blocks;
    const uint32_t shared_rkey = rdmamig_buffer_rkey(pool_buf);

    serverLog(LL_NOTICE,
        "RDMA REGISTER-BLOCK-SLOTS: aqueduct big-MR pool base=%p bytes=%zu "
        "stride=%zu total_blocks=%zu rkey=0x%x %s",
        pool, pool_bytes, stride, total_blocks, shared_rkey,
        reused ? "(REUSED cached pool — skipped mmap+ibv_reg_mr)"
               : "(registered ONE big-MR + cached for reuse)");

    size_t cursor = 0;
    for (int i = 0; i < job->n_pairs; i++) {
        int slot = job->slot_ids[i];
        int n = job->n_blocks_per_slot[i];
        for (int k = 0; k < n; k++) {
            void *sub = (char *) pool + cursor;
            cursor += stride;
            if (r_allocator_register_existing_block(slot, sub) == NULL) {
                job->has_error = 1;
                snprintf(job->err_msg, sizeof(job->err_msg),
                    "r_allocator_register_existing_block failed (slot=%d block=%d)",
                    slot, k);
                goto deliver;
            }
            job->result[job->total_buffers].ptr  = (uint64_t) sub;
            job->result[job->total_buffers].rkey = shared_rkey;
            job->total_buffers++;
        }
    }

deliver:
    /* A failed registration starts no transfer: let the next donor in. */
    if (job->has_error) xferGateRelease();
    {
        serverLog(LL_NOTICE,
            "RDMA REGISTER-RESULT: register_id=%s total_buffers=%d, dialing back to %s:%d",
            job->register_id, job->total_buffers, job->src_host, job->src_port);

        /* Protocol log: recipient is ready to receive (buffers registered).
         * Logged BEFORE the dial-back so all recipient replicas record the
         * start of the session before the donor is told to proceed. Skipped
         * on the error path so we don't log a phantom "ready" event. */
        if (!job->has_error) {
            int first_slot = (job->n_pairs > 0) ? job->slot_ids[0] : -1;
            int last_slot  = (job->n_pairs > 0) ? job->slot_ids[job->n_pairs - 1] : -1;
            char mgn_payload[256];
            snprintf(mgn_payload, sizeof(mgn_payload),
                     "register_id=%s slots=%d-%d n=%d donor=%s:%d",
                     job->register_id, first_slot, last_slot, job->n_pairs,
                     job->src_host, job->src_port);
            (void) rdmaMgnLogSync("RECP_TXN_START", mgn_payload);   /* duplicate of the session-open entry */
        }

        redisContext *ctx = redisConnect(job->src_host, job->src_port);
        if (ctx == NULL || ctx->err) {
            serverLog(LL_WARNING,
                "RDMA REGISTER-RESULT: redisConnect(%s:%d) failed: %s",
                job->src_host, job->src_port,
                ctx ? ctx->errstr : "(null ctx)");
            if (ctx) redisFree(ctx);
            goto cleanup;
        }

        const char *status = job->has_error ? job->err_msg : "OK";
        size_t bin_len = job->has_error ? 0 :
            (size_t) job->total_buffers * sizeof(rdmaRemoteBufferInfo);
        const void *bin_ptr = job->has_error ? "" : (const void *) job->result;

        /* 5-element form: RDMA REGISTER-RESULT <id> <status> <binary>. */
        const char *argv5[5];
        size_t      argvlen5[5];
        argv5[0] = "RDMA";              argvlen5[0] = 4;
        argv5[1] = "REGISTER-RESULT";   argvlen5[1] = 15;
        argv5[2] = job->register_id;    argvlen5[2] = strlen(job->register_id);
        argv5[3] = status;              argvlen5[3] = strlen(status);
        argv5[4] = bin_ptr;             argvlen5[4] = bin_len;

        redisReply *r = redisCommandArgv(ctx, 5, argv5, argvlen5);
        if (r == NULL || r->type == REDIS_REPLY_ERROR) {
            serverLog(LL_WARNING,
                "RDMA REGISTER-RESULT: bad reply from source %s:%d: %s (ctxerr=%s)",
                job->src_host, job->src_port,
                (r && r->str) ? r->str : "(null)",
                ctx->errstr[0] ? ctx->errstr : "(no ctxerr)");
        } else {
            serverLog(LL_NOTICE,
                "RDMA REGISTER-RESULT: register_id=%s delivered (%zu bytes)",
                job->register_id, bin_len);
        }
        if (r) freeReplyObject(r);
        redisFree(ctx);
    }

cleanup:
    zfree(job->slot_ids);
    zfree(job->n_blocks_per_slot);
    zfree(job->result);
    zfree(job);
    return NULL;
}

/* RDMA BACKPATCH-STATUS <src_node_id> <src_mig_id>
 *
 * Source-polled status of a recipient backpatch batch. Returns a 6-element
 * reply: state (string: queued|running|done|failed), idx (slots applied
 * so far), n_slots, applied_keys, elapsed_seconds, err (empty if none). */
static const char *backpatchStateName(backpatchBatchState s) {
    switch (s) {
    case BACKPATCH_QUEUED:  return "queued";
    case BACKPATCH_RUNNING: return "running";
    case BACKPATCH_DONE:    return "done";
    case BACKPATCH_FAILED:  return "failed";
    }
    return "unknown";
}

/* The donor-facing "migration done" gate (see rdmaBackpatchStatusCommand): the
 * transfer is durable (held by a live sg4 majority and MGN_RECP_DURABLE committed)
 * AND the leader's index update (merge) is finished. The two are independent and
 * can finish in either order. Under rdma-async-apply the merge is dropped from
 * the gate. */
static int backpatchBatchDoneGate(backpatchBatch *b) {
    int md = atomic_load_explicit(&b->merge_done,   memory_order_acquire);
    int ca = b->chain_acked;
    int ia = atomic_load_explicit(&b->indx_applied, memory_order_acquire);
    return server.rdma_async_apply ? (ca && ia) : (md && ca && ia);
}

void rdmaBackpatchStatusCommand(client *c) {
    if (c->argc != 4) {
        addReplyError(c, "syntax: RDMA BACKPATCH-STATUS src_node_id src_mig_id");
        return;
    }
    long long mig_id;
    if (getLongLongFromObject(c->argv[3], &mig_id) != C_OK) {
        addReplyError(c, "src_mig_id must be an integer");
        return;
    }
    sds src_id = c->argv[2]->ptr;
    if (sdslen(src_id) != CLUSTER_NAMELEN) {
        addReplyError(c, "src_node_id must be 40 chars");
        return;
    }

    /* A deposed recipient leader cannot finish the batch (it cannot commit
     * MGN_RECP_DURABLE). Say so, so the donor re-homes to the new leader now instead
     * of polling a node that will answer "running" until its timeout. */
    if (rdmaNotRaftLeader()) {
        addReplyError(c, "NOTLEADER this node is no longer the recipient leader");
        return;
    }

    sds key = backpatchBatchKey(src_id, mig_id);
    pthread_mutex_lock(&backpatch_batches_mu);
    backpatchBatch *b = backpatch_batches_by_key ? dictFetchValue(backpatch_batches_by_key, key) : NULL;
    pthread_mutex_unlock(&backpatch_batches_mu);
    sdsfree(key);

    if (b == NULL) {
        addReplyError(c, "no such backpatch batch");
        return;
    }

    int state    = atomic_load_explicit(&b->state, memory_order_acquire);
    int idx      = atomic_load_explicit(&b->idx,   memory_order_relaxed);
    long long ap = atomic_load_explicit(&b->applied, memory_order_relaxed);
    pthread_mutex_lock(&b->err_mu);
    sds err_copy = b->err ? sdsdup(b->err) : sdsempty();
    pthread_mutex_unlock(&b->err_mu);

    /* AqRaft 3-flag DONE invariant: only report "done" to the donor when
     * (1) the recipient leader's merge finished (merge_done),
     * (2) the chain has replicated to majority of recipient followers
     *     (chain_acked, set by chainPendingTick when CHAIN-ACK arrives), and
     * (3) MGN_RECP_DURABLE has been appended to the raft log (indx_applied,
     *     set by backpatchFinalize).
     * Without all three, the donor would release its slots while either
     * followers don't have the bytes or the migration metadata isn't durable
     * — a recipient-leader crash in that window silently loses data. */
    int md  = atomic_load_explicit(&b->merge_done,   memory_order_acquire);
    int ca  = b->chain_acked;
    /* AqRaft async-apply (rdma-async-apply): separate Raft COMMIT from APPLY.
     * The migration is durable + ordered once it is COMMITTED — chain replicated
     * to the sg4 majority (chain_acked) and MGN_RECP_DURABLE in the raft log
     * (indx_applied). The keyspace MERGE (merge_done) is the APPLY step; it is
     * deterministic, recoverable from the committed entry + the followers'
     * chained raw blocks, and can drain in the background. So under the flag we
     * drop merge_done from the donor-facing "done" gate — the donor releases on
     * COMMIT, not on apply, and the merge tail leaves the migration window.
     * Read-correctness during the apply gap is preserved by the n-round playbook:
     * the donor keeps serving (AqRaft donors don't flip slot state; NARROW is
     * batched to the end) and the final NARROW is barriered on
     * recipient_backpatch_in_progress==0 so no slot is handed off un-merged.
     * Off → byte-identical 3-flag DONE (merge_done && chain_acked && indx_applied). */
    int done_gate = backpatchBatchDoneGate(b);
    int reported_state = state;
    if (state == BACKPATCH_RUNNING && done_gate) {
        /* Durability conditions met — promote the reply to "done" even though we
         * no longer eagerly flip b->state to BACKPATCH_DONE at merge end. */
        reported_state = BACKPATCH_DONE;
    } else if (state == BACKPATCH_DONE && !done_gate) {
        /* Internal state has been flipped (legacy path) but the gate is not yet
         * satisfied — downgrade the externally-reported state so the donor waits. */
        reported_state = BACKPATCH_RUNNING;
    }

    long long elapsed = (long long) ((b->t_ended ? b->t_ended : time(NULL)) - b->t_started);

    /* AqRaft Round 2: element[6] is the chain-durable flag (merge_done &&
     * chain_acked). When set, the recipient leader has merged this donor's
     * data into its keyspace AND the chain has replicated to a majority of
     * followers; only the metadata-only MGN_RECP_DURABLE raft append (indx_applied)
     * is still outstanding. The donor's poll loop forwards this to the
     * orchestrator as an early CHAIN_DURABLE signal so the next donor can be
     * dispatched while this donor's RECP_DURABLE commits. */
    int chain_durable = (md && ca) ? 1 : 0;

    /* element[7] = merge_done alone (landing pool free). The cross-session
     * pipeline (rdma-chain-xsession) gates donor N+1 dispatch on THIS — earlier
     * than chain_durable (element[6] = md && ca) — so N+1's TRANSFER overlaps
     * donor N's CHAIN-REPLICATION. Landing-pool-safe: the recipient frees the
     * shared landing pool at merge-done; the chain forwards from a separate
     * snapshot copy. */
    addReplyArrayLen(c, 8);
    addReplyBulkCString(c, backpatchStateName((backpatchBatchState) reported_state));
    addReplyLongLong(c, idx);
    addReplyLongLong(c, b->n_slots);
    addReplyLongLong(c, ap);
    addReplyLongLong(c, elapsed);
    addReplyBulkSds(c, err_copy);
    addReplyLongLong(c, chain_durable);
    addReplyLongLong(c, md);
}

/* RDMA MGN-RESUME-STATUS <slot_lo> <slot_hi>
 *
 * AqRaft S2 query-first resume (recipient side). A newly-elected donor leader
 * asks, before re-shipping a crashed session, what already landed here. The
 * crashed session's batch is keyed by the DEAD leader's node id, which the new
 * leader doesn't know, so the lookup is by slot: every batch on this node is
 * scanned and each slot in [lo,hi] classified by the best batch covering it:
 *
 *   durable — covered by a batch whose donor-facing DONE gate holds (merged +
 *             chain-acked by a live sg4 majority + MGN_RECP_DURABLE committed).
 *             Safe to skip: the same condition that lets a live donor finish.
 *   pending — covered by a batch that has received ALL its slots but hasn't
 *             finalized yet; it completes on its own (merge + chain forward need
 *             no donor), so the donor should wait rather than re-ship.
 *   missing — anything else. In particular a batch cut off mid-transfer: the
 *             chain forwards a batch only after all its chunks land, so no
 *             follower holds any of it and leader-only bytes are NOT durable.
 *
 * Reply: [pending_count, missing_count, [durable slot ids...]]. */
/* AqRaft: per-slot durability from the Raft LOG, not from in-memory batches.
 * 2 = an MGN_RECP_DURABLE covering the slot has been applied here (every replica
 *     applies it, so a promoted follower knows what the old leader committed);
 * 1 = this node is adopting the slot (held copy on a majority, its own RECP_DURABLE
 *     is being committed) — reported as pending so a re-homed donor waits for it
 *     instead of re-shipping.
 * The redisraft module calls rdmaMgnDurableMark from its apply path (weak symbol). */

void rdmaMgnDurableMark(int lo, int hi) {
    if (lo < 0) lo = 0;
    if (hi >= CLUSTER_SLOTS) hi = CLUSTER_SLOTS - 1;
    for (int s = lo; s <= hi; s++) __atomic_store_n(&g_durable_slot[s], 2, __ATOMIC_RELEASE);
    chainViewDrop(lo);
}

/* Undo rdmaMgnAdoptingMark for slots that did not become durable. */
static void rdmaMgnAdoptingClear(int lo, int hi) {
    for (int s = lo; s <= hi && s < CLUSTER_SLOTS; s++) {
        uint8_t one = 1;
        if (s >= 0) __atomic_compare_exchange_n(&g_durable_slot[s], &one, 0, 0,
                                                __ATOMIC_RELEASE, __ATOMIC_RELAXED);
    }
}

static void rdmaMgnAdoptingMark(int lo, int hi) {
    for (int s = lo; s <= hi && s < CLUSTER_SLOTS; s++)
        if (s >= 0 && __atomic_load_n(&g_durable_slot[s], __ATOMIC_ACQUIRE) == 0)
            __atomic_store_n(&g_durable_slot[s], 1, __ATOMIC_RELEASE);
}

void rdmaMgnResumeStatusCommand(client *c) {
    long long lo, hi;
    if (getLongLongFromObjectOrReply(c, c->argv[2], &lo, NULL) != C_OK) return;
    if (getLongLongFromObjectOrReply(c, c->argv[3], &hi, NULL) != C_OK) return;
    if (lo < 0) lo = 0;
    if (hi >= CLUSTER_SLOTS) hi = CLUSTER_SLOTS - 1;
    if (hi < lo) {
        addReplyError(c, "MGN-RESUME-STATUS: empty slot range");
        return;
    }
    int n = (int) (hi - lo + 1);
    /* 0 = missing, 1 = pending, 2 = durable (best across batches). */
    unsigned char *cls = zcalloc((size_t) n);
    int n_batches = 0;

    pthread_mutex_lock(&backpatch_batches_mu);
    if (backpatch_batches_by_key != NULL) {
        dictIterator *di = dictGetIterator(backpatch_batches_by_key);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            backpatchBatch *b = dictGetVal(de);
            if (b->slot_pos_base == NULL) continue;   /* legacy single-shot batch */
            if (atomic_load_explicit(&b->state, memory_order_acquire) == BACKPATCH_FAILED)
                continue;
            unsigned char mark;
            pthread_mutex_lock(&b->covered_mu);
            if (backpatchBatchDoneGate(b)) {
                mark = 2;
            } else {
                int received = 0;
                for (int s = 0; s < CLUSTER_SLOTS; s++)
                    if (b->slot_pos_base[s] >= 0) received++;
                mark = (received >= b->n_slots) ? 1 : 0;
            }
            int touched = 0;
            if (mark > 0) {
                for (int s = (int) lo; s <= (int) hi; s++) {
                    if (b->slot_pos_base[s] >= 0 && cls[s - lo] < mark) {
                        cls[s - lo] = mark;
                        touched = 1;
                    }
                }
            }
            pthread_mutex_unlock(&b->covered_mu);
            n_batches += touched;
        }
        dictReleaseIterator(di);
    }
    pthread_mutex_unlock(&backpatch_batches_mu);

    /* Committed in the log (or being adopted) counts too: a promoted follower
     * has no batches for what the old leader committed. */
    for (int i = 0; i < n; i++) {
        uint8_t d = __atomic_load_n(&g_durable_slot[lo + i], __ATOMIC_ACQUIRE);
        if (d > cls[i]) cls[i] = d;
    }

    long long n_pending = 0, n_missing = 0, n_durable = 0;
    for (int i = 0; i < n; i++) {
        if (cls[i] == 2) n_durable++;
        else if (cls[i] == 1) n_pending++;
        else n_missing++;
    }
    serverLog(LL_NOTICE,
        "AqRaft MGN-RESUME-STATUS: range=%lld-%lld durable=%lld pending=%lld "
        "missing=%lld (from %d batches)",
        lo, hi, n_durable, n_pending, n_missing, n_batches);
    addReplyArrayLen(c, 3);
    addReplyLongLong(c, n_pending);
    addReplyLongLong(c, n_missing);
    addReplyArrayLen(c, n_durable);
    for (int i = 0; i < n; i++)
        if (cls[i] == 2) addReplyLongLong(c, lo + i);
    zfree(cls);
}


/* ====================================================================== *
 *  RDMA MIGRATE-PREP  (source-side bootstrap RPC)
 *
 *  Hides the existing recipient subcommands (INIT-SERVER, REGISTER-BLOCK-
 *  SLOTS) behind one operator-facing call:
 *
 *      RDMA MIGRATE-PREP <host> <port> <slot> [<slot> ...]
 *
 *  Caches a single RDMA control link per (source, recipient) pair in
 *  server.rdma_outbound_links so subsequent prep calls reuse the same
 *  RDMA QP and TCP control channel.
 * ====================================================================== */

/* Open a fresh outbound link to `host:port`. On success returns a link with
 * a connected hiredis context and a connected rdmamig client; the caller
 * is responsible for inserting it into the dict. Returns NULL on failure
 * (with all partial resources freed and a serverLog warning emitted).
 *
 * `key` is consumed by the caller — we do not free or take ownership of it
 * here; the dict owns the sds key after dictAdd. We still copy the addr
 * into `L->addr` (an independent sds) for diagnostic dumps. */
static rdmaOutboundLink *rdmaOutboundLinkOpen(const char *host, int port) {
    rdmaOutboundLink *L = zcalloc(sizeof(*L));
    L->addr = sdscatfmt(sdsempty(), "%s:%i", host, port);
    pthread_mutex_init(&L->mu, NULL);

    /* 1. Plain-TCP redis client connection to the recipient (for INIT-SERVER
     *    and REGISTER-BLOCK-SLOTS round-trips). Blocking — the prep RPC is
     *    a synchronous operator call. */
    /* The recipient may have just been killed: its listener then still accepts for
     * a few seconds and INIT-SERVER would wait for the reset (S8: the new donor
     * leader lost 2.1 s on the dead recipient leader's address before the new one
     * was tried). Bound the connect and check that it answers first. */
    if (server.rdma_peer_probe_ms > 0) {
        struct timeval ctv = { 1, 0 }, none = { 0, 0 };
        L->ctrl = NULL;
        for (int probe = 0; probe < 2 && L->ctrl == NULL; probe++) {
            redisContext *pc = redisConnectWithTimeout(host, port, ctv);
            if (pc == NULL || pc->err) { L->ctrl = pc; break; }   /* reported below */
            if (rdmaPeerAnswers(pc, none)) { L->ctrl = pc; break; }
            redisFree(pc);
        }
        if (L->ctrl == NULL)
            serverLog(LL_WARNING, "RDMA MIGRATE-PREP: %s:%d accepts connections but did not "
                      "answer two PINGs within %d ms each -- treating it as dead", host, port,
                      server.rdma_peer_probe_ms);
    } else
    L->ctrl = redisConnect(host, port);
    if (L->ctrl == NULL || L->ctrl->err != 0) {
        serverLog(LL_WARNING, "RDMA MIGRATE-PREP: redisConnect(%s:%d) failed: %s",
                  host, port, L->ctrl ? L->ctrl->errstr : "alloc failed");
        if (L->ctrl) redisFree(L->ctrl);
        sdsfree(L->addr);
        pthread_mutex_destroy(&L->mu);
        zfree(L);
        return NULL;
    }

    /* 2. Ask the recipient to bind its RDMA listener on server.rdma_migration_port.
     *    INIT-SERVER is idempotent on the recipient: if a server is already up,
     *    the existing handler keeps it and replies +OK. */
    redisReply *r = redisCommand(L->ctrl, "RDMA INIT-SERVER %d", server.rdma_migration_port);
    if (r == NULL || r->type == REDIS_REPLY_ERROR) {
        serverLog(LL_WARNING, "RDMA MIGRATE-PREP: INIT-SERVER on %s:%d failed: %s",
                  host, port, r ? r->str : "no reply");
        if (r) freeReplyObject(r);
        redisFree(L->ctrl);
        sdsfree(L->addr);
        pthread_mutex_destroy(&L->mu);
        zfree(L);
        return NULL;
    }
    freeReplyObject(r);

    /* 3. Bring up the source-side RDMA QP and connect to the recipient's
     *    just-bound RDMA listener. rdmamig_client_create takes the port as
     *    a string. */
    char rdma_port_str[16];
    snprintf(rdma_port_str, sizeof(rdma_port_str), "%d", server.rdma_migration_port);
    L->client = rdmamig_client_create((char *) host, rdma_port_str);
    if (L->client == NULL) {
        serverLog(LL_WARNING, "RDMA MIGRATE-PREP: rdmamig_client_create(%s:%s) failed",
                  host, rdma_port_str);
        redisFree(L->ctrl);
        sdsfree(L->addr);
        pthread_mutex_destroy(&L->mu);
        zfree(L);
        return NULL;
    }
    if (rdmamig_client_connect(L->client) != 0) {
        serverLog(LL_WARNING, "RDMA MIGRATE-PREP: rdmamig_client_connect(%s:%s) failed",
                  host, rdma_port_str);
        zfree(L->client);
        redisFree(L->ctrl);
        sdsfree(L->addr);
        pthread_mutex_destroy(&L->mu);
        zfree(L);
        return NULL;
    }

    serverLog(LL_NOTICE, "RDMA MIGRATE-PREP: new outbound link to %s (TCP %d, RDMA %d) up",
              host, port, server.rdma_migration_port);
    return L;
}

/* ======================================================================= *
 *  Zero-copy multi-block TRANSFER — live-block MR side table
 *
 *  Maps a donor r_allocator block_start -> the rdmamig_buffer (ibv_reg_mr) that
 *  wraps that live block, so TRANSFER can RDMA-WRITE directly from the live
 *  block (no memcpy into a staging pool, no in-window ibv_reg_mr). The slow
 *  registration is paid at MIGRATE-WARM time. Keyed on the raw block pointer
 *  (stored as the dict key value; no key allocation). The wrapped MRs are
 *  deregistered (NOT madvise'd — the blocks stay live) at table destroy.
 * ======================================================================= */

static uint64_t blockMrPtrHash(const void *key) {
    /* splitmix64 finalizer over the pointer bits — good distribution for
     * 2 MiB-aligned block_start values that share low zero bits. */
    uint64_t x = (uint64_t)(uintptr_t) key;
    x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
    x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
    return x ^ (x >> 31);
}

static int blockMrPtrCompare(dictCmpCache *cache, const void *k1, const void *k2) {
    (void) cache;
    return k1 == k2;
}

/* key dup/destructor NULL: the key IS the raw block pointer (not owned).
 * val destructor NULL: blockMrTableDestroy deregs+frees each MR explicitly. */
static dictType blockMrDictType = {
    blockMrPtrHash,
    NULL,
    NULL,
    blockMrPtrCompare,
    NULL,
    NULL,
    NULL
};

typedef struct blockMrTable {
    dict *map;                  /* block_start (void*) -> rdmamig_buffer* */
    struct rdma_cm_id *cm_id;   /* MRs registered against this cm_id's PD/QP */
    long long reg_count;        /* verification meter: total NEW registrations */
    pthread_mutex_t mu;
} blockMrTable;

static blockMrTable *blockMrTableCreate(struct rdma_cm_id *cm_id) {
    blockMrTable *t = zmalloc(sizeof(*t));
    t->map = dictCreate(&blockMrDictType);
    t->cm_id = cm_id;
    t->reg_count = 0;
    pthread_mutex_init(&t->mu, NULL);
    return t;
}

/* Return the MR wrapping `block_start`, registering it on first sight. The slow
 * ibv_reg_mr runs OUTSIDE the lock; a double-checked insert under the lock makes
 * the first registrant win and dereg's a loser's duplicate. Returns NULL only on
 * registration failure. Increments reg_count on each genuinely-new registration
 * (the in-window verification meter). */
static rdmamig_buffer *blockMrTableGetOrRegister(blockMrTable *t,
                                                 void *block_start, size_t len) {
    if (t == NULL || block_start == NULL) return NULL;

    pthread_mutex_lock(&t->mu);
    rdmamig_buffer *b = dictFetchValue(t->map, block_start);
    pthread_mutex_unlock(&t->mu);
    if (b != NULL) return b;

    /* Slow path: register the live block as an MR without holding the lock. */
    rdmamig_buffer *nb = rdmamig_buffer_create(t->cm_id, (char *) block_start, len, 0);
    if (nb == NULL) return NULL;

    pthread_mutex_lock(&t->mu);
    rdmamig_buffer *cur = dictFetchValue(t->map, block_start);
    if (cur != NULL) {
        /* Lost the race — keep the existing winner, drop our duplicate. */
        pthread_mutex_unlock(&t->mu);
        rdmamig_buffer_dereg(nb);
        return cur;
    }
    dictAdd(t->map, block_start, nb);
    t->reg_count++;
    pthread_mutex_unlock(&t->mu);
    return nb;
}

static long long blockMrTableRegCount(blockMrTable *t) {
    if (t == NULL) return 0;
    pthread_mutex_lock(&t->mu);
    long long c = t->reg_count;
    pthread_mutex_unlock(&t->mu);
    return c;
}

static void blockMrTableDestroy(blockMrTable *t) {
    if (t == NULL) return;
    dictIterator *di = dictGetIterator(t->map);
    dictEntry *de;
    while ((de = dictNext(di)) != NULL) {
        rdmamig_buffer *b = dictGetVal(de);
        if (b != NULL) rdmamig_buffer_dereg(b);   /* dereg only — never madvise live blocks */
    }
    dictReleaseIterator(di);
    dictRelease(t->map);
    pthread_mutex_destroy(&t->mu);
    zfree(t);
}

/* AqRaft: one live-block MR table per process for every link on the device's
 * shared PD. The table used to be per link, so a re-homed donor (new link to the
 * new recipient leader) could not see the blocks MIGRATE-WARM registered on the
 * old link and re-registered every block inside TRANSFER (inwindow_reg=1365).
 * Registrations go through the startup keeper cm_id, which lives for the whole
 * process and pins the shared PD. A link on another PD keeps a private table.
 * Entries for a migration's slots are removed when it ends (blockMrForgetSlots,
 * called while the slots are still pinned), so a block freed later cannot leave
 * a stale registration behind. */
static struct rdma_cm_id *rdmaPreregKeeper(void);
static blockMrTable *g_shared_mr_tbl = NULL;
static pthread_mutex_t g_shared_mr_mu = PTHREAD_MUTEX_INITIALIZER;

static blockMrTable *blockMrTableForLink(rdmaOutboundLink *L) {
    if (L->block_mr_tbl != NULL) return L->block_mr_tbl;
    struct rdma_cm_id *lc = rdmamig_client_cm_id(L->client);
    struct rdma_cm_id *keeper = rdmaPreregKeeper();
    if (keeper != NULL && lc != NULL && rdmamig_cm_pd(keeper) == rdmamig_cm_pd(lc)) {
        pthread_mutex_lock(&g_shared_mr_mu);
        if (g_shared_mr_tbl == NULL) g_shared_mr_tbl = blockMrTableCreate(keeper);
        pthread_mutex_unlock(&g_shared_mr_mu);
        L->block_mr_tbl = g_shared_mr_tbl;
        L->block_mr_shared = 1;
    } else {
        L->block_mr_tbl = blockMrTableCreate(lc);
        L->block_mr_shared = 0;
    }
    return L->block_mr_tbl;
}

/* Drop the shared table's registrations for these slots' current blocks. Call
 * while the slots are still pinned (no block of theirs can have been freed). */
static void blockMrForgetSlots(const int *slots, int n) {
    blockMrTable *t = g_shared_mr_tbl;
    if (t == NULL || slots == NULL) return;
    long long forgotten = 0;
    for (int i = 0; i < n; i++) {
        int slot = slots[i];
        if (slot < 0 || slot >= CLUSTER_SLOTS) continue;
        r_allocator_lock_slot(slot);
        int nb = 0;
        char **blks = r_allocator_get_block_buffers_for_slot(slot, &nb);
        r_allocator_unlock_slot(slot);
        if (blks == NULL) continue;
        for (int k = 0; k < nb; k++) {
            if (blks[k] == NULL) continue;
            pthread_mutex_lock(&t->mu);
            rdmamig_buffer *b = dictFetchValue(t->map, blks[k]);
            if (b != NULL) dictDelete(t->map, blks[k]);
            pthread_mutex_unlock(&t->mu);
            if (b != NULL) { rdmamig_buffer_dereg(b); forgotten++; }
        }
        zfree(blks);
    }
    if (forgotten && n > 1)   /* per-slot calls (warmUnpinOne) stay quiet */
        serverLog(LL_NOTICE, "RDMA block-MR: dropped %lld live-block registrations", forgotten);
}

/* Dict valDestructor — invoked by dictRelease/dictDelete on the
 * server.rdma_outbound_links dict. */
void rdmaOutboundLinkFree(void *v) {
    rdmaOutboundLink *L = v;
    if (L == NULL) return;
    if (L->client) zfree(L->client);  /* rdmamig_client has no public disconnect/free */
    if (L->ctrl)   redisFree(L->ctrl);
    if (L->prepared_slot) zfree(L->prepared_slot);  /* AqRaft prepare-ahead */
    /* Zero-copy multi-block: free per-slot landing-buffer vectors + the
     * live-block MR side table (deregs each MR; never madvises). */
    for (int s = 0; s < CLUSTER_SLOTS; s++) {
        if (L->block_buffers[s]) zfree(L->block_buffers[s]);
    }
    if (L->block_mr_tbl && !L->block_mr_shared) blockMrTableDestroy(L->block_mr_tbl);
    pthread_mutex_destroy(&L->mu);
    if (L->addr)   sdsfree(L->addr);
    zfree(L);
}

/* RDMA MIGRATE-PREP <host> <port> <slot> [<slot> ...]
 *
 *   argv[0] = "RDMA"
 *   argv[1] = "MIGRATE-PREP"
 *   argv[2] = host
 *   argv[3] = port
 *   argv[4..argc-1] = slots
 */
void rdmaMigratePrepCommand(client *c) {
    if (c->argc < 5) {
        addReplyError(c, "syntax: RDMA MIGRATE-PREP host port slot [slot ...]");
        return;
    }

    const char *host = c->argv[2]->ptr;
    long long port_ll;
    if (getLongLongFromObject(c->argv[3], &port_ll) != C_OK ||
        port_ll <= 0 || port_ll > 65535) {
        addReplyError(c, "port out of range");
        return;
    }
    int port = (int) port_ll;

    int n_slots = c->argc - 4;
    int *slots = zmalloc((size_t) n_slots * sizeof(int));
    for (int i = 0; i < n_slots; i++) {
        long long s_ll;
        if (getLongLongFromObject(c->argv[4 + i], &s_ll) != C_OK ||
            s_ll < 0 || s_ll >= CLUSTER_SLOTS) {
            zfree(slots);
            addReplyError(c, "slot id out of range");
            return;
        }
        slots[i] = (int) s_ll;
    }

    /* Cache lookup. The dict key is owned by the dict; if we dictAdd we hand
     * ownership over, otherwise we sdsfree below. */
    char canon_host_buf[64];
    host = rdmaLinkHostCanon(host, canon_host_buf, sizeof(canon_host_buf));
    sds key = sdscatfmt(sdsempty(), "%s:%i", host, port);
    rdmaOutboundLink *L = dictFetchValue(server.rdma_outbound_links, key);
    int newly = 0;
    if (L == NULL) {
        L = rdmaOutboundLinkOpen(host, port);
        if (L == NULL) {
            sdsfree(key);
            zfree(slots);
            addReplyError(c, "could not establish outbound RDMA link (see server log)");
            return;
        }
        dictAdd(server.rdma_outbound_links, key, L);    /* dict now owns key */
        newly = 1;
    } else {
        sdsfree(key);                                   /* key not inserted */
    }

    /* Build "RDMA REGISTER-BLOCK-SLOTS SLOTS <s> 1 <s> 1 ..." via redisCommandArgv
     * (avoids RESP-formatting pitfalls of redisCommand %s expansion). */
    pthread_mutex_lock(&L->mu);

    int argc = 3 + 2 * n_slots;
    const char **argv = zmalloc((size_t) argc * sizeof(*argv));
    size_t *argvlen = zmalloc((size_t) argc * sizeof(*argvlen));
    argv[0] = "RDMA";                       argvlen[0] = 4;
    argv[1] = "REGISTER-BLOCK-SLOTS";       argvlen[1] = 20;
    argv[2] = "SLOTS";                      argvlen[2] = 5;

    /* Stable storage for slot/nblocks number strings. */
    char (*numbuf)[16] = zmalloc((size_t)(2 * n_slots) * sizeof(*numbuf));
    for (int i = 0; i < n_slots; i++) {
        argvlen[3 + 2*i]     = (size_t) snprintf(numbuf[2*i],     16, "%d", slots[i]);
        argv  [3 + 2*i]     = numbuf[2*i];
        argvlen[3 + 2*i + 1] = (size_t) snprintf(numbuf[2*i + 1], 16, "%d", 1);
        argv  [3 + 2*i + 1] = numbuf[2*i + 1];
    }
    redisReply *r = redisCommandArgv(L->ctrl, argc, argv, argvlen);
    zfree(argv);
    zfree(argvlen);
    zfree(numbuf);

    if (r == NULL || r->type != REDIS_REPLY_STRING ||
        r->len != (size_t) n_slots * sizeof(rdmaRemoteBufferInfo)) {
        if (r) freeReplyObject(r);
        pthread_mutex_unlock(&L->mu);
        zfree(slots);
        addReplyError(c, "RDMA REGISTER-BLOCK-SLOTS: malformed or error reply from recipient");
        return;
    }
    const rdmaRemoteBufferInfo *bufs = (const rdmaRemoteBufferInfo *) r->str;
    for (int i = 0; i < n_slots; i++) {
        L->buffers[slots[i]] = bufs[i];
    }
    freeReplyObject(r);
    pthread_mutex_unlock(&L->mu);

    serverLog(LL_NOTICE,
              "RDMA MIGRATE-PREP %s:%d -> %d slots registered (%s link)",
              host, port, n_slots, newly ? "new" : "cached");

    zfree(slots);
    addReplyStatusFormat(c, "OK %d slots, %d MiB (%s link)",
                         n_slots, n_slots, newly ? "new" : "cached");
}

/* ====================================================================== *
 *  RDMA RESHARD  (Phase 1: source-side MR registration only)
 *
 *  Mirrors `redis-cli --cluster reshard --cluster-slots N` UX from the
 *  perspective of a single source master. Phase 1: walk self's owned
 *  slots, allocate + ibv_reg_mr a 1 MiB staging buffer per slot, cache
 *  in the rdmaOutboundLink's source_buffers[]. No recipient contact,
 *  no data transfer, no CLUSTER SETSLOT — subsequent phases add those.
 *
 *  Precondition: RDMA MIGRATE-PREP must have already brought up the
 *  outbound link (the QP whose PD owns the new MRs).
 * ====================================================================== */

void rdmaReshardCommand(client *c) {
    if (c->argc != 5) {
        addReplyError(c, "syntax: RDMA RESHARD recipient-host recipient-port n-slots");
        return;
    }
    const char *host = c->argv[2]->ptr;
    long long port_ll, n_slots_ll;
    if (getLongLongFromObject(c->argv[3], &port_ll) != C_OK ||
        port_ll <= 0 || port_ll > 65535) {
        addReplyError(c, "port out of range");
        return;
    }
    if (getLongLongFromObject(c->argv[4], &n_slots_ll) != C_OK ||
        n_slots_ll <= 0 || n_slots_ll > CLUSTER_SLOTS) {
        addReplyError(c, "n-slots out of range");
        return;
    }
    int port = (int) port_ll;
    int n_slots = (int) n_slots_ll;

    /* Pick `n_slots` slots from self's owned set, lowest first. */
    if (rdmaMigrationGuard(c) != C_OK) return;
    int *chosen = zmalloc((size_t) n_slots * sizeof(int));
    int picked = 0;
    for (int i = 0; i < CLUSTER_SLOTS && picked < n_slots; i++) {
        if (rdmaMigrationOwnsSlot(i)) {
            chosen[picked++] = i;
        }
    }
    if (picked < n_slots) {
        zfree(chosen);
        addReplyErrorFormat(c, "self owns only %d slots, asked for %d", picked, n_slots);
        return;
    }

    /* Look up the outbound link cached by a prior MIGRATE-PREP. */
    char canon_host_buf[64];
    host = rdmaLinkHostCanon(host, canon_host_buf, sizeof(canon_host_buf));
    sds key = sdscatfmt(sdsempty(), "%s:%i", host, port);
    rdmaOutboundLink *L = dictFetchValue(server.rdma_outbound_links, key);
    sdsfree(key);
    if (L == NULL) {
        zfree(chosen);
        addReplyError(c, "no outbound link cached; call RDMA MIGRATE-PREP first");
        return;
    }

    pthread_mutex_lock(&L->mu);

    int n_registered = 0, n_skipped = 0;
    for (int i = 0; i < n_slots; i++) {
        int slot = chosen[i];
        if (L->source_buffers[slot] != NULL) {
            n_skipped++;
            serverLog(LL_NOTICE,
                      "RDMA RESHARD: slot=%d already registered, skipping",
                      slot);
            continue;
        }
        void *staging = zmalloc(RDMAMIG_BLOCK_SIZE_BYTES);
        if (staging == NULL) {
            pthread_mutex_unlock(&L->mu);
            zfree(chosen);
            addReplyError(c, "zmalloc failed for staging buffer");
            return;
        }
        memset(staging, 0, RDMAMIG_BLOCK_SIZE_BYTES);
        struct rdmamig_buffer *rb = rdmamig_buffer_create(
            rdmamig_client_cm_id(L->client),
            staging, RDMAMIG_BLOCK_SIZE_BYTES, 0);
        if (rb == NULL) {
            serverLog(LL_WARNING,
                      "RDMA RESHARD: rdmamig_buffer_create failed for slot=%d",
                      slot);
            zfree(staging);
            pthread_mutex_unlock(&L->mu);
            zfree(chosen);
            addReplyError(c, "rdmamig_buffer_create failed (see server log)");
            return;
        }
        L->source_buffers[slot] = rb;
        n_registered++;
        serverLog(LL_NOTICE,
                  "RDMA RESHARD: registered slot=%d buf=%p rkey=0x%x size=%d",
                  slot, staging, rdmamig_buffer_rkey(rb), RDMAMIG_BLOCK_SIZE_BYTES);
    }

    pthread_mutex_unlock(&L->mu);

    /* Summarise. If the slot list is a contiguous range, render it as A..B;
     * otherwise just give first/last. */
    int first = chosen[0], last = chosen[n_slots - 1];
    int contiguous = (last - first + 1 == n_slots);
    zfree(chosen);

    if (contiguous) {
        addReplyStatusFormat(c,
            "OK %d source blocks registered (slots %d..%d, %d skipped)",
            n_registered, first, last, n_skipped);
    } else {
        addReplyStatusFormat(c,
            "OK %d source blocks registered (slots %d..%d non-contiguous, %d skipped)",
            n_registered, first, last, n_skipped);
    }
}

/* ====================================================================== *
 *  RDMA RESHARD-TRANSFER  (Phase 2: data-plane transfer)
 *
 *  Per-slot pipeline against the N slots a prior RDMA RESHARD registered:
 *    1. Encode the slot's keys into the source's pre-registered staging
 *       buffer (rdmaEncodeSlotEntries, leading u32 entry count).
 *    2. RDMA-WRITE that buffer to the recipient's landing buffer (the
 *       VA/rkey returned by RDMA MIGRATE-PREP).
 *    3. After all N slots are written, send "RDMA DONE-SLOTS <s1>..<sN>"
 *       over the cached hiredis ctrl channel; the recipient applies the
 *       landed bytes into its keyspace via rdmaDoneSlotsCommand.
 *
 *  Precondition: RDMA MIGRATE-PREP (recipient buffers cached in
 *  L->buffers[]) AND RDMA RESHARD (source MRs cached in L->source_buffers[])
 *  must have already run for these slots. Phase 2 does NOT flip slot
 *  ownership — that's Phase 3.
 *
 *  Reply: +OK <n> slots transferred (slots <first>..<last>, bytes B,
 *         errors E, done=<ok|fail>)
 * ====================================================================== */

/* Detached pthread worker that runs the actual RDMA WRITE loop + DONE-SLOTS
 * notification. rdmaReshardTransferCommand replies +OK immediately and this
 * thread does the network-bound work off the main event loop so the source
 * can keep serving traffic. */
struct reshardTransferArgs {
    rdmaOutboundLink *L;
    redisDb *db;
    int *chosen;       /* owned; freed by the worker */
    int n_slots;
};

static void *reshardTransferWorker(void *p) {
    struct reshardTransferArgs *a = (struct reshardTransferArgs *) p;

    pthread_mutex_lock(&a->L->mu);

    size_t total_bytes = 0;
    int errs = 0;
    for (int i = 0; i < a->n_slots; i++) {
        int slot = a->chosen[i];
        char *staging = rdmamig_buffer_data(a->L->source_buffers[slot]);
        uint32_t n_entries = rdmaEncodeSlotEntries(a->db, slot, staging,
                                                   RDMAMIG_BLOCK_SIZE_BYTES);
        rdmaDebugDumpSlotBytes("SRC", slot, staging);
        if (server.rdma_reshard_debug_bytes) {
            r_allocator_log_slot_stats(slot);
            serverLog(LL_NOTICE,
                "RDMA RESHARD-TRANSFER TX (thr): slot=%d n_entries=%u rdma_bytes=%d",
                slot, n_entries, RDMAMIG_BLOCK_SIZE_BYTES);
        }
        int rc = rdmamig_client_post_write(a->L->source_buffers[slot], staging,
                                           a->L->buffers[slot].ptr,
                                           a->L->buffers[slot].rkey,
                                           RDMAMIG_BLOCK_SIZE_BYTES);
        if (rc != 0) {
            errs++;
            serverLog(LL_WARNING,
                "RDMA RESHARD-TRANSFER (thr): slot=%d post_write failed rc=%d", slot, rc);
            continue;
        }
        int wc_rc = rdmamig_client_wait_send(a->L->client);
        if (wc_rc < 0) {
            errs++;
            serverLog(LL_WARNING,
                "RDMA RESHARD-TRANSFER (thr): slot=%d wait_send failed rc=%d", slot, wc_rc);
            continue;
        }
        total_bytes += RDMAMIG_BLOCK_SIZE_BYTES;
        serverLog(LL_NOTICE,
            "RDMA RESHARD-TRANSFER (thr): slot=%d entries=%u bytes=%d rc=0",
            slot, n_entries, RDMAMIG_BLOCK_SIZE_BYTES);
    }

    /* Notify recipient: "RDMA DONE-SLOTS <s1> <s2> ... <sN>". */
    int argc = 2 + a->n_slots;
    const char **argv = zmalloc((size_t) argc * sizeof(*argv));
    size_t *argvlen = zmalloc((size_t) argc * sizeof(*argvlen));
    argv[0] = "RDMA";       argvlen[0] = 4;
    argv[1] = "DONE-SLOTS"; argvlen[1] = 10;
    char (*numbuf)[16] = zmalloc((size_t) a->n_slots * sizeof(*numbuf));
    for (int i = 0; i < a->n_slots; i++) {
        argvlen[2 + i] = (size_t) snprintf(numbuf[i], 16, "%d", a->chosen[i]);
        argv  [2 + i] = numbuf[i];
    }
    redisReply *r = redisCommandArgv(a->L->ctrl, argc, argv, argvlen);
    zfree(argv);
    zfree(argvlen);
    zfree(numbuf);

    if (r == NULL || r->type != REDIS_REPLY_STATUS) {
        serverLog(LL_WARNING,
            "RDMA RESHARD-TRANSFER (thr): DONE-SLOTS reply not OK (data may still have landed)");
    }
    if (r) freeReplyObject(r);

    pthread_mutex_unlock(&a->L->mu);

    int first = a->chosen[0], last = a->chosen[a->n_slots - 1];
    serverLog(LL_NOTICE,
        "RDMA RESHARD-TRANSFER (thr): finished n=%d slots %d..%d bytes=%zu errs=%d",
        a->n_slots, first, last, total_bytes, errs);

    zfree(a->chosen);
    zfree(a);
    return NULL;
}

void rdmaReshardTransferCommand(client *c) {
    if (c->argc != 5) {
        addReplyError(c, "syntax: RDMA RESHARD-TRANSFER recipient-host recipient-port n-slots");
        return;
    }
    const char *host = c->argv[2]->ptr;
    long long port_ll, n_slots_ll;
    if (getLongLongFromObject(c->argv[3], &port_ll) != C_OK ||
        port_ll <= 0 || port_ll > 65535) {
        addReplyError(c, "port out of range");
        return;
    }
    if (getLongLongFromObject(c->argv[4], &n_slots_ll) != C_OK ||
        n_slots_ll <= 0 || n_slots_ll > CLUSTER_SLOTS) {
        addReplyError(c, "n-slots out of range");
        return;
    }
    int port = (int) port_ll;
    int n_slots = (int) n_slots_ll;

    if (rdmaMigrationGuard(c) != C_OK) return;

    char canon_host_buf[64];
    host = rdmaLinkHostCanon(host, canon_host_buf, sizeof(canon_host_buf));
    sds key = sdscatfmt(sdsempty(), "%s:%i", host, port);
    rdmaOutboundLink *L = dictFetchValue(server.rdma_outbound_links, key);
    sdsfree(key);
    if (L == NULL) {
        addReplyError(c, "no outbound link cached; call RDMA MIGRATE-PREP + RDMA RESHARD first");
        return;
    }

    int *chosen = zmalloc((size_t) n_slots * sizeof(int));
    int picked = 0;
    for (int i = 0; i < CLUSTER_SLOTS && picked < n_slots; i++) {
        if (L->source_buffers[i] != NULL) {
            chosen[picked++] = i;
        }
    }
    if (picked < n_slots) {
        zfree(chosen);
        addReplyErrorFormat(c,
            "only %d slots pre-registered on this link, asked for %d; call RDMA RESHARD first",
            picked, n_slots);
        return;
    }

    for (int i = 0; i < n_slots; i++) {
        int slot = chosen[i];
        if (L->source_buffers[slot] == NULL) {
            zfree(chosen);
            addReplyErrorFormat(c, "slot %d not pre-registered; call RDMA RESHARD first", slot);
            return;
        }
        if (L->buffers[slot].ptr == 0) {
            zfree(chosen);
            addReplyErrorFormat(c,
                "slot %d has no recipient landing buffer; call RDMA MIGRATE-PREP first", slot);
            return;
        }
    }

    /* Spawn the detached worker. Main thread returns +OK immediately so the
     * source's event loop is free to serve client traffic (or ASKING reads)
     * during the RDMA-WRITE phase. */
    struct reshardTransferArgs *a = zmalloc(sizeof(*a));
    a->L = L;
    a->db = c->db;
    a->chosen = chosen;        /* worker owns it now */
    a->n_slots = n_slots;

    pthread_t t;
    if (pthread_create(&t, NULL, reshardTransferWorker, a) != 0) {
        zfree(a->chosen);
        zfree(a);
        addReplyError(c, "RESHARD-TRANSFER: pthread_create failed");
        return;
    }
    pthread_detach(t);

    addReplyStatusFormat(c,
        "OK %d slots scheduled (slots %d..%d) — RDMA-WRITE in background",
        n_slots, chosen[0], chosen[n_slots - 1]);
}


/* ====================================================================== *
 *  RDMA RESHARD-FLIP  (v0 — early ownership flip; parallel-reads NOT yet
 *                     implemented, tombstones NOT yet implemented)
 *
 *      RDMA RESHARD-FLIP <recipient-host> <recipient-port> <n-slots>
 *
 *  Source-side. Picks the same N slots a prior RDMA RESHARD registered,
 *  and for each:
 *    1. Locks the slot's r_allocator blocks (makes source-side data
 *       immutable for the upcoming RDMA-WRITE).
 *    2. Tells the recipient to claim ownership via CLUSTER SETSLOT NODE
 *       over the cached hiredis ctrl channel (L->ctrl).
 *    3. Locally releases ownership by calling clusterDelSlot +
 *       clusterAddSlot(recipient_node, slot) directly — bypassing the
 *       official CLUSTER SETSLOT NODE safety check that refuses to give
 *       up a slot while local keys still exist (which is precisely what
 *       this protocol wants: source keeps the keys until RESHARD-TRANSFER
 *       has RDMA-WRITE'd them to the recipient, then the source's copy
 *       becomes stale and can be released).
 *
 *  Known v0 limitations:
 *    - Reads on the recipient for keys not yet RDMA-WRITE'd from the
 *      source return NIL. (Parallel-read fallback is the next iteration.)
 *    - DELETE during the migration window may be resurrected by a later
 *      RDMA-WRITE. (Tombstone tracking is the next iteration.)
 *
 *  Reply: +OK <flipped> slots flipped (slots <first>..<last>)
 * ====================================================================== */

void rdmaReshardFlipCommand(client *c) {
    if (c->argc != 5) {
        addReplyError(c,
            "syntax: RDMA RESHARD-FLIP recipient-host recipient-port n-slots");
        return;
    }
    const char *host = c->argv[2]->ptr;
    long long port_ll, n_slots_ll;
    if (getLongLongFromObject(c->argv[3], &port_ll) != C_OK ||
        port_ll <= 0 || port_ll > 65535) {
        addReplyError(c, "port out of range");
        return;
    }
    if (getLongLongFromObject(c->argv[4], &n_slots_ll) != C_OK ||
        n_slots_ll <= 0 || n_slots_ll > CLUSTER_SLOTS) {
        addReplyError(c, "n-slots out of range");
        return;
    }
    int port = (int) port_ll;
    int n_slots = (int) n_slots_ll;

    if (rdmaMigrationGuard(c) != C_OK) return;

    /* Pick the same N slots as RESHARD: walk self-owned, lowest first. */
    int *chosen = zmalloc((size_t) n_slots * sizeof(int));
    int picked = 0;
    for (int i = 0; i < CLUSTER_SLOTS && picked < n_slots; i++) {
        if (rdmaMigrationOwnsSlot(i)) {
            chosen[picked++] = i;
        }
    }
    if (picked < n_slots) {
        zfree(chosen);
        addReplyErrorFormat(c, "self owns only %d slots, asked for %d",
                            picked, n_slots);
        return;
    }

    char canon_host_buf[64];
    host = rdmaLinkHostCanon(host, canon_host_buf, sizeof(canon_host_buf));
    sds key = sdscatfmt(sdsempty(), "%s:%i", host, port);
    rdmaOutboundLink *L = dictFetchValue(server.rdma_outbound_links, key);
    sdsfree(key);
    if (L == NULL) {
        zfree(chosen);
        addReplyError(c, "no outbound link cached; call RDMA MIGRATE-PREP first");
        return;
    }

    pthread_mutex_lock(&L->mu);

    /* Get the recipient's node id via CLUSTER MYID over the ctrl channel.
     * CLUSTER MYID replies with a bulk string (REDIS_REPLY_STRING). */
    redisReply *r = redisCommand(L->ctrl, "CLUSTER MYID");
    if (r == NULL || r->type != REDIS_REPLY_STRING) {
        pthread_mutex_unlock(&L->mu);
        zfree(chosen);
        addReplyErrorFormat(c,
            "RESHARD-FLIP: CLUSTER MYID failed (type=%d, str=%s)",
            r ? r->type : -1, r ? r->str : "(null)");
        if (r) freeReplyObject(r);
        return;
    }
    /* CLUSTER NAMELEN-byte hex node id. */
    char recipient_id[CLUSTER_NAMELEN + 1];
    if ((int) strlen(r->str) < CLUSTER_NAMELEN) {
        pthread_mutex_unlock(&L->mu);
        zfree(chosen);
        addReplyErrorFormat(c, "RESHARD-FLIP: bad recipient node id: %s", r->str);
        freeReplyObject(r);
        return;
    }
    memcpy(recipient_id, r->str, CLUSTER_NAMELEN);
    recipient_id[CLUSTER_NAMELEN] = '\0';
    freeReplyObject(r);

    /* Look up the local clusterNode * for the recipient. In vanilla cluster
     * mode the recipient is known to us via cluster gossip (it joined via
     * CLUSTER MEET). In AqRaft mode (server.cluster == NULL on the donor),
     * we skip the lookup — the recipient is identified by its host:port
     * endpoint (already in L->host / L->port) for the control plane, and
     * by recipient_id for the RECV-FLIP RPC. The local slot table flip
     * (step 3) is also skipped in AqRaft mode. */
    clusterNode *recipient_node = NULL;
    if (server.cluster != NULL) {
        recipient_node = clusterLookupNode(recipient_id, CLUSTER_NAMELEN);
        if (recipient_node == NULL) {
            pthread_mutex_unlock(&L->mu);
            zfree(chosen);
            addReplyErrorFormat(c,
                "RESHARD-FLIP: recipient %s not in local cluster view "
                "(have you done CLUSTER MEET?)", recipient_id);
            return;
        }
    }

    /* Our own (source's) node id — recipient uses it for SETSLOT IMPORTING.
     * In AqRaft mode synthesize via rdmaMigrationSelfName(). */
    char src_id[CLUSTER_NAMELEN + 1];
    rdmaMigrationSelfName(src_id);

    int flipped = 0;

    /* 1. Lock source blocks for all N slots up-front. */
    for (int i = 0; i < n_slots; i++) {
        r_allocator_lock_slot_blocks(chosen[i]);
    }

    /* 2. Tell recipient to flip its half in a single RDMA RESHARD-RECV-FLIP
     *    call — bypasses the SETSLOT IMPORTING/NODE safety checks that
     *    would otherwise refuse (owner + importing-from) simultaneous
     *    state. This sets importing_slots_from[slot]=<source> AND claims
     *    ownership on the recipient, atomically per slot. */
    {
        /* Build argv: ["RDMA", "RESHARD-RECV-FLIP", <src_id>, <slot1>, ...]. */
        int argc = 3 + n_slots;
        const char **argv = zmalloc((size_t) argc * sizeof(*argv));
        size_t *argvlen = zmalloc((size_t) argc * sizeof(*argvlen));
        argv[0] = "RDMA";               argvlen[0] = 4;
        argv[1] = "RESHARD-RECV-FLIP";  argvlen[1] = 17;
        argv[2] = src_id;               argvlen[2] = CLUSTER_NAMELEN;
        char (*numbuf)[16] = zmalloc((size_t) n_slots * sizeof(*numbuf));
        for (int i = 0; i < n_slots; i++) {
            argvlen[3 + i] = (size_t) snprintf(numbuf[i], 16, "%d", chosen[i]);
            argv  [3 + i] = numbuf[i];
        }
        redisReply *r_recv = redisCommandArgv(L->ctrl, argc, argv, argvlen);
        zfree(argv);
        zfree(argvlen);
        zfree(numbuf);

        if (r_recv == NULL || r_recv->type == REDIS_REPLY_ERROR) {
            pthread_mutex_unlock(&L->mu);
            zfree(chosen);
            addReplyErrorFormat(c,
                "RESHARD-FLIP: recipient RECV-FLIP failed: %s",
                r_recv ? r_recv->str : "no reply");
            if (r_recv) freeReplyObject(r_recv);
            return;
        }
        freeReplyObject(r_recv);
    }

    /* 3. Locally flip ownership for all N slots: clusterDelSlot +
     *    clusterAddSlot bypasses the SETSLOT NODE safety check that
     *    refuses to release a slot while local keys exist. Also set
     *    migrating_slots_to[slot] = recipient_node so the patched
     *    getNodeByQuery on the source recognises v2-active slots and
     *    accepts ASKING reads for them while we still hold the locked
     *    snapshot.
     *
     *    Multi-slot mutation; topology wrlock for the whole loop.
     *
     *    AqRaft note: when server.cluster is NULL (RedisRaft mode), the
     *    slot ownership lives in redisraft's slot-config, not in the
     *    legacy cluster tables. Skip the local flip — redisraft on the
     *    donor will detect the migration via RAFT.SHARDGROUP events and
     *    update its slot map separately. Routing during the migration
     *    window depends on clients honoring MOVED responses correctly
     *    (no ASKING redirect — degraded behavior, acceptable for the
     *    AqRaft phase-1 integration). */
    clusterTopoLockWrite();
    for (int i = 0; i < n_slots; i++) {
        int slot = chosen[i];
        if (server.cluster != NULL) {
            clusterDelSlot(slot);
            clusterAddSlot(recipient_node, slot);
            server.cluster->migrating_slots_to[slot] = recipient_node;
        }
        flipped++;
        serverLog(LL_VERBOSE,
            "RDMA RESHARD-FLIP: slot=%d ownership flipped to %s "
            "(%s)",
            slot, recipient_id,
            server.cluster != NULL ? "source locked, migrating_slots_to set"
                                   : "AqRaft mode: legacy cluster tables skipped");
    }
    clusterTopoUnlock();

    pthread_mutex_unlock(&L->mu);

    int first = chosen[0], last = chosen[n_slots - 1];
    zfree(chosen);
    addReplyStatusFormat(c,
        "OK %d slots flipped (slots %d..%d, flipped %d)",
        n_slots, first, last, flipped);
}


/* ====================================================================== *
 *  RDMA RESHARD-RECV-FLIP  (recipient side, called from source's FLIP)
 *
 *      RDMA RESHARD-RECV-FLIP <source-node-id> <slot> [<slot> ...]
 *
 *  Replaces the SETSLOT IMPORTING + SETSLOT NODE pair the source would
 *  otherwise issue via L->ctrl. Reason: standard CLUSTER SETSLOT NODE on
 *  the recipient clears importing_slots_from[], and re-setting IMPORTING
 *  afterwards is refused with "I'm already the owner" — so the recipient
 *  ends up without the IMPORTING marker that the v2 -ASK-on-miss
 *  predicate in getNodeByQuery() needs.
 *
 *  This command sets state directly, atomically per slot:
 *    1. importing_slots_from[slot] = <source-node>
 *    2. clusterDelSlot(slot) + clusterAddSlot(myself, slot)
 *
 *  Bypasses the standard SETSLOT safety checks because the v2 protocol
 *  explicitly wants the recipient to be in (owns slot + importing-from
 *  source) state — exactly what those checks normally forbid.
 *
 *  Reply: +OK <n> slots flipped on recipient
 * ====================================================================== */

void rdmaReshardRecvFlipCommand(client *c) {
    if (c->argc < 4) {
        addReplyError(c,
            "syntax: RDMA RESHARD-RECV-FLIP source-node-id slot [slot ...]");
        return;
    }
    const char *src_id_str = c->argv[2]->ptr;
    if ((int) strlen(src_id_str) < CLUSTER_NAMELEN) {
        addReplyErrorFormat(c, "RESHARD-RECV-FLIP: bad source node id: %s",
                            src_id_str);
        return;
    }

    /* Recipient mode:
     *   - server.cluster != NULL: vanilla cluster recipient. Take slot
     *     ownership via the legacy cluster tables (clusterDel/AddSlot).
     *   - server.cluster == NULL but rdma-migration-redisraft-mode: AqRaft
     *     redisraft recipient. Slot ownership lives in raft.slot-config
     *     (sg4 owns 0:16383 already); cluster tables don't exist. Skip
     *     the cluster-table mutations and only update the aqueduct
     *     slot-state machine below.
     *   - Neither: error. */
    int aqraft_recipient = (server.cluster == NULL);
    if (aqraft_recipient && !(server.rdma_migration_redisraft_mode &&
                              server.rdma_migration_redisraft_slots != NULL &&
                              sdslen(server.rdma_migration_redisraft_slots) > 0)) {
        addReplyError(c, "cluster mode not enabled on this node");
        return;
    }

    /* In AqRaft, the source is a redisraft donor whose synthesized node id
     * ("AQRAFT_…") is not in this recipient's gossip — clusterLookupNode
     * returns NULL. Two cases:
     *   - src_node != NULL: vanilla→vanilla migration, set the importing_from
     *     marker so the v2 -ASK-on-miss predicate in getNodeByQuery() works.
     *   - src_node == NULL: skip importing_slots_from[] (the ASK-back
     *     redirect for in-flight reads of moved keys is the only thing lost;
     *     misses on the recipient just fall through, and the chain delivers
     *     post-FLIP keys to followers via the chain code separately). */
    clusterNode *src_node = NULL;
    if (!aqraft_recipient) {
        src_node = clusterLookupNode(src_id_str, CLUSTER_NAMELEN);
    }
    int aqraft_src = (src_node == NULL);
    if (aqraft_src && !aqraft_recipient) {
        serverLog(LL_NOTICE,
            "RDMA RESHARD-RECV-FLIP: source %s not in local cluster gossip — "
            "treating as AqRaft donor (skipping importing_slots_from tracking)",
            src_id_str);
    }

    int flipped = 0;
    /* Multi-slot mutation across user-supplied slot list. Topology wrlock
     * for the whole loop; the early-return on bad-slot must drop the lock
     * (pre-existing bug: slots already flipped before the bad one stay
     * flipped — not addressed here). AqRaft recipient: no cluster table,
     * no lock needed. */
    if (!aqraft_recipient) clusterTopoLockWrite();
    for (int j = 3; j < c->argc; j++) {
        long long slot_ll;
        if (getLongLongFromObject(c->argv[j], &slot_ll) != C_OK ||
            slot_ll < 0 || slot_ll >= CLUSTER_SLOTS) {
            if (!aqraft_recipient) clusterTopoUnlock();
            addReplyErrorFormat(c, "RESHARD-RECV-FLIP: bad slot %s",
                                (char *) c->argv[j]->ptr);
            return;
        }
        int slot = (int) slot_ll;

        /* 1. Set importing marker first — the v2 -ASK-on-miss predicate
         *    in getNodeByQuery() keys off getImportingSlotSource(slot).
         *    Skipped in AqRaft mode (src_node == NULL OR recipient is AqRaft).
         * 2. Take ownership of the slot.
         * Both skipped for AqRaft recipient — redisraft already owns this. */
        if (!aqraft_recipient) {
            if (!aqraft_src) {
                server.cluster->importing_slots_from[slot] = src_node;
            }
            clusterDelSlot(slot);
            clusterAddSlot(server.cluster->myself, slot);
        }

        flipped++;

        serverLog(LL_VERBOSE,   /* one line per slot on the main thread: see the summary below */
            "RDMA RESHARD-RECV-FLIP: slot=%d imported from %s, ownership claimed%s",
            slot, src_id_str,
            aqraft_recipient ? " (AqRaft recipient: raft.slot-config owns it)"
                             : (aqraft_src ? " (AqRaft: no ASK fallback)" : ""));
    }
    if (!aqraft_recipient) clusterTopoUnlock();

    /* Aqueduct slot-state: recipient now owns the slots cleanly, clear
     * MIGRATING and return to STABLE. (Originally we tried deferring this
     * to BACKPATCH_DONE; that exposed a concurrent-mutation issue between
     * the backpatch worker and main-thread Path B wraps, so we keep the
     * transition here at RECV-FLIP and rely on donor's STABLE-at-DONE to
     * shift traffic to the recipient after migration completes.) */
    for (int j = 3; j < c->argc; j++) {
        long long slot_ll;
        if (getLongLongFromObject(c->argv[j], &slot_ll) != C_OK) continue;
        if (slot_ll < 0 || slot_ll >= CLUSTER_SLOTS) continue;
        slotMigStateSet((int) slot_ll, SLOT_STATE_STABLE, NULL);
    }

    /* Under the early-FLIP ordering, RECV-FLIP fires BEFORE backpatch has even
     * started — so the databasesCron gate (recipient_backpatch_in_progress) is
     * NOT decremented here. The decrement now lives at the BACKPATCH_DONE
     * transition sites (chunked-fallback inline, pool-worker path), so the
     * gate stays held until backpatch genuinely finishes. */

    addReplyStatusFormat(c, "OK %d slots flipped on recipient", flipped);
}


/* ======================================================================== *
 *                                                                          *
 *  RDMA MIGRATE — single autonomous-thread migration                       *
 *                                                                          *
 *  Replaces the four-command Ansible-driven sequence (MIGRATE-PREP →       *
 *  RESHARD → RESHARD-FLIP → RESHARD-TRANSFER) with a single command that       *
 *  spawns a detached worker thread to walk the full pipeline off the       *
 *  event loop.                                                             *
 *                                                                          *
 *      RDMA MIGRATE  <recipient-host> <recipient-port> <n-slots>           *
 *      RDMA MIGRATE-STATUS [migration_id]                                  *
 *                                                                          *
 *  Lock ordering inside the worker:                                        *
 *      mig->mu  <  L->mu  <  cluster_topology_lock  <  slot_locks[S]       *
 *                                                                          *
 *  Stale legacy commands (MIGRATE-PREP / RESHARD / RESHARD-FLIP /          *
 *  RESHARD-TRANSFER) remain available, calling shared helpers below.           *
 * ======================================================================== */

#include "cluster_legacy.h"  /* for clusterState slot_locks + clusterAddSlot/Del proto */

/* Phase 4d: TLS flag — see cluster.h. Default 0 on every thread, set to 1
 * by recipientBackpatchThreadMain while it holds clusterSlotLockWrite(s). */
__thread int cluster_slot_lock_held_by_thread = 0;

/* ---- helpers (shared by the legacy command handlers above and the new
 *      autonomous worker below) ---------------------------------------- */

/* ====================================================================== *
 *  Phase 4d callback-RPC: source-side pendingRegistration table.
 *
 *  Source's PREP step sends `RDMA REGISTER-BLOCK-SLOTS <register_id> ...`
 *  to the recipient, then waits (on a condvar) for the recipient to dial
 *  back with `RDMA REGISTER-RESULT <register_id> <status> <payload>`.
 *  Source's main thread receives that RPC (rdmaRegisterResultCommand),
 *  looks up the table entry by register_id, copies the payload, and
 *  signals the condvar. The PREP-thread wakes, parses the payload into
 *  L->buffers[], frees the entry. */
/* AqRaft S1: is the recipient at "host:port" still answering on its TCP port?
 * Fresh short-timeout connection (thread-safe; does not touch the link's ctrl). */
static int rdmaRecipientAlive(const char *addr) {
    char host[256]; int port = 0;
    const char *colon = addr ? strrchr(addr, ':') : NULL;
    if (colon == NULL || (size_t) (colon - addr) >= sizeof(host)) return 1;   /* unknown: don't fail */
    memcpy(host, addr, (size_t) (colon - addr)); host[colon - addr] = '\0';
    port = atoi(colon + 1);
    struct timeval tv = { 0, 500000 };
    redisContext *ctx = redisConnectWithTimeout(host, port, tv);
    if (ctx == NULL) return 0;
    if (ctx->err) { redisFree(ctx); return 0; }
    redisSetTimeout(ctx, tv);
    redisReply *r = redisCommand(ctx, "PING");
    int ok = (r != NULL && r->type != REDIS_REPLY_ERROR);
    if (r) freeReplyObject(r);
    redisFree(ctx);
    return ok;
}

typedef struct pendingRegistration {
    int               done;
    int               error;
    sds               err_msg;          /* set when error==1 */
    rdmaRemoteBufferInfo *payload;      /* len total_buffers (worker fills) */
    int               total_buffers;
    pthread_mutex_t   mu;
    pthread_cond_t    cond;
} pendingRegistration;

/* Custom dictType for pending_registrations: sds keys (we free them via
 * sdsfree on remove), opaque pointer values (caller owns the lifetime —
 * dict NEVER auto-frees them). Using a stock dictType with dictVanillaFree
 * as the val destructor would cause a use-after-free when dictDelete frees
 * `p` while the worker thread still holds a pointer to it. */
/* Prototypes: live in server.h but include guard ordering means we declare
 * them locally to keep this section self-contained. */
uint64_t dictSdsCaseHash(const void *key);
int dictSdsKeyCaseCompare(dictCmpCache *cache, const void *key1, const void *key2);
void dictSdsDestructor(dict *d, void *val);

static dictType pendingRegistrationsDictType = {
    dictSdsCaseHash,
    NULL,                       /* key dup */
    NULL,                       /* val dup */
    dictSdsKeyCaseCompare,
    dictSdsDestructor,          /* key destructor frees the sds */
    NULL,                       /* val destructor — caller frees p */
    NULL
};

static dict *pending_registrations = NULL;
static pthread_mutex_t pending_registrations_mu = PTHREAD_MUTEX_INITIALIZER;
static _Atomic long long register_id_counter = 0;

static void pendingRegistrationsInit(void) {
    if (pending_registrations == NULL) {
        pending_registrations = dictCreate(&pendingRegistrationsDictType);
    }
}

/* Source-side: receive the recipient's callback delivery of the registration
 * result. Looks up the pending entry by register_id, copies payload, signals
 * the waiting PREP-helper. */
void rdmaRegisterResultCommand(client *c) {
    if (c->argc != 5) {
        addReplyError(c,
            "syntax: RDMA REGISTER-RESULT register_id status payload");
        return;
    }
    sds reg_id = c->argv[2]->ptr;
    sds status = c->argv[3]->ptr;
    robj *payload_obj = c->argv[4];
    size_t payload_len = sdslen(payload_obj->ptr);

    pendingRegistrationsInit();

    pthread_mutex_lock(&pending_registrations_mu);
    pendingRegistration *p = dictFetchValue(pending_registrations, reg_id);
    pthread_mutex_unlock(&pending_registrations_mu);
    if (p == NULL) {
        addReplyErrorFormat(c, "unknown register_id: %s", reg_id);
        return;
    }

    pthread_mutex_lock(&p->mu);
    if (strcmp(status, "OK") == 0) {
        if (payload_len % sizeof(rdmaRemoteBufferInfo) != 0) {
            p->error = 1;
            p->err_msg = sdscatfmt(sdsempty(),
                "REGISTER-RESULT payload len %U not a multiple of tuple size %U",
                (uint64_t) payload_len, (uint64_t) sizeof(rdmaRemoteBufferInfo));
        } else {
            p->total_buffers = (int) (payload_len / sizeof(rdmaRemoteBufferInfo));
            p->payload = zmalloc(payload_len);
            memcpy(p->payload, payload_obj->ptr, payload_len);
        }
    } else {
        /* Recipient reported an error. */
        p->error = 1;
        p->err_msg = sdsnew(status);
    }
    p->done = 1;
    pthread_cond_signal(&p->cond);
    pthread_mutex_unlock(&p->mu);

    serverLog(LL_NOTICE,
        "RDMA REGISTER-RESULT: register_id=%s received (%zu bytes, status=%s)",
        reg_id, payload_len, status);
    addReply(c, shared.ok);
}

/* PREP-helper: REGISTER-BLOCK-SLOTS RPC over L->ctrl, fills L->buffers[slot].
 * Phase 4d callback-RPC variant: the recipient replies +OK immediately to
 * the REGISTER-BLOCK-SLOTS RPC and dials back later with REGISTER-RESULT.
 * This helper allocates a pendingRegistration, sends the request with
 * call-back coordinates, then condvar-waits for the result. The waiting
 * happens on the migration worker thread — source's main event loop stays
 * free to serve YCSB throughout. */
static int rdmaMigratePrepHelper(rdmaOutboundLink *L,
                                  const int *slots, int n_slots,
                                  sds *err_out) {
    pendingRegistrationsInit();

    /* Build a unique register_id for the callback-RPC correlation. */
    long long counter = atomic_fetch_add_explicit(&register_id_counter, 1,
                                                  memory_order_relaxed);
    char register_id[64];
    snprintf(register_id, sizeof(register_id), "%d-%lld",
             (int) getpid(), counter);

    /* Allocate the pending entry + register it. */
    pendingRegistration *p = zmalloc(sizeof(*p));
    p->done = 0;
    p->error = 0;
    p->err_msg = NULL;
    p->payload = NULL;
    p->total_buffers = 0;
    pthread_mutex_init(&p->mu, NULL);
    pthread_cond_init(&p->cond, NULL);

    sds key = sdsnew(register_id);
    pthread_mutex_lock(&pending_registrations_mu);
    dictReplace(pending_registrations, key, p);
    pthread_mutex_unlock(&pending_registrations_mu);

    /* Figure out which host:port the recipient should call back.
     * Priority order:
     *   1. server.cluster->myself->ip (vanilla cluster)
     *   2. gethostname() (AqRaft mode where server.cluster is NULL — hostname
     *      resolves to the donor's actual address on cloudlab/LAN setups).
     *   3. "127.0.0.1" last-resort fallback (forces recipient to dial itself,
     *      which is the bug that breaks REGISTER-RESULT in AqRaft mode). */
    char src_host_buf[256];
    const char *src_host;
    if (server.cluster && server.cluster->myself &&
        server.cluster->myself->ip[0]) {
        src_host = server.cluster->myself->ip;
    } else if (gethostname(src_host_buf, sizeof(src_host_buf)) == 0) {
        src_host_buf[sizeof(src_host_buf) - 1] = '\0';
        src_host = src_host_buf;
    } else {
        src_host = "127.0.0.1";
    }
    int src_port = (int) server.port;

    /* Zero-copy multi-block: compute the REAL number of live r_allocator blocks
     * per slot (was hardcoded 1, which dropped every block beyond [0] — a ~5%
     * multi-block key shortfall). The recipient sizes its landing pool to
     * sum(nblocks) and returns sum(nblocks) (VA,rkey) tuples in slot-asc /
     * block-asc order. Enumerate under the slot's allocator mutex (race-safe
     * count-then-walk; not lock_slot_blocks — no freezing here). An empty slot
     * still preps 1 landing block (matches the legacy always-1 behaviour). */
    int *nblocks_for_slot = zmalloc((size_t) n_slots * sizeof(int));
    int total_blocks_req = 0;
    for (int i = 0; i < n_slots; i++) {
        r_allocator_lock_slot(slots[i]);
        int nb = 0;
        char **blks = r_allocator_get_block_buffers_for_slot(slots[i], &nb);
        if (blks) zfree(blks);
        r_allocator_unlock_slot(slots[i]);
        if (nb < 1) nb = 1;
        nblocks_for_slot[i] = nb;
        total_blocks_req += nb;
    }

    pthread_mutex_lock(&L->mu);

    /* Build the wire command:
     *   RDMA REGISTER-BLOCK-SLOTS <register_id> <src-host> <src-port>
     *                             SLOTS <slot> <nblocks> ... */
    int argc = 6 + 2 * n_slots;
    const char **argv = zmalloc((size_t) argc * sizeof(*argv));
    size_t *argvlen = zmalloc((size_t) argc * sizeof(*argvlen));
    char src_port_buf[16];
    snprintf(src_port_buf, sizeof(src_port_buf), "%d", src_port);
    argv[0] = "RDMA";                       argvlen[0] = 4;
    argv[1] = "REGISTER-BLOCK-SLOTS";       argvlen[1] = 20;
    argv[2] = register_id;                  argvlen[2] = strlen(register_id);
    argv[3] = src_host;                     argvlen[3] = strlen(src_host);
    argv[4] = src_port_buf;                 argvlen[4] = strlen(src_port_buf);
    argv[5] = "SLOTS";                      argvlen[5] = 5;

    char (*numbuf)[16] = zmalloc((size_t)(2 * n_slots) * sizeof(*numbuf));
    for (int i = 0; i < n_slots; i++) {
        argvlen[6 + 2*i]     = (size_t) snprintf(numbuf[2*i],     16, "%d", slots[i]);
        argv  [6 + 2*i]      = numbuf[2*i];
        argvlen[6 + 2*i + 1] = (size_t) snprintf(numbuf[2*i + 1], 16, "%d", nblocks_for_slot[i]);
        argv  [6 + 2*i + 1]  = numbuf[2*i + 1];
    }
    redisReply *r = redisCommandArgv(L->ctrl, argc, argv, argvlen);
    zfree(argv);
    zfree(argvlen);
    zfree(numbuf);

    if (r == NULL || r->type != REDIS_REPLY_STATUS) {
        const char *type_name =
            r == NULL                           ? "NULL"    :
            r->type == REDIS_REPLY_ERROR        ? "ERROR"   :
                                                   "other";
        const char *body = (r && r->str) ? r->str : "(no body)";
        const char *ctxerr = (L->ctrl && L->ctrl->errstr[0]) ? L->ctrl->errstr : "(no ctxerr)";
        if (err_out) *err_out = sdscatfmt(sdsempty(),
            "REGISTER-BLOCK-SLOTS dispatch failed (type=%s body=\"%s\" ctxerr=\"%s\")",
            type_name, body, ctxerr);
        if (r) freeReplyObject(r);
        pthread_mutex_unlock(&L->mu);
        /* Drop the pending entry. */
        pthread_mutex_lock(&pending_registrations_mu);
        dictDelete(pending_registrations, key);
        pthread_mutex_unlock(&pending_registrations_mu);
        pthread_mutex_destroy(&p->mu);
        pthread_cond_destroy(&p->cond);
        zfree(p);
        zfree(nblocks_for_slot);
        return -1;
    }
    freeReplyObject(r);
    pthread_mutex_unlock(&L->mu);

    /* Wait on the condvar — release the main thread fully; only this worker
     * thread sleeps. The recipient's worker will dial back to our main port
     * via RDMA REGISTER-RESULT, which signals p->cond from
     * rdmaRegisterResultCommand. */
    serverLog(LL_NOTICE,
        "RDMA REGISTER-BLOCK-SLOTS: dispatched register_id=%s, waiting for callback...",
        register_id);
    /* AqRaft S1: bounded wait. The callback only comes if the recipient survives
     * until its dial-back; a recipient-leader crash in this window used to block
     * this worker forever (state stuck at PREP, never FAILED), so nothing could
     * re-drive the session to the promoted sg4 leader. Wake every second; after
     * 3 s probe the recipient's TCP port with PING, and give up after 2 failed
     * probes in a row (or a 120 s ceiling). A normal registration takes ~6 s. */
    pthread_mutex_lock(&p->mu);
    long long reg_wait_t0 = mstime();
    int reg_probe_fails = 0, reg_abandoned = 0;
    while (!p->done) {
        struct timespec ts;
        clock_gettime(CLOCK_REALTIME, &ts);
        ts.tv_sec += 1;
        pthread_cond_timedwait(&p->cond, &p->mu, &ts);
        if (p->done) break;
        long long waited = mstime() - reg_wait_t0;
        if (waited < 3000) continue;
        pthread_mutex_unlock(&p->mu);
        int alive = rdmaRecipientAlive(L->addr);
        pthread_mutex_lock(&p->mu);
        if (p->done) break;
        reg_probe_fails = alive ? 0 : reg_probe_fails + 1;
        if (reg_probe_fails >= 2 || waited >= 120000) {
            reg_abandoned = 1;
            break;
        }
    }
    if (reg_abandoned) {
        pthread_mutex_unlock(&p->mu);
        /* Unpublish p so a late callback finds nothing. Do NOT free it: a callback
         * that fetched p just before this delete may still lock p->mu. Leaking one
         * small struct on this failure path is the safe trade. */
        pthread_mutex_lock(&pending_registrations_mu);
        dictDelete(pending_registrations, key);
        pthread_mutex_unlock(&pending_registrations_mu);
        serverLog(LL_WARNING,
            "RDMA REGISTER-BLOCK-SLOTS: register_id=%s abandoned after %lld ms — recipient %s "
            "unreachable (failing this migration so it can be re-driven to the current leader)",
            register_id, mstime() - reg_wait_t0, L->addr);
        if (err_out) *err_out = sdscatprintf(sdsempty(),
            "recipient %s unreachable while waiting for REGISTER-RESULT", L->addr);
        zfree(nblocks_for_slot);
        return -1;
    }
    int got_error = p->error;
    sds err_copy = p->err_msg ? sdsdup(p->err_msg) : NULL;
    int total = p->total_buffers;
    rdmaRemoteBufferInfo *buf_copy = NULL;
    if (!got_error && p->payload) {
        size_t bytes = (size_t) total * sizeof(rdmaRemoteBufferInfo);
        buf_copy = zmalloc(bytes);
        memcpy(buf_copy, p->payload, bytes);
    }
    pthread_mutex_unlock(&p->mu);

    /* Remove from the dict first (key is freed by dictDelete via the
     * key destructor; val destructor is NULL so `p` is NOT touched). */
    pthread_mutex_lock(&pending_registrations_mu);
    dictDelete(pending_registrations, key);
    pthread_mutex_unlock(&pending_registrations_mu);

    /* Now safely free p's owned memory + p itself. */
    if (p->payload) zfree(p->payload);
    if (p->err_msg) sdsfree(p->err_msg);
    pthread_mutex_destroy(&p->mu);
    pthread_cond_destroy(&p->cond);
    zfree(p);

    if (got_error) {
        if (err_out) *err_out = err_copy ? err_copy : sdsnew("REGISTER-RESULT: error");
        if (buf_copy) zfree(buf_copy);
        zfree(nblocks_for_slot);
        return -1;
    }
    if (total != total_blocks_req) {
        if (err_out) *err_out = sdscatfmt(sdsempty(),
            "REGISTER-RESULT: got %i tuples, expected %i (sum of per-slot nblocks)",
            total, total_blocks_req);
        if (buf_copy) zfree(buf_copy);
        if (err_copy) sdsfree(err_copy);
        zfree(nblocks_for_slot);
        return -1;
    }

    /* Slice the reply (slot-asc / block-asc) into per-slot landing vectors.
     * block_buffers[slot][k] is the recipient landing buffer for donor block k;
     * buffers[slot] mirrors block 0 so all legacy block-0 readers + the
     * buffers[slot].ptr==0 "not-prepped" marker keep working. */
    pthread_mutex_lock(&L->mu);
    int off = 0;
    for (int i = 0; i < n_slots; i++) {
        int slot = slots[i];
        int nb = nblocks_for_slot[i];
        if (L->block_buffers[slot]) zfree(L->block_buffers[slot]);
        L->block_buffers[slot] = zmalloc((size_t) nb * sizeof(rdmaRemoteBufferInfo));
        for (int k = 0; k < nb; k++) {
            L->block_buffers[slot][k] = buf_copy[off + k];
        }
        L->n_block_buffers[slot] = nb;
        L->buffers[slot] = buf_copy[off];   /* block-0 mirror */
        off += nb;
    }
    pthread_mutex_unlock(&L->mu);
    zfree(buf_copy);
    zfree(nblocks_for_slot);
    if (err_copy) sdsfree(err_copy);
    return 0;
}

/* AqRaft startup pre-registration of the donor source big-MR pool
 * (--rdma-src-prereg-slots N).
 *
 * Registering the pool lazily (MIGRATE-WARM / REGISTERING) mmaps a fresh
 * multi-GB region and ibv_reg_mr faults in, zeroes and pins every page while
 * the donor leader is serving clients: throughput drops for ~7 s just before
 * each migration, even though the registration runs off the main thread.
 *
 * Instead, at startup (no client traffic yet) a background thread creates a
 * keeper cm_id bound to the local RDMA address -- which pins librdmacm's shared
 * per-device PD for the process lifetime -- and registers an N x 2 MiB pool on
 * that PD with MAP_POPULATE. Every later rdma_create_ep(pd=NULL) link on the
 * same device gets the same PD, so the first link that needs a source pool
 * adopts this one (no mmap, no ibv_reg_mr). A second link, a link on another
 * PD, a larger request, or a request that arrives before the pool is ready
 * falls back to the lazy path. The pool is never freed (as with lazy pools). */
enum { SRC_PREREG_OFF = 0, SRC_PREREG_BUSY, SRC_PREREG_READY, SRC_PREREG_CLAIMED, SRC_PREREG_FAILED };
static _Atomic int g_src_prereg_state = SRC_PREREG_OFF;
static struct rdma_cm_id *g_src_prereg_keeper = NULL;
static void *g_src_prereg_pool = NULL;
static size_t g_src_prereg_bytes = 0;
static struct rdmamig_buffer *g_src_prereg_parent = NULL;
/* The link that currently holds the startup pool (SRC_PREREG_CLAIMED). */
static rdmaOutboundLink *g_src_prereg_owner = NULL;

#define LP_PREREG_BUCKET 512   /* must equal LP_BLOCK_BUCKET in registerWorkerThread */

/* One keeper cm_id per process, shared by every startup pre-registration: it pins
 * the RDMA device's shared PD (the one every rdma_create_ep(pd=NULL) link and every
 * accepted donor connection on that device gets) for the process lifetime. */
static struct rdma_cm_id *g_prereg_keeper = NULL;
static pthread_mutex_t g_prereg_keeper_mu = PTHREAD_MUTEX_INITIALIZER;
static struct rdma_cm_id *rdmaPreregKeeper(void) {
    pthread_mutex_lock(&g_prereg_keeper_mu);
    if (g_prereg_keeper == NULL)
        g_prereg_keeper = rdmamig_keeper_create(server.rdma_src_prereg_bind);
    struct rdma_cm_id *k = g_prereg_keeper;
    pthread_mutex_unlock(&g_prereg_keeper_mu);
    return k;
}

struct rdma_cm_id *rdmaPreregKeeperGet(void) { return rdmaPreregKeeper(); }

static void *rdmaSrcPreregThreadMain(void *arg) {
    UNUSED(arg);
    long long t0 = ustime();
    size_t bytes = (size_t) server.rdma_src_prereg_slots * (size_t) RDMAMIG_BLOCK_SIZE_BYTES;
    struct rdma_cm_id *keeper = rdmaPreregKeeper();
    if (keeper == NULL) {
        serverLog(LL_WARNING, "RDMA SRC-PREREG: no RDMA device found for the keeper cm_id; "
                  "source pool will be registered lazily");
        atomic_store(&g_src_prereg_state, SRC_PREREG_FAILED);
        return NULL;
    }
    void *pool = mmap(NULL, bytes, PROT_READ | PROT_WRITE,
                      MAP_ANONYMOUS | MAP_PRIVATE | MAP_POPULATE, -1, 0);
    if (pool == MAP_FAILED) {
        serverLog(LL_WARNING, "RDMA SRC-PREREG: mmap(%zu) failed: %s; source pool will be "
                  "registered lazily", bytes, strerror(errno));
        atomic_store(&g_src_prereg_state, SRC_PREREG_FAILED);
        return NULL;
    }
    long long t_map = ustime();
    struct rdmamig_buffer *parent = rdmamig_buffer_create(keeper, (char *) pool, bytes, 0);
    if (parent == NULL) {
        munmap(pool, bytes);
        serverLog(LL_WARNING, "RDMA SRC-PREREG: ibv_reg_mr(%zu) failed; source pool will be "
                  "registered lazily", bytes);
        atomic_store(&g_src_prereg_state, SRC_PREREG_FAILED);
        return NULL;
    }
    g_src_prereg_keeper = keeper;
    g_src_prereg_pool   = pool;
    g_src_prereg_bytes  = bytes;
    g_src_prereg_parent = parent;
    atomic_store(&g_src_prereg_state, SRC_PREREG_READY);   /* publishes the fields above */
    serverLog(LL_NOTICE, "RDMA SRC-PREREG: source pool ready base=%p bytes=%zu blocks=%d "
              "rkey=0x%x pd=%p (mmap+populate %lld ms, ibv_reg_mr %lld ms) [startup, off-main]",
              pool, bytes, server.rdma_src_prereg_slots, rdmamig_buffer_rkey(parent),
              rdmamig_cm_pd(keeper), (t_map - t0) / 1000, (ustime() - t_map) / 1000);
    return NULL;
}

void rdmaSrcPreregStart(void) {
    if (server.rdma_src_prereg_slots <= 0) return;
    atomic_store(&g_src_prereg_state, SRC_PREREG_BUSY);
    pthread_attr_t attr;
    pthread_t tid;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    if (pthread_create(&tid, &attr, rdmaSrcPreregThreadMain, NULL) != 0) {
        serverLog(LL_WARNING, "RDMA SRC-PREREG: pthread_create failed; source pool will be "
                  "registered lazily");
        atomic_store(&g_src_prereg_state, SRC_PREREG_FAILED);
    } else {
        serverLog(LL_NOTICE, "RDMA SRC-PREREG: registering %d x 2 MiB source blocks in the "
                  "background", server.rdma_src_prereg_slots);
    }
    pthread_attr_destroy(&attr);
}

/* AqRaft recipient landing-ring pre-registration (--rdma-landing-prereg-pools N
 * --rdma-landing-prereg-slots S). The recipient's first REGISTER-BLOCK-SLOTS used to
 * create the whole landing ring (8 x ~3.3 GB mmap + ibv_reg_mr, ~6.9 s) inside the
 * first donor's PREP, and CHAIN-WARM could not register the ring's forward twins
 * because the ring did not exist yet, so they were registered under g_lp_mu during
 * the migration (a later donor's REGISTER then waited on the lock, ~0.9 s). Register
 * N ring pools at startup on the device's shared PD instead, sized exactly like
 * registerWorkerThread sizes them for S slots; registerWorkerThread then finds them
 * (same PD, big enough) and CHAIN-WARM registers their twins before the window. */
static void *rdmaLandingPreregThreadMain(void *arg) {
    UNUSED(arg);
    struct rdma_cm_id *keeper = rdmaPreregKeeper();
    if (keeper == NULL) {
        serverLog(LL_WARNING, "RDMA LANDING-PREREG: no RDMA device for the keeper cm_id; "
                  "landing pools will be registered lazily");
        return NULL;
    }
    const size_t stride = r_allocator_block_stride_bytes();
    size_t blocks = (size_t) server.rdma_landing_prereg_slots + 2;   /* a few slots carry a 2nd block */
    size_t bucketed = ((blocks + LP_PREREG_BUCKET - 1) / LP_PREREG_BUCKET) * LP_PREREG_BUCKET;
    size_t alloc_bytes = (bucketed + 32) * stride;
    void *pd = rdmamig_cm_pd(keeper);
    int n = server.rdma_landing_prereg_pools;
    if (n > N_LANDING_POOLS) n = N_LANDING_POOLS;
    long long t0 = ustime();
    for (int i = 0; i < n; i++) {
        void *np = mmap(NULL, alloc_bytes, PROT_READ | PROT_WRITE,
                        MAP_ANONYMOUS | MAP_PRIVATE | MAP_POPULATE, -1, 0);
        if (np == MAP_FAILED) {
            serverLog(LL_WARNING, "RDMA LANDING-PREREG: mmap(%zu) failed: %s", alloc_bytes, strerror(errno));
            return NULL;
        }
        struct rdmamig_buffer *nb = rdmamig_buffer_create(keeper, (char *) np, alloc_bytes, 0);
        if (nb == NULL) {
            munmap(np, alloc_bytes);
            serverLog(LL_WARNING, "RDMA LANDING-PREREG: ibv_reg_mr(%zu) failed (RLIMIT_MEMLOCK?)", alloc_bytes);
            return NULL;
        }
        pthread_mutex_lock(&g_lp_mu);
        if (g_lp_pool[i] == NULL) {
            g_lp_pool[i] = np; g_lp_buf[i] = nb; g_lp_bytes[i] = alloc_bytes;
            g_lp_pd[i] = pd; g_lp_free[i] = 1;
            g_lp_fwd_buf[i] = NULL; g_lp_fwd_cm[i] = NULL;
        }
        pthread_mutex_unlock(&g_lp_mu);
    }
    serverLog(LL_NOTICE, "RDMA LANDING-PREREG: %d landing pools ready (%zu B each, %zu blocks, pd=%p) "
              "in %lld ms [startup, off-main]", n, alloc_bytes, bucketed + 32, pd, (ustime() - t0) / 1000);
    return NULL;
}

void rdmaLandingPreregStart(void) {
    if (server.rdma_landing_prereg_pools <= 0 || server.rdma_landing_prereg_slots <= 0) return;
    pthread_attr_t attr;
    pthread_t tid;
    pthread_attr_init(&attr);
    pthread_attr_setdetachstate(&attr, PTHREAD_CREATE_DETACHED);
    if (pthread_create(&tid, &attr, rdmaLandingPreregThreadMain, NULL) != 0)
        serverLog(LL_WARNING, "RDMA LANDING-PREREG: pthread_create failed; pools registered lazily");
    pthread_attr_destroy(&attr);
}

/* Hand the startup pool to link L if it fits and shares L's PD. Caller holds L->mu. */
static int rdmaSrcPreregAdopt(rdmaOutboundLink *L, int n_slots) {
    int st = atomic_load(&g_src_prereg_state);
    if (st == SRC_PREREG_OFF || st == SRC_PREREG_FAILED) return 0;
    if (st == SRC_PREREG_BUSY) {
        serverLog(LL_WARNING, "RDMA SRC-PREREG: startup pool not ready yet; registering lazily");
        return 0;
    }
    if (st == SRC_PREREG_CLAIMED) {
        /* Another link owns it. A donor migrates to one recipient group at a
         * time, so a migration on a NEW link (the group's leader changed between
         * two rounds) means the owner is the link to the previous leader. Left
         * there, every remaining round mmapped and registered a pool of its own
         * inside the round, after the writes of its slots had been redirected:
         * 0.5-1.0 s per round (3 -> 6 S1/S9, 2026-10-04). Take the pool over if
         * the owner is idle (TRANSFER and REGISTER hold its mutex). */
        rdmaOutboundLink *o = g_src_prereg_owner;
        if (o == NULL || o == L || pthread_mutex_trylock(&o->mu) != 0) return 0;
        int mine = (g_src_prereg_pool != NULL && o->src_mr_pool == g_src_prereg_pool);
        if (mine) {
            o->src_mr_pool = NULL;
            o->src_mr_pool_bytes = 0;
            o->src_mr_parent = NULL;
            o->src_mr_used_blocks = 0;
            memset(o->source_buffers, 0, sizeof(o->source_buffers));
            if (o->prepared_slot) memset(o->prepared_slot, 0, CLUSTER_SLOTS);
            g_src_prereg_owner = NULL;
            atomic_store(&g_src_prereg_state, SRC_PREREG_READY);
            serverLog(LL_NOTICE, "RDMA SRC-PREREG: startup source pool taken over from the idle link "
                      "to %s", o->addr ? o->addr : "?");
        }
        pthread_mutex_unlock(&o->mu);
        if (!mine) return 0;
    }
    size_t need = (size_t) n_slots * (size_t) RDMAMIG_BLOCK_SIZE_BYTES;
    void *link_pd = rdmamig_cm_pd(rdmamig_client_cm_id(L->client));
    if (link_pd != rdmamig_cm_pd(g_src_prereg_keeper) || need > g_src_prereg_bytes) {
        serverLog(LL_WARNING, "RDMA SRC-PREREG: startup pool not usable for this link "
                  "(link pd=%p pool pd=%p, need %zu B, have %zu B); registering lazily",
                  link_pd, rdmamig_cm_pd(g_src_prereg_keeper), need, g_src_prereg_bytes);
        return 0;
    }
    int expected = SRC_PREREG_READY;
    if (!atomic_compare_exchange_strong(&g_src_prereg_state, &expected, SRC_PREREG_CLAIMED))
        return 0;
    L->src_mr_pool        = g_src_prereg_pool;
    L->src_mr_pool_bytes  = g_src_prereg_bytes;
    L->src_mr_parent      = g_src_prereg_parent;
    L->src_mr_used_blocks = 0;
    g_src_prereg_owner    = L;
    serverLog(LL_NOTICE, "RDMA RESHARD: adopted startup-registered source pool base=%p "
              "bytes=%zu blocks=%zu (skipped mmap + ibv_reg_mr) [AqRaft SRC-PREREG]",
              g_src_prereg_pool, g_src_prereg_bytes,
              g_src_prereg_bytes / (size_t) RDMAMIG_BLOCK_SIZE_BYTES);
    return 1;
}

/* REGISTER-helper: the hot ibv_reg_mr loop. Mirrors rdmaReshardCommand's
 * inline body (lines ~883-923). `progress` is bumped under L->mu each time
 * a slot is registered, so RDMA MIGRATE-STATUS can read progress without
 * waiting for the worker to finish. */
static int rdmaReshardRegisterHelper(rdmaOutboundLink *L,
                                      const int *chosen, int n_slots,
                                      int *progress, sds *err_out) {
    pthread_mutex_lock(&L->mu);

    /* AqRaft Stage 5 (donor big-MR): the old path did one zmalloc(2MiB) + one
     * ibv_reg_mr PER SLOT — ~23ms/slot, ~16s for 683 slots, which the
     * critical-path trace identified as THE dominant migration cost. Instead,
     * register ONE contiguous pool with a SINGLE ibv_reg_mr the first time this
     * link needs source buffers, and hand each slot a lightweight VIEW into it
     * (shares the one MR's lkey; RDMA permits any VA inside the registered
     * range). The pool persists on the link and is reused across rounds, so
     * round 2+ pay zero registration. Mirrors the recipient's big-MR PREP
     * ("replaces N ibv_reg_mr ioctls with 1"). */
    if (L->src_mr_pool == NULL && !rdmaSrcPreregAdopt(L, n_slots)) {
        size_t stride   = (size_t) RDMAMIG_BLOCK_SIZE_BYTES;
        /* Size the pool for the whole keyspace band this link can migrate so it
         * never needs re-registration across rounds. n_slots for the first
         * round is the migrating band; round up to CLUSTER_SLOTS would be huge,
         * so size to the first call's n_slots with modest headroom (x2, capped
         * at CLUSTER_SLOTS). */
        int cap_blocks  = n_slots * 2;
        if (cap_blocks > CLUSTER_SLOTS) cap_blocks = CLUSTER_SLOTS;
        if (cap_blocks < n_slots)       cap_blocks = n_slots;
        size_t pool_bytes = (size_t) cap_blocks * stride;
        void *pool = mmap(NULL, pool_bytes, PROT_READ | PROT_WRITE,
                          MAP_ANONYMOUS | MAP_PRIVATE, -1, 0);
        if (pool == MAP_FAILED) {
            pthread_mutex_unlock(&L->mu);
            if (err_out) *err_out = sdscatprintf(sdsempty(),
                "mmap(%zu) for donor big-MR pool failed: %s",
                pool_bytes, strerror(errno));
            return -1;
        }
        struct rdmamig_buffer *parent = rdmamig_buffer_create(
            rdmamig_client_cm_id(L->client), (char *) pool, pool_bytes, 0);
        if (parent == NULL) {
            munmap(pool, pool_bytes);
            pthread_mutex_unlock(&L->mu);
            if (err_out) *err_out = sdsnew("ibv_reg_mr for donor big-MR pool failed");
            return -1;
        }
        L->src_mr_pool       = pool;
        L->src_mr_pool_bytes = pool_bytes;
        L->src_mr_parent     = parent;
        L->src_mr_used_blocks = 0;
        serverLog(LL_NOTICE,
            "RDMA RESHARD: donor big-MR pool base=%p bytes=%zu blocks=%d "
            "rkey=0x%x (1 ibv_reg_mr replaces per-slot registration) "
            "[AqRaft Stage 5]",
            pool, pool_bytes, cap_blocks, rdmamig_buffer_rkey(parent));
    }

    int registered = 0;
    for (int i = 0; i < n_slots; i++) {
        int slot = chosen[i];
        if (L->source_buffers[slot] != NULL) {
            /* already registered (e.g. a prior round) — count as progress. */
            if (progress) (*progress)++;
            continue;
        }
        struct rdmamig_buffer *rb;
        int pool_blocks = (int) (L->src_mr_pool_bytes / (size_t) RDMAMIG_BLOCK_SIZE_BYTES);
        if (L->src_mr_used_blocks < pool_blocks) {
            /* Carve the next pool block as a view (no ibv_reg_mr). */
            char *sub = (char *) L->src_mr_pool
                      + (size_t) L->src_mr_used_blocks * (size_t) RDMAMIG_BLOCK_SIZE_BYTES;
            /* No memset: pool blocks come from a fresh anonymous mmap (already
             * zero) and are handed out once (src_mr_used_blocks only grows).
             * Zeroing 1365 x 2 MiB here wrote 2.86 GB right before the migration
             * (~1.7 s on a loaded donor host) and dented client throughput. */
            rb = rdmamig_buffer_create_view(L->src_mr_parent, sub,
                                            RDMAMIG_BLOCK_SIZE_BYTES);
            if (rb != NULL) L->src_mr_used_blocks++;
        } else {
            /* Pool exhausted (more slots than headroom) — fall back to a
             * standalone per-slot registration. Rare; keeps correctness. */
            void *staging = zmalloc(RDMAMIG_BLOCK_SIZE_BYTES);
            if (staging == NULL) {
                pthread_mutex_unlock(&L->mu);
                if (err_out) *err_out = sdsnew("zmalloc failed for staging buffer");
                return -1;
            }
            memset(staging, 0, RDMAMIG_BLOCK_SIZE_BYTES);
            rb = rdmamig_buffer_create(rdmamig_client_cm_id(L->client),
                                       staging, RDMAMIG_BLOCK_SIZE_BYTES, 0);
            if (rb == NULL) zfree(staging);
        }
        if (rb == NULL) {
            pthread_mutex_unlock(&L->mu);
            if (err_out) *err_out = sdsnew("source buffer registration failed");
            return -1;
        }
        L->source_buffers[slot] = rb;
        registered++;
        if (progress) (*progress)++;
    }
    /* One summary line instead of 683 per-slot lines (which themselves added
     * serverLog overhead to the hot loop). */
    serverLog(LL_NOTICE,
        "RDMA RESHARD: registered %d new source slots as big-MR views "
        "(pool used=%d/%zu blocks) [AqRaft Stage 5]",
        registered, L->src_mr_used_blocks,
        L->src_mr_pool_bytes / (size_t) RDMAMIG_BLOCK_SIZE_BYTES);
    pthread_mutex_unlock(&L->mu);
    return 0;
}

/* FLIP-helper: hiredis RECV-FLIP RPC + local slot-table mutation under the
 * topology wrlock. Mirrors rdmaReshardFlipCommand (lines ~1216-1322). */
static int rdmaReshardFlipHelper(rdmaOutboundLink *L,
                                  const int *chosen, int n_slots,
                                  sds *err_out) {
    pthread_mutex_lock(&L->mu);

    /* Probe the recipient's node id via CLUSTER MYID. On an AqRaft redisraft
     * recipient (cluster_enabled=no), CLUSTER MYID returns ERR Unknown
     * subcommand — we synthesize a placeholder recipient_id since the value
     * is only consumed by clusterLookupNode/clusterAddSlot which we skip
     * when server.cluster is NULL on the donor. The recipient itself doesn't
     * inspect this id either (RESHARD-RECV-FLIP only validates length). */
    /* AqRaft (server.cluster == NULL): no probe. The reply is always an error
     * there and the placeholder below is used, but the round trip cost ~20 ms of
     * every round's setup, after the round's writes had been redirected. */
    redisReply *r = (server.cluster != NULL) ? redisCommand(L->ctrl, "CLUSTER MYID") : NULL;
    char recipient_id[CLUSTER_NAMELEN + 1];
    int recipient_id_synthesized = 0;
    if (r != NULL && r->type == REDIS_REPLY_STRING &&
        (int) strlen(r->str) >= CLUSTER_NAMELEN) {
        memcpy(recipient_id, r->str, CLUSTER_NAMELEN);
        recipient_id[CLUSTER_NAMELEN] = '\0';
    } else if (server.cluster == NULL) {
        /* AqRaft donor + AqRaft recipient: synthesize a fixed-length opaque
         * placeholder; the recipient only validates length, the donor only
         * uses it for clusterLookupNode (skipped under server.cluster==NULL). */
        snprintf(recipient_id, sizeof(recipient_id),
                 "AQRECP_%s", "ppppppppppppppppppppppppppppppppp");
        recipient_id[CLUSTER_NAMELEN] = '\0';
        recipient_id_synthesized = 1;
        serverLog(LL_VERBOSE,
            "FLIP: AqRaft recipient — using placeholder id (no CLUSTER MYID probe)");
    } else {
        const char *why = r == NULL ? "hiredis_null"
                        : r->type == REDIS_REPLY_ERROR ? "redis_error"
                        : r->type == REDIS_REPLY_NIL   ? "nil_reply"
                        : "short_or_wrong_type";
        const char *body = (r != NULL && r->str != NULL) ? r->str : "(no body)";
        const char *ctxerr = (L->ctrl != NULL && L->ctrl->errstr[0]) ? L->ctrl->errstr : "(no ctx err)";
        if (err_out) *err_out = sdscatfmt(sdsempty(),
            "FLIP: CLUSTER MYID failed (why=%s rtype=%i body='%s' ctxerr='%s')",
            why, r ? r->type : -1, body, ctxerr);
        if (r) freeReplyObject(r);
        pthread_mutex_unlock(&L->mu);
        return -1;
    }
    if (r) freeReplyObject(r);
    (void) recipient_id_synthesized;

    /* recipient_node only needed for the local clusterDelSlot/AddSlot flip;
     * in AqRaft mode (server.cluster == NULL) we skip that step entirely
     * and identify the recipient by host:port + recipient_id for RPCs. */
    clusterNode *recipient_node = NULL;
    if (server.cluster != NULL) {
        recipient_node = clusterLookupNode(recipient_id, CLUSTER_NAMELEN);
        if (recipient_node == NULL) {
            if (err_out) *err_out = sdscatfmt(sdsempty(),
                "FLIP: recipient %s not in local cluster view (CLUSTER MEET?)",
                recipient_id);
            pthread_mutex_unlock(&L->mu);
            return -1;
        }
    }

    char src_id[CLUSTER_NAMELEN + 1];
    rdmaMigrationSelfName(src_id);

    /* Lock source blocks for all N slots up front. */
    for (int i = 0; i < n_slots; i++) {
        r_allocator_lock_slot_blocks(chosen[i]);
    }

    /* Recipient flips its half atomically per slot. */
    int argc = 3 + n_slots;
    const char **argv = zmalloc((size_t) argc * sizeof(*argv));
    size_t *argvlen = zmalloc((size_t) argc * sizeof(*argvlen));
    argv[0] = "RDMA";               argvlen[0] = 4;
    argv[1] = "RESHARD-RECV-FLIP";  argvlen[1] = 17;
    argv[2] = src_id;               argvlen[2] = CLUSTER_NAMELEN;
    char (*numbuf)[16] = zmalloc((size_t) n_slots * sizeof(*numbuf));
    for (int i = 0; i < n_slots; i++) {
        argvlen[3 + i] = (size_t) snprintf(numbuf[i], 16, "%d", chosen[i]);
        argv  [3 + i] = numbuf[i];
    }
    redisReply *r_recv = redisCommandArgv(L->ctrl, argc, argv, argvlen);
    zfree(argv);
    zfree(argvlen);
    zfree(numbuf);

    if (r_recv == NULL || r_recv->type == REDIS_REPLY_ERROR) {
        if (err_out) *err_out = sdscatfmt(sdsempty(),
            "FLIP: recipient RECV-FLIP failed: %s",
            r_recv ? r_recv->str : "no reply");
        if (r_recv) freeReplyObject(r_recv);
        pthread_mutex_unlock(&L->mu);
        return -1;
    }
    freeReplyObject(r_recv);

    /* Local slot-table mutation under the topology write lock — multi-slot
     * mutation, so we take topology-wrlock (excludes all readers + per-slot
     * writers) instead of per-slot wrlocks. Short critical section
     * (microseconds per slot); event-loop readers stall for the loop. */
    clusterTopoLockWrite();
    for (int i = 0; i < n_slots; i++) {
        int slot = chosen[i];
        if (server.cluster != NULL) {
            clusterDelSlot(slot);
            clusterAddSlot(recipient_node, slot);
            server.cluster->migrating_slots_to[slot] = recipient_node;
        }
        /* One line per slot at NOTICE was written under the topology write lock:
         * with 1365 slots the donor's event loop waited 60-80 ms behind this loop
         * at the start of every round (in AqRaft mode it does nothing else). */
        serverLog(LL_VERBOSE,
            "RDMA MIGRATE worker: slot=%d ownership flipped to %s%s",
            slot, recipient_id,
            server.cluster != NULL ? "" : " (AqRaft: legacy cluster tables skipped)");
    }
    clusterTopoUnlock();
    serverLog(LL_NOTICE, "RDMA MIGRATE worker: ownership of %d slots (%d-%d) flipped to %s%s",
              n_slots, n_slots > 0 ? chosen[0] : -1, n_slots > 0 ? chosen[n_slots - 1] : -1, recipient_id,
              server.cluster != NULL ? "" : " (AqRaft: legacy cluster tables skipped)");

    pthread_mutex_unlock(&L->mu);
    return 0;
}

/* EXEC-helper: encode + RDMA-WRITE + DONE-SLOTS. Mirrors reshardTransferWorker
 * (lines ~974-1048).
 *
 * Two code paths, gated by server.rdma_transfer_overlap:
 *   off (default): single end-of-TRANSFER `RDMA DONE-SLOTS` RPC — recipient
 *                  backpatch starts only AFTER all RDMA-WRITEs complete.
 *                  Byte-identical to pre-Aqueduct-overlap behavior.
 *   on:            send `RDMA DONE-SLOTS-INIT` synchronously up front, then
 *                  pipeline `RDMA DONE-SLOTS-CHUNK` RPCs every K slots so the
 *                  recipient backpatch worker pool starts applying as soon as
 *                  the first chunk lands — hiding most of BACKPATCH inside
 *                  TRANSFER's RDMA-WRITE tail.
 *
 * RDMA RC mode invariant: `rdmamig_client_wait_send` returns only after the
 * recipient's NIC acks the write → by the time we proceed past wait_send, the
 * slot's data is durable in the recipient's pool. Chunked CHUNK RPCs sent
 * AFTER each chunk's wait_sends are race-free for the recipient's backpatch
 * pool worker to consume. */

/* Zero-copy multi-block TRANSFER: cap on RDMA-WRITE WRs kept in flight before a
 * mid-slot safety reap. Stays well under MAX_SEND_WR (4096) so a chunk whose
 * slots carry many blocks can never overflow the QP send queue. */
#define RDMA_TRANSFER_WR_CAP 2048

/* Resolve the recipient (VA,rkey) for donor block `k` of `slot`: the per-block
 * landing vector when PREP filled it (multi-block), else the legacy single
 * buffers[slot] (block 0 only — back-compat for links prepped the old way). */
static void rdmaTransferRemoteBlock(rdmaOutboundLink *L, int slot, int k,
                                    uint64_t *ptr_out, uint32_t *rkey_out) {
    if (L->block_buffers[slot] != NULL && k < L->n_block_buffers[slot]) {
        *ptr_out  = L->block_buffers[slot][k].ptr;
        *rkey_out = L->block_buffers[slot][k].rkey;
    } else {
        *ptr_out  = L->buffers[slot].ptr;
        *rkey_out = L->buffers[slot].rkey;
    }
}

/* Announce a landed chunk with an RDMA SEND on the link's QP (rdmaChunkLanded on the
 * recipient). 0 = posted; -1 = not possible here, use DONE-SLOTS-CHUNK over TCP. */
static int rdmaChunkNoticeSend(rdmaOutboundLink *L, const char *src_id, long long mig_id,
                               int seq, const int *slots, int n) {
    if (n <= 0 || n > RDMA_CHUNK_NOTICE_MAX_SLOTS) return -1;
    char buf[RDMAMIG_NOTICE_MAX];
    rdmaChunkNoticeWire *w = (rdmaChunkNoticeWire *) buf;
    w->magic = RDMA_CHUNK_NOTICE_MAGIC;
    w->ver = 1;
    w->n = (uint16_t) n;
    w->mig_id = mig_id;
    w->seq = seq;
    memcpy(w->src, src_id, CLUSTER_NAMELEN);
    for (int i = 0; i < n; i++) w->slots[i] = (uint16_t) slots[i];
    return rdmamig_client_post_send_inline(L->client, buf,
                                           (uint32_t) (sizeof(*w) + (size_t) n * sizeof(uint16_t)));
}

static int rdmaReshardTransferHelper(rdmaOutboundLink *L, redisDb *db,
                                  const int *chosen, int n_slots,
                                  long long mig_id, sds *err_out) {
    pthread_mutex_lock(&L->mu);

    /* Cache the (src_id, mig_id) string forms once — used by both code paths,
     * and (for overlap) by every CHUNK RPC. MUST match what the BACKPATCH-STATUS
     * poller in migrationWorker uses (rdmaMigrationSelfName) so the recipient's
     * batch dict key — built from this src_id on DONE-SLOTS-INIT — matches the
     * key the donor later polls under. */
    char src_id[CLUSTER_NAMELEN + 1];
    rdmaMigrationSelfName(src_id);
    char migid_buf[24];
    int migid_len = snprintf(migid_buf, sizeof(migid_buf), "%lld", mig_id);

    const int overlap = server.rdma_transfer_overlap;
    const int K = (server.rdma_transfer_chunk_slots > 0)
                  ? server.rdma_transfer_chunk_slots : 32;
    int chunk_seq = 0;
    int use_notice = 0;        /* the recipient takes chunk notices over RDMA (INIT: "OK NOTICE") */
    int chunk_other_qp = 0;    /* a write of this chunk went on another QP: no RDMA notice for it */
    int n_notice = 0;          /* chunks announced over RDMA */
    int pending_replies = 0;   /* hiredis pipelined replies we still need to drain (overlap path) */
    int chunk_errs = 0;        /* CHUNK RPC write/reply failures (overlap path). Distinct from
                                  `errs` (RDMA-WRITE post/completion failures) so a control-plane
                                  failure is reported separately from a NIC failure. A failed CHUNK
                                  means those slots never enqueued on the recipient → its `remaining`
                                  never reaches 0 → without this the donor would burn the full
                                  ~60s BACKPATCH-STATUS timeout on a permanently-stuck batch. */

    /* Overlap: send DONE-SLOTS-INIT synchronously so the recipient's
     * backpatchBatch exists before any CHUNK RPC arrives. TCP ordering on
     * L->ctrl guarantees subsequent CHUNK RPCs land after the INIT reply. */
    if (overlap) {
        char total_buf[48];
        int total_len;
        /* The session's slot range: the recipient logs its chain under it. */
        int r_lo = chosen[0], r_hi = chosen[0];
        for (int ri = 1; ri < n_slots; ri++) {
            if (chosen[ri] < r_lo) r_lo = chosen[ri];
            if (chosen[ri] > r_hi) r_hi = chosen[ri];
        }
        total_len = snprintf(total_buf, sizeof(total_buf), "%d:%d-%d", n_slots, r_lo, r_hi);
        const char *init_argv[5] = {
            "RDMA", "DONE-SLOTS-INIT", src_id, migid_buf, total_buf
        };
        size_t init_argvlen[5] = {
            4, 15, CLUSTER_NAMELEN, (size_t) migid_len, (size_t) total_len
        };
        redisReply *ir = redisCommandArgv(L->ctrl, 5, init_argv, init_argvlen);
        if (ir == NULL || ir->type != REDIS_REPLY_STATUS) {
            const char *body = (ir && ir->str) ? ir->str : "(no body)";
            if (err_out) *err_out = sdscatfmt(sdsempty(),
                "TRANSFER: DONE-SLOTS-INIT failed (%s)", body);
            if (ir) freeReplyObject(ir);
            pthread_mutex_unlock(&L->mu);
            return -1;
        }
        use_notice = server.rdma_chunk_notice_rdma && ir->str != NULL &&
                     strstr(ir->str, "NOTICE") != NULL;
        freeReplyObject(ir);
        serverLog(LL_NOTICE,
            "RDMA MIGRATE worker: TRANSFER overlap on (K=%d), DONE-SLOTS-INIT sent; chunk "
            "notices over %s", K, use_notice ? "RDMA" : "TCP");
    }

    /* Per-chunk accumulators (overlap path). Reused across chunks. */
    int chunk_used = 0;
    int *chunk_slots = overlap ? zmalloc((size_t) K * sizeof(int)) : NULL;

    size_t total_bytes = 0;
    int errs = 0;
    int errs_at_chunk = 0;   /* errs when the current chunk started */
    /* AqRaft: number of RDMA WRs posted to the QP but not yet reaped from the
     * send CQ. With pipelining we post up to a chunk's worth of WRs before
     * reaping them as a batch — keeping writes in flight instead of stalling
     * per-slot on wait_send (which capped the transfer at ~1 WR in flight,
     * ~5 Gbps). */
    int inflight = 0;
    long long transfer_t0 = ustime();   /* per-donor TRANSFER wall-clock (overlap A/B) */

    /* Zero-copy: ensure the live-block MR side table exists (warm normally
     * created + populated it; if warm didn't run we create it here and every
     * block registers in-window, which shows up as a large inwindow_reg).
     * L->mu is held for the whole function, so this is race-free. */
    blockMrTableForLink(L);
    long long reg0 = blockMrTableRegCount(L->block_mr_tbl);   /* verification snapshot */
    /* Per-chunk timing: where each chunk's wall time goes (block registration,
     * waiting for RDMA completions, the rest = posting + CHUNK RPC). */
    long long c_t0 = ustime(), c_reg_us = 0, c_reap_us = 0;
    long long c_regs0 = reg0;
    /* AqRaft 2026-11-20 FIX 4: the overflow drop below used to be silent.
     * nship = min(n_blocks, nremote): if a slot grew between PREP and FLIP, its
     * newest blocks have no landing buffer on the recipient and are NOT shipped.
     * Nothing counted or logged that, so a write the donor had accepted could go
     * missing with no trace -- the invariant "every write the donor executes for a
     * slot is either in a shipped block or in the backpatch" was unenforced and
     * unobserved. It is the amplifier behind the 2026-11-20 escapes: it is why an
     * escaped write was lost rather than merely late. With the two NARROW fixes the
     * donor should execute no writes at all for a flipped slot, so these counters
     * should stay zero -- which is exactly why they are worth having. */
    int drop_slots = 0; long long drop_blocks = 0;
    for (int i = 0; i < n_slots; i++) {
        int slot = chosen[i];

        /* Enumerate the slot's live r_allocator blocks. FLIP already locked
         * every slot's blocks (r_allocator_lock_slot_blocks) BEFORE TRANSFER,
         * so the block list is frozen — RDMA-writing directly from the live
         * blocks is equivalent to the old snapshot memcpy, with zero copies. */
        int n_blocks = 0;
        char **donor_blocks = r_allocator_get_block_buffers_for_slot(slot, &n_blocks);
        int nremote = (L->block_buffers[slot] != NULL) ? L->n_block_buffers[slot] : 1;

        if (donor_blocks != NULL && n_blocks > 0 && donor_blocks[0] != NULL) {
            /* Zero-copy multi-block path: ship every live block we have a
             * landing buffer for. nship = min(n_blocks, nremote): if the slot
             * grew between PREP and FLIP the extra (newest, front) blocks have
             * no landing buffer and are dropped; if it shrank we ship fewer.
             * Each block is RDMA-written straight from its live MR (registered
             * at warm; GetOrRegister covers any block warm missed). */
            int nship = (n_blocks < nremote) ? n_blocks : nremote;
            if (n_blocks > nremote) {
                /* AqRaft 2026-11-20 FIX 4: never drop blocks silently. */
                drop_slots++;
                drop_blocks += (n_blocks - nremote);
                serverLog(LL_WARNING,
                    "RDMA MIGRATE worker: UNSHIPPED BLOCKS slot=%d n_blocks=%d nremote=%d "
                    "dropping %d newest block(s) -- the recipient has no landing buffer for "
                    "them, so any write they hold is lost unless the backpatch covers it",
                    slot, n_blocks, nremote, n_blocks - nremote);
            }
            for (int k = 0; k < nship; k++) {
                if (donor_blocks[k] == NULL) continue;
                uint64_t rptr; uint32_t rkey;
                rdmaTransferRemoteBlock(L, slot, k, &rptr, &rkey);
                long long _rg = ustime();
                rdmamig_buffer *mr = blockMrTableGetOrRegister(
                    L->block_mr_tbl, donor_blocks[k], RDMAMIG_BLOCK_SIZE_BYTES);
                c_reg_us += ustime() - _rg;
                if (mr == NULL) {
                    errs++;
                    serverLog(LL_WARNING,
                        "RDMA MIGRATE worker: slot=%d block=%d MR register failed",
                        slot, k);
                    continue;
                }
                /* Post on THIS link's QP: with the process-wide MR table the
                 * block may be registered through the keeper cm_id (no QP). */
                int rc = rdmamig_client_post_write_via(L->client, mr, donor_blocks[k],
                                                       rptr, rkey,
                                                       RDMAMIG_BLOCK_SIZE_BYTES);
                if (rc != 0) {
                    errs++;
                    serverLog(LL_WARNING,
                        "RDMA MIGRATE worker: slot=%d block=%d post_write failed rc=%d",
                        slot, k, rc);
                    continue;
                }
                inflight++;
                total_bytes += RDMAMIG_BLOCK_SIZE_BYTES;
                /* Mid-slot QP-depth safety reap: keep in-flight WRs under the
                 * cap so a many-block chunk can't overflow the send queue. RC
                 * completes in order, so draining confirms these writes landed;
                 * the slot-aligned CHUNK RPC still fires at the slot boundary. */
                if (inflight >= RDMA_TRANSFER_WR_CAP) {
                    long long _rp = ustime();
                    int reaped = 0;
                    while (reaped < inflight) {
                        struct ibv_wc wc[64];
                        int n = rdmamig_client_poll_send(L->client, wc, 64);
                        if (n < 0) { errs++; break; }
                        if (n == 0) continue;
                        reaped += n;
                    }
                    inflight = 0;
                    c_reap_us += ustime() - _rp;
                }
            }
            if (server.rdma_reshard_debug_bytes) {
                r_allocator_log_slot_stats(slot);
                serverLog(LL_NOTICE,
                    "RDMA MIGRATE worker TX: slot=%d n_blocks=%d nremote=%d shipped=%d",
                    slot, n_blocks, nremote, nship);
            }
        } else {
            /* No r_allocator block — fall back to the encode path: pack the
             * slot's entries into the registered staging buffer (block 0) and
             * RDMA-write from there to the block-0 landing buffer. Single block;
             * shouldn't happen for migrated slots (they were loaded via
             * r_allocator), but keeps correctness. */
            char *staging = rdmamig_buffer_data(L->source_buffers[slot]);
            chunk_other_qp = 1;   /* posted on the buffer's QP, not L->client's */
            uint32_t n_entries = rdmaEncodeSlotEntries(db, slot, staging,
                                                       RDMAMIG_BLOCK_SIZE_BYTES);
            (void) n_entries;
            int rc = rdmamig_client_post_write(L->source_buffers[slot], staging,
                                               L->buffers[slot].ptr,
                                               L->buffers[slot].rkey,
                                               RDMAMIG_BLOCK_SIZE_BYTES);
            if (rc != 0) {
                errs++;
                serverLog(LL_WARNING,
                    "RDMA MIGRATE worker: slot=%d encode-fallback post_write failed rc=%d",
                    slot, rc);
            } else {
                inflight++;
                total_bytes += RDMAMIG_BLOCK_SIZE_BYTES;
            }
        }
        if (donor_blocks) zfree(donor_blocks);

        /* Slot-keyed chunk accounting: one slot == one chunk unit (a slot may
         * post several block WRs). Record the slot for the overlap CHUNK RPC,
         * then advance chunk_used. */
        if (overlap) chunk_slots[chunk_used] = slot;
        chunk_used++;

        /* Batch boundary: reap all in-flight WRs (RC completes in order, so
         * draining `inflight` confirms every write in this chunk has landed in
         * the recipient's pinned memory), then — overlap only — fire the
         * chunk's DONE-SLOTS-CHUNK RPC so the recipient backpatches this chunk
         * while we transfer the next, preserving "data landed before CHUNK". */
        int is_last_slot = (i + 1 == n_slots);
        if (is_last_slot || chunk_used >= K) {
            long long _rp = ustime();
            int reaped = 0;
            while (reaped < inflight) {
                struct ibv_wc wc[64];
                int n = rdmamig_client_poll_send(L->client, wc, 64);
                if (n < 0) {
                    errs++;
                    serverLog(LL_WARNING,
                        "RDMA MIGRATE worker: send completion error in batch (reaped %d/%d, last_slot=%d)",
                        reaped, inflight, slot);
                    break;
                }
                if (n == 0) continue;  /* spin until the batch's WRs complete */
                reaped += n;
            }
            inflight = 0;
            c_reap_us += ustime() - _rp;
            {
                long long regs_now = blockMrTableRegCount(L->block_mr_tbl);
                serverLog(LL_NOTICE,
                    "RDMA MIGRATE worker: TRANSFER chunk seq=%d slots=%d wall=%lldms "
                    "reg=%lldms (%lld new MRs) reap=%lldms other=%lldms",
                    chunk_seq, chunk_used, (ustime() - c_t0) / 1000, c_reg_us / 1000,
                    regs_now - c_regs0, c_reap_us / 1000,
                    (ustime() - c_t0 - c_reg_us - c_reap_us) / 1000);
                c_t0 = ustime(); c_reg_us = 0; c_reap_us = 0; c_regs0 = regs_now;
            }

            /* Never announce a chunk in which a write failed: the recipient would
             * merge blocks that never arrived and report the slots durable, so the
             * re-drive (which trusts MGN-RESUME-STATUS) would not re-ship them and
             * the keys would be lost. Left unannounced, they stay missing on the
             * recipient and the re-drive re-ships them over a new link. */
            if (overlap && chunk_used > 0 && errs != errs_at_chunk) {
                serverLog(LL_WARNING,
                    "RDMA MIGRATE worker: not sending DONE-SLOTS-CHUNK seq=%d: %d write(s) "
                    "failed in it (slots stay missing on the recipient)",
                    chunk_seq, errs - errs_at_chunk);
            } else if (overlap && chunk_used > 0 && use_notice && !chunk_other_qp &&
                       rdmaChunkNoticeSend(L, src_id, mig_id, chunk_seq, chunk_slots,
                                           chunk_used) == 0) {
                /* Announced on the QP that carried the chunk: no TCP round trip. */
                n_notice++;
                chunk_seq++;
            } else if (overlap && chunk_used > 0) {
                int chunk_argc = 5 + chunk_used;
                const char **cargv = zmalloc((size_t) chunk_argc * sizeof(*cargv));
                size_t *cargvlen = zmalloc((size_t) chunk_argc * sizeof(*cargvlen));
                char seq_buf[16];
                int seq_len = snprintf(seq_buf, sizeof(seq_buf), "%d", chunk_seq);
                cargv[0] = "RDMA";              cargvlen[0] = 4;
                cargv[1] = "DONE-SLOTS-CHUNK";  cargvlen[1] = 16;
                cargv[2] = src_id;              cargvlen[2] = CLUSTER_NAMELEN;
                cargv[3] = migid_buf;           cargvlen[3] = (size_t) migid_len;
                cargv[4] = seq_buf;             cargvlen[4] = (size_t) seq_len;
                char (*cnumbuf)[16] = zmalloc((size_t) chunk_used * sizeof(*cnumbuf));
                for (int j = 0; j < chunk_used; j++) {
                    cargvlen[5 + j] = (size_t) snprintf(cnumbuf[j], 16, "%d", chunk_slots[j]);
                    cargv  [5 + j] = cnumbuf[j];
                }
                /* Append + flush, but DO NOT block on reply — that's the
                 * whole point: while the recipient backpatches this chunk we
                 * keep RDMA-writing the next K slots. */
                redisAppendCommandArgv(L->ctrl, chunk_argc, cargv, cargvlen);
                int wdone = 0;
                int write_failed = 0;
                while (!wdone) {
                    if (redisBufferWrite(L->ctrl, &wdone) == REDIS_ERR) {
                        serverLog(LL_WARNING,
                            "RDMA MIGRATE worker: DONE-SLOTS-CHUNK seq=%d buffer write failed: %s",
                            chunk_seq, L->ctrl->errstr);
                        chunk_errs++;
                        write_failed = 1;
                        break;
                    }
                }
                /* Only expect a reply if the command actually went out — a failed
                 * (possibly partial) write queued no reply, so pending_replies++ here
                 * would later block redisGetReply forever on a reply that never comes. */
                if (!write_failed) pending_replies++;
                chunk_seq++;
                zfree(cargv); zfree(cargvlen); zfree(cnumbuf);
            }
            chunk_used = 0;   /* reset moved OUT of the overlap-only block (slot-keyed) */
            chunk_other_qp = 0;
            errs_at_chunk = errs;
        }
    }

    /* Defensive: drain any leftover completions (e.g. last batch had a
     * post failure that bypassed the boundary). RC every-WR-signaled
     * guarantees each posted WR has a CQE we can poll off, no leaks. */
    while (inflight > 0) {
        struct ibv_wc wc[64];
        int n = rdmamig_client_poll_send(L->client, wc, 64);
        if (n < 0) { errs++; break; }
        if (n == 0) continue;
        inflight -= n;
    }

    if (overlap) {
        zfree(chunk_slots);
        /* Drain all pipelined CHUNK replies before returning. Any failure mode
         * (broken connection, NULL reply, or a per-chunk REDIS_REPLY_ERROR such as
         * "no such backpatch batch") is counted in chunk_errs so the function fails
         * fast below instead of letting the worker waste the ~60s BACKPATCH-STATUS
         * timeout on a batch whose `remaining` can never reach 0. */
        for (int i = 0; i < pending_replies; i++) {
            redisReply *cr = NULL;
            int rc = redisGetReply(L->ctrl, (void **) &cr);
            if (rc != REDIS_OK) {
                serverLog(LL_WARNING,
                    "RDMA MIGRATE worker: DONE-SLOTS-CHUNK getReply failed (drained %d/%d): %s",
                    i, pending_replies, L->ctrl->errstr);
                chunk_errs++;
                if (cr) freeReplyObject(cr);
                break;   /* connection is broken; remaining replies will also fail */
            }
            if (cr == NULL) {
                serverLog(LL_WARNING,
                    "RDMA MIGRATE worker: DONE-SLOTS-CHUNK NULL reply (drained %d/%d)",
                    i, pending_replies);
                chunk_errs++;
            } else if (cr->type == REDIS_REPLY_ERROR) {
                serverLog(LL_WARNING,
                    "RDMA MIGRATE worker: DONE-SLOTS-CHUNK reply error: %s",
                    cr->str ? cr->str : "(no body)");
                chunk_errs++;
            }
            if (cr) freeReplyObject(cr);
        }
        serverLog(LL_NOTICE,
            "RDMA MIGRATE worker: TRANSFER (overlap) finished n=%d bytes=%zu errs=%d chunk_errs=%d chunks=%d transfer_ms=%lld inwindow_reg=%lld rdma_notices=%d unshipped_slots=%d unshipped_blocks=%lld",
            n_slots, total_bytes, errs, chunk_errs, chunk_seq,
            (ustime() - transfer_t0) / 1000,
            blockMrTableRegCount(L->block_mr_tbl) - reg0, n_notice,
            drop_slots, drop_blocks);
    } else {
        /* Legacy path: single end-of-TRANSFER DONE-SLOTS RPC. The recipient
         * also accepts the legacy 2-arg form for back-compat (no tracking). */
        int argc = 4 + n_slots;
        const char **argv = zmalloc((size_t) argc * sizeof(*argv));
        size_t *argvlen = zmalloc((size_t) argc * sizeof(*argvlen));
        argv[0] = "RDMA";        argvlen[0] = 4;
        argv[1] = "DONE-SLOTS";  argvlen[1] = 10;
        argv[2] = src_id;        argvlen[2] = CLUSTER_NAMELEN;
        argv[3] = migid_buf;     argvlen[3] = (size_t) migid_len;
        char (*numbuf)[16] = zmalloc((size_t) n_slots * sizeof(*numbuf));
        for (int i = 0; i < n_slots; i++) {
            argvlen[4 + i] = (size_t) snprintf(numbuf[i], 16, "%d", chosen[i]);
            argv  [4 + i] = numbuf[i];
        }
        redisReply *r = redisCommandArgv(L->ctrl, argc, argv, argvlen);
        zfree(argv);
        zfree(argvlen);
        zfree(numbuf);

        if (r == NULL || r->type != REDIS_REPLY_STATUS) {
            serverLog(LL_WARNING,
                "RDMA MIGRATE worker: DONE-SLOTS reply not OK (data may still have landed)");
        }
        if (r) freeReplyObject(r);

        serverLog(LL_NOTICE,
            "RDMA MIGRATE worker: TRANSFER finished n=%d bytes=%zu errs=%d transfer_ms=%lld inwindow_reg=%lld",
            n_slots, total_bytes, errs, (ustime() - transfer_t0) / 1000,
            blockMrTableRegCount(L->block_mr_tbl) - reg0);
    }

    if (errs > 0) L->broken = 1;   /* the QP is in the error state for good */
    pthread_mutex_unlock(&L->mu);

    if (errs > 0 || chunk_errs > 0) {
        if (err_out)
            *err_out = sdscatfmt(sdsempty(),
                "TRANSFER: %i slot writes failed, %i chunk RPCs failed", errs, chunk_errs);
        return -1;
    }
    return 0;
}

/* ---- worker thread state transitions -------------------------------- */

static const char *migStateName(rdmaMigrationState s) {
    switch (s) {
    case RDMA_MIG_INIT:        return "INIT";
    case RDMA_MIG_PREP:        return "PREP";
    case RDMA_MIG_REGISTERING: return "REGISTERING";
    case RDMA_MIG_FLIPPING:    return "FLIPPING";
    case RDMA_MIG_TRANSFER:    return "TRANSFER";
    case RDMA_MIG_BACKPATCH:   return "BACKPATCH";
    case RDMA_MIG_DONE:        return "DONE";
    case RDMA_MIG_FAILED:      return "FAILED";
    }
    return "?";
}

/* Worker-side state setter — single point so logging stays consistent.
 * Worker holds mig->mu only briefly across the assignment. */
static void migSetState(rdmaMigration *mig, rdmaMigrationState s) {
    pthread_mutex_lock(&mig->mu);
    mig->state = s;
    pthread_mutex_unlock(&mig->mu);
    serverLog(LL_NOTICE,
        "RDMA MIGRATE worker: id=%lld state=%s n_slots=%d",
        mig->id, migStateName(s), mig->n_slots);
}

/* If this migration was launched by an orchestrator (`RDMA MIGRATE-ALL`),
 * dial back to the orchestrator endpoint with a one-shot hiredis TCP
 * connection and fire `RDMA MIGRATE-COMPLETE`. Fire-and-forget — we don't
 * retry on connection failure (the orchestrator's status poll will time
 * out and trip ansible's fail-check if a peer doesn't report in).
 *
 * Called by the worker thread immediately before it returns NULL on DONE
 * or after entering FAILED. Safe to call when there's no orchestrator —
 * mig->orchestrator_endpoint is NULL in the legacy `RDMA MIGRATE` path.
 *
 * `state_name` is "DONE" or "FAILED" (passed in to avoid re-reading the
 * mig->state under the lock here). */
static void migNotifyOrchestratorIfAny(rdmaMigration *mig,
                                       const char *state_name,
                                       long long applied) {
    if (mig->orchestrator_endpoint == NULL) return;

    /* Parse "host:port" — last ':' splits. */
    sds ep = mig->orchestrator_endpoint;
    char *colon = strrchr(ep, ':');
    if (!colon) {
        serverLog(LL_WARNING,
            "RDMA MIGRATE worker: id=%lld bad orchestrator endpoint '%s'",
            mig->id, ep);
        return;
    }
    size_t hostlen = colon - ep;
    char host_buf[256];
    if (hostlen >= sizeof(host_buf)) hostlen = sizeof(host_buf) - 1;
    memcpy(host_buf, ep, hostlen);
    host_buf[hostlen] = '\0';
    int port = atoi(colon + 1);
    if (port <= 0 || port > 65535) {
        serverLog(LL_WARNING,
            "RDMA MIGRATE worker: id=%lld bad orchestrator port in '%s'",
            mig->id, ep);
        return;
    }

    /* Best-effort node id: copy our own (AqRaft-mode synth if cluster==NULL). */
    char my_id[CLUSTER_NAMELEN + 1];
    rdmaMigrationSelfName(my_id);

    struct timeval tv = {.tv_sec = 2, .tv_usec = 0};
    redisContext *cc = redisConnectWithTimeout(host_buf, port, tv);
    if (cc == NULL || cc->err) {
        serverLog(LL_WARNING,
            "RDMA MIGRATE worker: id=%lld could not dial orchestrator %s:%d (%s)",
            mig->id, host_buf, port,
            cc ? cc->errstr : "alloc failed");
        if (cc) redisFree(cc);
        return;
    }
    redisSetTimeout(cc, tv);

    redisReply *r = redisCommand(cc,
        "RDMA MIGRATE-COMPLETE %lld %s %s %lld",
        mig->orchestrator_orch_id, my_id, state_name, applied);
    if (r == NULL) {
        serverLog(LL_WARNING,
            "RDMA MIGRATE worker: id=%lld orchestrator callback timed out",
            mig->id);
    } else {
        if (r->type == REDIS_REPLY_ERROR) {
            serverLog(LL_WARNING,
                "RDMA MIGRATE worker: id=%lld orchestrator returned -ERR: %s",
                mig->id, r->str);
        } else {
            serverLog(LL_NOTICE,
                "RDMA MIGRATE worker: id=%lld notified orchestrator %s:%d state=%s",
                mig->id, host_buf, port, state_name);
        }
        freeReplyObject(r);
    }
    redisFree(cc);
}

/* Worker-side failure setter. Caller passes ownership of `err` (sds). */
/* AqRaft warm pins. MIGRATE-WARM registers a slot's blocks with the RDMA device
 * and the migration later ships them by those registrations. If coalesce() freed
 * a registered block in between (all its keys deleted or overwritten), a new block
 * could reuse the address and TRANSFER would post from a stale registration. So a
 * warmed slot stays pinned (coalesce keeps its empty blocks) until the migration
 * that ships it ends (DONE or FAILED). A re-homed re-ship covers the same slots and
 * unpins them when it ends. Slots warmed but never migrated are released by a
 * sweep of pins older than WARM_PIN_MAX_MS, run at the start of every warm-up; a
 * leftover pin only keeps empty blocks around. */
#define WARM_PIN_MAX_MS (10LL * 60 * 1000)
/* Guarded by the slot's own (recursive) allocator mutex, not a global lock: the
 * warm-up pins while already holding that mutex, and a global lock taken in the
 * opposite order by the unpin path could deadlock. */
static unsigned char g_warm_pinned[CLUSTER_SLOTS];
static long long g_warm_pin_ms[CLUSTER_SLOTS];

static void warmPinSlot(int slot) {
    if (slot < 0 || slot >= CLUSTER_SLOTS) return;
    r_allocator_lock_slot(slot);
    if (!g_warm_pinned[slot]) {
        r_allocator_pin_slot(slot, 1);
        g_warm_pinned[slot] = 1;
    }
    g_warm_pin_ms[slot] = mstime();
    r_allocator_unlock_slot(slot);
}

static int warmUnpinOne(int slot, long long older_than_ms) {
    int released = 0;
    r_allocator_lock_slot(slot);
    if (g_warm_pinned[slot] &&
        (older_than_ms < 0 || mstime() - g_warm_pin_ms[slot] > older_than_ms)) {
        /* Drop its registrations while still pinned: no block of this slot can
         * have been freed yet, and none may be freed with a registration left. */
        blockMrForgetSlots(&slot, 1);
        r_allocator_pin_slot(slot, 0);
        g_warm_pinned[slot] = 0;
        released = 1;
    }
    r_allocator_unlock_slot(slot);
    return released;
}

static void warmUnpinSlots(const int *slots, int n) {
    if (slots == NULL) return;
    int released = 0;
    for (int i = 0; i < n; i++)
        if (slots[i] >= 0 && slots[i] < CLUSTER_SLOTS) released += warmUnpinOne(slots[i], -1);
    if (released)
        serverLog(LL_NOTICE, "RDMA warm-pin: released %d slot pins (migration ended)", released);
}

static void warmUnpinStale(void) {
    int released = 0;
    for (int s = 0; s < CLUSTER_SLOTS; s++)
        if (g_warm_pinned[s]) released += warmUnpinOne(s, WARM_PIN_MAX_MS);
    if (released)
        serverLog(LL_NOTICE, "RDMA warm-pin: released %d stale slot pins (warmed, never migrated)", released);
}

static void migFail(rdmaMigration *mig, sds err) {
    pthread_mutex_lock(&mig->mu);
    mig->state = RDMA_MIG_FAILED;
    if (mig->err) sdsfree(mig->err);
    mig->err = err ? err : sdsnew("unknown error");
    mig->t_ended = time(NULL);
    pthread_mutex_unlock(&mig->mu);
    serverLog(LL_WARNING,
        "RDMA MIGRATE worker: id=%lld FAILED: %s", mig->id, mig->err);
    warmUnpinSlots(mig->chosen, mig->n_slots);
    migNotifyOrchestratorIfAny(mig, "FAILED", 0);
}

/* AqRaft prepare-ahead: returns 1 iff every chosen slot was already
 * registered + linked by a prior RDMA MIGRATE-WARM on this link, so the
 * migration worker can skip the REGISTERING phase. */
static int rdmaLinkSlotsPrepared(rdmaOutboundLink *L, const int *slots, int n) {
    if (L == NULL || L->prepared_slot == NULL) return 0;
    for (int i = 0; i < n; i++) {
        int s = slots[i];
        if (s < 0 || s >= CLUSTER_SLOTS || !L->prepared_slot[s]) return 0;
    }
    return 1;
}

/* Forward decls: the backpatch-timeout B#1 re-home path (inside migrationWorker)
 * calls these before their definitions later in the file. */
/* AqRaft write-redirect leader hint. For a slot in the migration window the
 * donor's redisraft module answers a write with -MOVED to the recipient group;
 * it used to cycle through that group's node list, so ~2/3 of redirected writes
 * went to a follower (one extra hop, and when that follower dies, client threads
 * hang on it — the S4 client stall). The donor already knows the recipient
 * LEADER: the address this migration (or its re-home) targets. Record it per slot
 * as a 10.10.x IP (the form clients and the module know nodes by: short name via
 * /etc/hosts; a FQDN resolves to the public IP, so strip the domain first) and
 * let the module redirect to the matching member of the recipient group.
 * Entries are append-only and published before the per-slot index, so the
 * module reads them without a lock. */
#define REDIR_HINT_MAX 32
static struct { char ip[64]; int port; } g_redir_hint[REDIR_HINT_MAX];
static int g_redir_hint_n = 0;
static volatile uint8_t g_redir_hint_idx[CLUSTER_SLOTS];   /* 0 = none, else entry + 1 */
static pthread_mutex_t g_redir_hint_mu = PTHREAD_MUTEX_INITIALIZER;

static int redirHintResolve(const char *host, char *ip_out, size_t ip_sz) {
    struct in_addr a;
    if (inet_pton(AF_INET, host, &a) == 1) { snprintf(ip_out, ip_sz, "%s", host); return 0; }
    char shortname[128];
    snprintf(shortname, sizeof(shortname), "%s", host);
    char *dot = strchr(shortname, '.');
    if (dot) *dot = '\0';
    struct addrinfo hints, *res = NULL;
    memset(&hints, 0, sizeof(hints));
    hints.ai_family = AF_INET;
    if (getaddrinfo(shortname, NULL, &hints, &res) != 0 || res == NULL) return -1;
    inet_ntop(AF_INET, &((struct sockaddr_in *) res->ai_addr)->sin_addr, ip_out, ip_sz);
    freeaddrinfo(res);
    return 0;
}

static void rdmaRedirectHintSet(const int *slots, int n, const char *host, int port) {
    char ip[64];
    if (slots == NULL || n <= 0 || host == NULL) return;
    if (redirHintResolve(host, ip, sizeof(ip)) != 0) {
        serverLog(LL_WARNING, "AqRaft redirect-hint: cannot resolve %s; writes keep the default redirect", host);
        return;
    }
    pthread_mutex_lock(&g_redir_hint_mu);
    int e = -1;
    for (int i = 0; i < g_redir_hint_n; i++)
        if (g_redir_hint[i].port == port && strcmp(g_redir_hint[i].ip, ip) == 0) { e = i; break; }
    if (e < 0 && g_redir_hint_n < REDIR_HINT_MAX) {
        e = g_redir_hint_n;
        snprintf(g_redir_hint[e].ip, sizeof(g_redir_hint[e].ip), "%s", ip);
        g_redir_hint[e].port = port;
        __atomic_store_n(&g_redir_hint_n, e + 1, __ATOMIC_RELEASE);
    }
    if (e >= 0)
        for (int i = 0; i < n; i++)
            if (slots[i] >= 0 && slots[i] < CLUSTER_SLOTS)
                __atomic_store_n(&g_redir_hint_idx[slots[i]], (uint8_t) (e + 1), __ATOMIC_RELEASE);
    pthread_mutex_unlock(&g_redir_hint_mu);
    if (e >= 0)
        serverLog(LL_NOTICE, "AqRaft redirect-hint: %d slots (from %d) -> recipient leader %s:%d (%s)",
                  n, slots[0], ip, port, host);
}

/* Called by the redisraft module (weak symbol). Fills "ip" and port for the
 * slot's recipient leader; returns 0 if there is no hint. */
int rdmaRedirectHintFor(int slot, char *ip_out, size_t ip_sz, int *port_out) {
    if (slot < 0 || slot >= CLUSTER_SLOTS) return 0;
    uint8_t v = __atomic_load_n(&g_redir_hint_idx[slot], __ATOMIC_ACQUIRE);
    if (v == 0) return 0;
    int e = v - 1;
    if (ip_out && ip_sz) snprintf(ip_out, ip_sz, "%s", g_redir_hint[e].ip);
    if (port_out) *port_out = g_redir_hint[e].port;
    return 1;
}

static long long startLocalMigration(const char *host, int port, int n_slots,
                                     sds orch_endpoint, long long orch_id,
                                     int start_delay_ms, const char **err_out,
                                     const int *want_slots, long long resume_of_sess);
static int donorRehomeLookup(int slot_lo, char *host_out, int host_len, int *port_out);
static unsigned donorRehomeSeq(int slot_lo);

/* AqRaft S2 query-first resume. Before a newly-elected donor leader re-ships a
 * crashed session, ask the recipient leader (RDMA MGN-RESUME-STATUS) which of the
 * session's slots are already DURABLY landed — covered by a batch whose 3-flag
 * DONE gate holds (merged + chain-acked by a live sg4 majority + MGN_RECP_DURABLE
 * committed) — and drop those from mig->chosen. Slots of a batch that has fully
 * landed but not yet finalized ("pending") are waited on (bounded) rather than
 * re-shipped. Anything else (partially transferred batch: the chain forwards a
 * batch only once ALL its chunks have landed, so no follower holds it) is
 * re-shipped. Never skips a slot on leader-only presence — that would claim
 * durability we don't have.
 *
 * Returns 1 if EVERY slot is already durable (caller skips the transfer and just
 * closes the session), 0 to proceed with the (possibly reduced) mig->chosen. Any
 * query failure falls back to a full re-ship (0, chosen untouched) — safe, since
 * the recipient merge is don't-clobber/idempotent. */
static int donorResumePlan(rdmaMigration *mig) {
    if (mig->n_slots <= 0 || mig->L == NULL || mig->L->ctrl == NULL) return 0;
    int lo = mig->chosen[0], hi = mig->chosen[0];
    for (int i = 1; i < mig->n_slots; i++) {
        if (mig->chosen[i] < lo) lo = mig->chosen[i];
        if (mig->chosen[i] > hi) hi = mig->chosen[i];
    }

    const long long wait_ms = 60000;   /* bound on waiting for a pending batch */
    long long t0 = mstime(), last_log = 0;
    redisReply *r = NULL;
    for (;;) {
        pthread_mutex_lock(&mig->L->mu);
        r = redisCommand(mig->L->ctrl, "RDMA MGN-RESUME-STATUS %d %d", lo, hi);
        pthread_mutex_unlock(&mig->L->mu);
        if (r == NULL || r->type != REDIS_REPLY_ARRAY || r->elements != 3 ||
            r->element[0]->type != REDIS_REPLY_INTEGER ||
            r->element[1]->type != REDIS_REPLY_INTEGER ||
            r->element[2]->type != REDIS_REPLY_ARRAY) {
            serverLog(LL_WARNING,
                "AqRaft S2 resume-plan: id=%lld sess=%lld MGN-RESUME-STATUS %d-%d "
                "failed (%s) — falling back to full re-ship",
                mig->id, mig->resume_of_sess, lo, hi,
                r == NULL ? mig->L->ctrl->errstr
                          : (r->type == REDIS_REPLY_ERROR ? r->str : "bad reply shape"));
            if (r) freeReplyObject(r);
            return 0;
        }
        long long pending = r->element[0]->integer;
        long long now = mstime();
        if (pending == 0) break;
        if (now - t0 >= wait_ms) {
            serverLog(LL_WARNING,
                "AqRaft S2 resume-plan: id=%lld sess=%lld %lld slots still pending "
                "after %lldms — re-shipping them too", mig->id, mig->resume_of_sess,
                pending, now - t0);
            break;
        }
        if (now - last_log >= 1000) {
            serverLog(LL_NOTICE,
                "AqRaft S2 resume-plan: id=%lld sess=%lld %lld slots fully landed on "
                "the recipient but not yet durable — waiting for it to finalize",
                mig->id, mig->resume_of_sess, pending);
            last_log = now;
        }
        freeReplyObject(r);
        usleep(100000);
    }

    unsigned char *durable = zcalloc(CLUSTER_SLOTS);
    redisReply *dl = r->element[2];
    long long n_durable = 0;
    for (size_t i = 0; i < dl->elements; i++) {
        if (dl->element[i]->type != REDIS_REPLY_INTEGER) continue;
        long long s = dl->element[i]->integer;
        if (s >= 0 && s < CLUSTER_SLOTS && !durable[s]) { durable[s] = 1; n_durable++; }
    }
    long long n_pending = r->element[0]->integer, n_missing = r->element[1]->integer;
    freeReplyObject(r);

    int kept = 0;
    for (int i = 0; i < mig->n_slots; i++)
        if (!durable[mig->chosen[i]]) mig->chosen[kept++] = mig->chosen[i];
    zfree(durable);
    int skipped = mig->n_slots - kept;
    serverLog(LL_NOTICE,
        "AqRaft S2 resume-plan: id=%lld sess=%lld range=%d-%d — recipient reports "
        "durable=%lld pending=%lld missing=%lld; skipping %d already-landed slots, "
        "re-shipping %d (waited %lldms)",
        mig->id, mig->resume_of_sess, lo, hi, n_durable, n_pending, n_missing,
        skipped, kept, mstime() - t0);
    if (kept == 0) return 1;
    pthread_mutex_lock(&mig->mu);
    mig->n_slots = kept;
    pthread_mutex_unlock(&mig->mu);
    return 0;
}

/* Open the recipient's migration session for this migration's slot range and
 * wait until its MGN_RECP_TXN_START has applied on the recipient leader. Must
 * run BEFORE the donor redirects writes (WRITE_FLIP): the recipient keeps delete
 * tombstones, and gates read-modify-writes, only for slots in an open session,
 * so every redirected write has to be ordered after that entry in its log. The
 * payload has the fields of the RECP_TXN_START that PREP logs later (which is
 * then a no-op), so a recipient leader promoted in between recovers from it.
 * Returns 0 on success, -1 with *err_out set. */
static int rdmaSessionOpenHelper(rdmaMigration *mig, sds *err_out) {
    int lo = mig->chosen[0], hi = mig->chosen[0];
    for (int i = 1; i < mig->n_slots; i++) {
        if (mig->chosen[i] < lo) lo = mig->chosen[i];
        if (mig->chosen[i] > hi) hi = mig->chosen[i];
    }
    /* Same call-back host the PREP path advertises (see rdmaMigratePrepHelper). */
    char host_buf[256];
    const char *host;
    if (server.cluster && server.cluster->myself && server.cluster->myself->ip[0]) {
        host = server.cluster->myself->ip;
    } else if (gethostname(host_buf, sizeof(host_buf)) == 0) {
        host_buf[sizeof(host_buf) - 1] = '\0';
        host = host_buf;
    } else {
        host = "127.0.0.1";
    }
    char payload[400];
    snprintf(payload, sizeof(payload), "register_id=open-%lld slots=%d-%d n=%d donor=%s:%d",
             mig->id, lo, hi, mig->n_slots, host, (int) server.port);

    const long long wait_ms = 10000;
    long long t0 = mstime();
    for (;;) {
        pthread_mutex_lock(&mig->L->mu);
        redisReply *r = redisCommand(mig->L->ctrl, "RAFT.MGN-SESSION-OPEN %d %d %s",
                                     lo, hi, payload);
        pthread_mutex_unlock(&mig->L->mu);
        if (r == NULL || r->type != REDIS_REPLY_INTEGER) {
            if (err_out) *err_out = sdscatfmt(sdsempty(),
                "session open on recipient %s failed: %s", mig->addr,
                r == NULL ? mig->L->ctrl->errstr
                          : (r->type == REDIS_REPLY_ERROR ? r->str : "bad reply"));
            if (r) freeReplyObject(r);
            return -1;
        }
        int open = (r->integer == 1);
        freeReplyObject(r);
        if (open) break;
        if (mstime() - t0 >= wait_ms) {
            if (err_out) *err_out = sdscatfmt(sdsempty(),
                "session open on recipient %s: MGN_RECP_TXN_START not applied after %Ims",
                mig->addr, wait_ms);
            return -1;
        }
        usleep(2000);
    }
    serverLog(LL_NOTICE,
        "RDMA MIGRATE worker: id=%lld recipient session open for slots=%d-%d "
        "(MGN_RECP_TXN_START applied on %s, %lld ms)",
        mig->id, lo, hi, mig->addr, mstime() - t0);
    return 0;
}

/* B#1 donor re-home. The recipient leader this worker was shipping to died
 * (detected during TRANSFER or BACKPATCH). Wait for its elected successor to
 * record where the range should go (DONOR-REHOME, pushed by the new leader's
 * become-leader hook), then re-ship the same slots there as a new worker and
 * return 1; the caller then exits WITHOUT reporting, because the re-ship owns the
 * session from here: it asks the new leader what already landed
 * (MGN-RESUME-STATUS), closes this session on DONE (resume_of_sess), and reports
 * to this worker's orchestrator. The recipient's don't-clobber merge makes
 * re-shipping whatever the survivors already hold idempotent. Returns 0 if no
 * re-home was recorded within ~30 s or the re-ship could not start; the caller
 * then fails the migration as before. */
static int donorRehomeReship(rdmaMigration *mig, const char *phase, int wait_ms, int need_new) {
    char nh[128]; int nport = 0;
    int slot_lo = (mig->n_slots > 0) ? mig->chosen[0] : -1;
    if (slot_lo < 0) return 0;
    /* Death detection is fast, but the successor records the re-home endpoint
     * only after election + its become-leader hook. Poll up to wait_ms every 10 ms
     * (was 100 ms: up to 0.1 s between the re-home arriving and the re-ship).
     * need_new: only a re-home announced after this worker started counts
     * (mig->rehome_seq); an older entry for the same range can name the leader
     * that just died. */
    int got_rehome = 0;
    for (int w = 0; w < wait_ms / 10 && !got_rehome; w++) {
        if ((!need_new || donorRehomeSeq(slot_lo) != mig->rehome_seq) &&
            donorRehomeLookup(slot_lo, nh, sizeof(nh), &nport)) { got_rehome = 1; break; }
        usleep(10000);
    }
    if (!got_rehome) return 0;
    /* The link to the dead recipient is never used again. If it holds the
     * startup-registered source pool, hand the pool back so the re-ship's new
     * link adopts it instead of registering a new pool (~3.6 s of REGISTERING).
     * Link teardown never frees the pool. */
    if (mig->L != NULL) {
        pthread_mutex_lock(&mig->L->mu);
        if (g_src_prereg_pool != NULL && mig->L->src_mr_pool == g_src_prereg_pool) {
            mig->L->src_mr_pool = NULL;
            mig->L->src_mr_pool_bytes = 0;
            mig->L->src_mr_parent = NULL;
            mig->L->src_mr_used_blocks = 0;
            g_src_prereg_owner = NULL;
            atomic_store(&g_src_prereg_state, SRC_PREREG_READY);
            serverLog(LL_NOTICE, "AqRaft B#1 donor re-home: startup source pool released "
                      "from the link to the dead recipient for the re-ship to adopt");
        }
        pthread_mutex_unlock(&mig->L->mu);
    }
    const char *rerr = NULL;
    long long saved_next = server.rdma_migration_next_id;
    server.rdma_migration_next_id = 800000000000000000LL + (slot_lo > 0 ? slot_lo : 1);
    /* The re-ship inherits this worker's orchestrator link: this worker exits
     * without reporting, so the re-ship's DONE/FAILED is the donor's only report.
     * Same process, so it reports under the same node id and lands on this
     * donor's orchestrator slot; without it the round never reaches
     * n_terminal == n_donors. startLocalMigration takes ownership of the copy
     * (and frees it on error). */
    sds orch_ep = mig->orchestrator_endpoint ? sdsdup(mig->orchestrator_endpoint) : NULL;
    long long rid = startLocalMigration(nh, nport, mig->n_slots,
                                        orch_ep, mig->orchestrator_orch_id,
                                        0, &rerr, mig->chosen, mig->id);
    server.rdma_migration_next_id = saved_next;
    if (rid < 0) {
        serverLog(LL_WARNING,
            "AqRaft B#1 donor re-home (%s): re-ship to %s:%d FAILED: %s — failing migration",
            phase, nh, nport, rerr ? rerr : "(unknown)");
        return 0;
    }
    serverLog(LL_NOTICE,
        "AqRaft B#1 donor re-home (%s): recipient leader gone; re-shipped slots "
        "(lo=%d n=%d) to NEW leader %s:%d as id=%lld — original migration id=%lld "
        "superseded (orchestrator %s orch_id=%lld inherited)",
        phase, slot_lo, mig->n_slots, nh, nport, rid, mig->id,
        mig->orchestrator_endpoint ? mig->orchestrator_endpoint : "-",
        mig->orchestrator_orch_id);
    return 1;
}

static void *migrationWorker(void *arg) {
    rdmaMigration *mig = (rdmaMigration *) arg;
    sds err = NULL;

    serverLog(LL_NOTICE,
        "RDMA MIGRATE worker: started id=%lld addr=%s n_slots=%d start_delay_ms=%d",
        mig->id, mig->addr, mig->n_slots, mig->start_delay_ms);

    /* AqRaft Patch 22: server-side stagger. When the orchestrator dispatches
     * to multiple donor peers, each peer is stamped with a per-peer delay
     * so they don't all start hammering the recipient simultaneously. We
     * sleep here (on the worker thread, not the main loop) before doing
     * any work, including the PREP RPC. */
    if (mig->start_delay_ms > 0) {
        serverLog(LL_NOTICE,
            "RDMA MIGRATE worker: id=%lld sleeping %d ms before PREP (stagger)",
            mig->id, mig->start_delay_ms);
        struct timespec ts;
        ts.tv_sec  = mig->start_delay_ms / 1000;
        ts.tv_nsec = (long) (mig->start_delay_ms % 1000) * 1000000L;
        nanosleep(&ts, NULL);
    }

    /* The session's full range, before a resume plan trims mig->chosen. */
    int sess_lo = (mig->n_slots > 0) ? mig->chosen[0] : -1;
    int sess_hi = (mig->n_slots > 0) ? mig->chosen[mig->n_slots - 1] : -1;

    /* AqRaft S2 query-first resume: ask the recipient what already landed before
     * re-shipping. If the whole crashed session is already durable there, there
     * is nothing to transfer — just close the original session. */
    if (mig->resume_of_sess > 0 && donorResumePlan(mig)) {
        char mgn_payload[64];
        snprintf(mgn_payload, sizeof(mgn_payload), "sess=%lld", mig->resume_of_sess);
        (void) rdmaMgnLogSyncRetry("TXN_DONE", mgn_payload, 3);
        (void) rdmaNarrowSync(sess_lo, sess_hi);
        pthread_mutex_lock(&mig->mu);
        mig->state = RDMA_MIG_DONE;
        mig->t_ended = time(NULL);
        pthread_mutex_unlock(&mig->mu);
        serverLog(LL_NOTICE,
            "RDMA MIGRATE worker: id=%lld DONE n_slots=0 — resume of sess=%lld: every "
            "slot already durable on the recipient, transfer skipped",
            mig->id, mig->resume_of_sess);
        warmUnpinSlots(mig->chosen, mig->n_slots);
        migNotifyOrchestratorIfAny(mig, "DONE", 0);
        return NULL;
    }

    /* Protocol log: donor opens a migration session. All donor replicas
     * record the event via the Raft log. */
    {
        char mgn_payload[160];
        int first_slot = (mig->n_slots > 0) ? mig->chosen[0] : -1;
        int last_slot  = (mig->n_slots > 0) ? mig->chosen[mig->n_slots - 1] : -1;
        snprintf(mgn_payload, sizeof(mgn_payload),
                 "sess=%lld slots=%d-%d n=%d recipient=%s",
                 mig->id, first_slot, last_slot, mig->n_slots, mig->addr);
        if (rdmaMgnLogSyncRetry("TXN_START", mgn_payload, 3) != 0) {
            migFail(mig, sdsnew("MGN_TXN_START could not be committed (not the donor leader?)"));
            return NULL;
        }
    }
    /* C1: donor crash after TXN_START committed, before the recipient is asked to open
     * the session (prepare). */
    rdmaTestHook("before_open", mig->id);

    /* Open the recipient's session BEFORE redirecting writes to it, so no
     * redirected write precedes MGN_RECP_TXN_START in the recipient's log.
     * (RedisRaft recipients only: without it there is no log and no session.) */
    if (mig->n_slots > 0 && server.rdma_migration_redisraft_mode &&
        rdmaSessionOpenHelper(mig, &err) != 0) {
        migFail(mig, err);
        return NULL;
    }
    if (server.rdma_writeflip_spec == NULL || sdslen(server.rdma_writeflip_spec) == 0)
        serverLog(LL_WARNING,
            "RDMA MIGRATE worker: id=%lld rdma-writeflip-spec is unset — if writes were "
            "redirected up-front, deletes that reached the recipient before this session "
            "opened are not tombstoned", mig->id);

    /* AqRaft per-donor JIT WRITE_FLIP: flip THIS donor's slots to write-redirect
     * NOW (after MGN_TXN_START and the recipient's session open), so each donor
     * enters the redirect/two-sided state exactly when its migration starts — not
     * all donors up-front. Still before PREP, so the donor's block lists no longer
     * change while the recipient sizes its landing buffers.
     * No-op when rdma-writeflip-spec is unset (ansible up-front path). */
    if (mig->n_slots > 0 &&
        rdmaWriteFlipSync(mig->chosen[0], mig->chosen[mig->n_slots - 1]) < 0) {
        migFail(mig, sdsnew("per-donor WRITE_FLIP (post-TXN_START) failed"));
        return NULL;
    }

    mig->rehome_seq = (mig->n_slots > 0) ? donorRehomeSeq(mig->chosen[0]) : 0;

    /* Register the source pool BEFORE asking the recipient for landing buffers.
     * The recipient admits one incoming transfer at a time from the moment it
     * answers PREP; a donor that then spent seconds on its own ibv_reg_mr (a
     * re-ship to a new recipient leader has no pre-warmed link) held that slot
     * idle, the recipient gave it to the next donor, and both transferred at
     * once: NIC overflow, transfers ~5x slower, Raft heartbeats lost and the new
     * leader deposed. Registered here, the transfer starts right after PREP. */
    if (!rdmaLinkSlotsPrepared(mig->L, mig->chosen, mig->n_slots)) {
        migSetState(mig, RDMA_MIG_REGISTERING);
        int pre = 0;
        if (rdmaReshardRegisterHelper(mig->L, mig->chosen, mig->n_slots, &pre, &err) != 0) {
            migFail(mig, err);
            return NULL;
        }
    }

    /* PREP: register recipient landing buffers for the chosen slots. */
    migSetState(mig, RDMA_MIG_PREP);
    if (rdmaMigratePrepHelper(mig->L, mig->chosen, mig->n_slots, &err) != 0) {
        migFail(mig, err);
        return NULL;
    }

    /* Aqueduct slot-state: PREP returned successfully, which means the
     * recipient has already flipped its own state to MIGRATING (see the
     * recipient-side hook in rdmaRegisterBlockSlotsCommand). Donor flips
     * MIGRATING now, with the recipient's host:port as the peer endpoint.
     * Ordering matters: recipient first (inside the PREP RPC handler),
     * donor second (here, after the RPC returns). This guarantees a client
     * that sees "MIGRATING" on either side knows the other side is also
     * in-flight. */
    {
        char recipient_endpoint[NET_HOST_PORT_STR_LEN];
        snprintf(recipient_endpoint, sizeof(recipient_endpoint), "%s:%d",
                 mig->host, mig->port);
        for (int i = 0; i < mig->n_slots; i++) {
            slotMigStateSet(mig->chosen[i], SLOT_STATE_MIGRATING,
                            recipient_endpoint);
        }
    }

    /* REGISTERING: ibv_reg_mr each source-side staging buffer — UNLESS this
     * link was already warmed out-of-band by RDMA MIGRATE-WARM (AqRaft
     * prepare-ahead). When warmed, the big-MR pool + per-slot source views
     * already exist on the link, so we skip the phase entirely and keep the
     * registration cost OUT of the measured migration window. */
    if (rdmaLinkSlotsPrepared(mig->L, mig->chosen, mig->n_slots)) {
        mig->registered = mig->n_slots;
        serverLog(LL_NOTICE,
            "RDMA MIGRATE worker: id=%lld REGISTERING skipped (pre-warmed, n_slots=%d)",
            mig->id, mig->n_slots);
    } else {
        migSetState(mig, RDMA_MIG_REGISTERING);
        if (rdmaReshardRegisterHelper(mig->L, mig->chosen, mig->n_slots,
                                      &mig->registered, &err) != 0) {
            migFail(mig, err);
            return NULL;
        }
    }

    /* FLIPPING (early-ownership): flip ownership BEFORE TRANSFER so all
     * client writes during the transfer window route to the recipient (the
     * new owner) instead of orphaning on the donor. The cluster router's
     * read/write split (cluster.c) keeps reads bypassed for non-STABLE slots
     * — donor still serves its snapshot — while writes fall through to
     * standard routing and get a -MOVED to the recipient, which JedisCluster
     * uses to refresh its topology once per slot. The parallel two-sided
     * read in the YCSB client (donor + recipient, recipient-wins) is what
     * makes recipient-as-owner semantically correct from the start: the
     * recipient holds any post-FLIP writes; the donor's snapshot fills in
     * for keys not yet transferred. */
    migSetState(mig, RDMA_MIG_FLIPPING);
    /* S8: donor crash after the recipient accepted the block registration, before
     * DONE-SLOTS-INIT (a ~1 ms window otherwise). The recipient must then release the
     * orphaned registration's hold when the range is re-registered. */
    rdmaTestHook("before_init", mig->id);
    if (rdmaReshardFlipHelper(mig->L, mig->chosen, mig->n_slots, &err) != 0) {
        migFail(mig, err);
        return NULL;
    }

    /* Aqueduct slot-state: donor flips MIGRATING → MIGRATED. Recipient
     * flipped MIGRATING → STABLE inside its RECV-FLIP handler. The donor's
     * MIGRATED state persists through TRANSFER + BACKPATCH so its snapshot
     * remains reachable to readers; a follow-up GC timer transitions
     * MIGRATED → STABLE once the migration is fully complete. */
    for (int i = 0; i < mig->n_slots; i++) {
        slotMigStateSet(mig->chosen[i], SLOT_STATE_MIGRATED, NULL);
    }

    /* TRANSFER: RDMA-WRITE + DONE-SLOTS. Donor no longer owns the slots but
     * still has the snapshot data; transfer runs against that snapshot. */
    migSetState(mig, RDMA_MIG_TRANSFER);
    /* Use db 0 — same as the legacy reshardTransferWorker path (DB selection
     * comes from the dispatching client; cluster mode is single-DB). */
    if (rdmaReshardTransferHelper(mig->L, &server.db[0], mig->chosen, mig->n_slots,
                              mig->id, &err) != 0) {
        /* 2026-11-06: the recipient leader can die DURING the transfer as well as in
         * BACKPATCH, and then the donor must roll forward the same way: wait for the
         * successor's DONOR-REHOME and re-ship there. The re-ship asks the new leader
         * first (MGN-RESUME-STATUS = QUERY_STATE): DURABLE -> nothing to send;
         * TRANSFERRED -> the leader is fetching the round from a replica that holds it
         * and reports the range pending, so the re-ship waits for that; MISSING -> it
         * sends the round. Until now this path failed at once, and the round waited for
         * the external controller to re-drive it: S1 2026-11-05, the chunk notice was
         * reset at +0.36 s, the new leader re-homed the range at +1.18 s, and the
         * controller re-drove it only at +2.48 s.
         * 5 s, not BACKPATCH's 30 s: a TRANSFER failure that is not a leader change gets
         * no re-home, and must not hold up the failure report for long. An election plus
         * the new leader's peer probe took ~1.2 s in S1. */
        serverLog(LL_WARNING,
            "RDMA MIGRATE worker: id=%lld TRANSFER failed (%s) -- waiting up to 5 s for a new "
            "recipient leader to re-home slots from %d", mig->id, err ? err : "?",
            mig->n_slots > 0 ? mig->chosen[0] : -1);
        if (donorRehomeReship(mig, "transfer", 5000, 1)) {
            if (err) sdsfree(err);
            return NULL;
        }
        migFail(mig, err);
        return NULL;
    }

    /* BACKPATCH: poll the recipient's RDMA BACKPATCH-STATUS until the
     * backpatch thread on the recipient reports the batch as done. The recipient
     * acknowledged DONE-SLOTS as soon as it queued the batch onto its
     * SPSC ring; the actual backpatch runs asynchronously on the recipient's
     * backpatch thread. We tail the status here so the source-side
     * RDMA_MIG_DONE transition genuinely means "data is in the recipient's
     * keyspace", not just "the recipient acked the buffer transfer."
     *
     * Poll cadence 10 ms; bails on FAILED. Retries on transient hiredis
     * errors (recipient busy). Upper bound: 60 s (~6000 polls). For the
     * typical 4095-slot batch the backpatch completes in ~tens to hundreds of
     * milliseconds; polling overhead is negligible. */
    migSetState(mig, RDMA_MIG_BACKPATCH);
    {
        char src_id[CLUSTER_NAMELEN + 1];
        rdmaMigrationSelfName(src_id);

        const int max_polls = 6000;  /* ~60 s at 10 ms each (recipient slow-but-alive) */
        int polls = 0;
        int done = 0;
        int conn_fail_streak = 0;    /* consecutive recipient-unreachable polls */
        int chain_durable_sent = 0;  /* AqRaft Round 2: early dispatch signal */
        sds backpatch_err = NULL;

        /* AqRaft xsession transfer-done dispatch: this donor's RDMA-WRITE just
         * completed, so the recipient's merge frees the SHARED landing pool
         * within ~tens of ms (the backpatch pool workers keep pace with the
         * transfer). Signal the orchestrator to dispatch the NEXT donor RIGHT
         * NOW — instead of polling the recipient's BACKPATCH-STATUS for
         * merge_done, which under YCSB load lags ~0.24s behind the actual merge
         * (the recipient main thread is busy serving ops). The recipient guards
         * landing-pool reuse on the prior session's merge_done (see
         * registerWorkerThread), so the next donor can't clobber this pool before
         * our merge drains it — race-free. We still poll below for full 3-flag
         * DONE so this donor holds its own slots until durable. */
        if (server.rdma_chain_xsession) {
            migNotifyOrchestratorIfAny(mig, "CHAIN_DURABLE", (long long) mig->n_slots);
            chain_durable_sent = 1;
        }
        int odd_err_logged = 0;
        while (polls < max_polls && !done) {
            /* A new recipient leader announced itself for this range after this
             * worker started: the node we are polling was deposed and cannot
             * finish the batch, whatever it answers. Re-home now rather than at
             * the 60 s timeout. */
            if (polls % 10 == 0 && mig->n_slots > 0 &&
                donorRehomeSeq(mig->chosen[0]) != mig->rehome_seq) {
                serverLog(LL_WARNING,
                    "AqRaft donor: a new recipient leader was announced for slots from %d "
                    "(id=%lld, shipping to %s) — driving re-home",
                    mig->chosen[0], mig->id, mig->addr);
                break;
            }
            pthread_mutex_lock(&mig->L->mu);
            redisReply *r = redisCommand(mig->L->ctrl,
                "RDMA BACKPATCH-STATUS %s %lld", src_id, mig->id);
            pthread_mutex_unlock(&mig->L->mu);
            if (r == NULL) {
                /* AqRaft B#1 DONOR TIMEOUT (distinct from the backpatch-completion
                 * timeout): a NULL reply means the recipient LEADER is unreachable
                 * (connection refused / broken socket) — an instant, unambiguous
                 * "recipient is gone" signal, not "recipient is slow finishing the
                 * merge". Declare it dead after ~100ms of consecutive failures
                 * (10 polls x 10ms) and break to the re-home path, instead of
                 * burning the full 60s backpatch-completion timeout on a dead
                 * socket. Cuts S1 recovery from ~60s to ~0.1s. */
                if (++conn_fail_streak >= 10) {
                    serverLog(LL_WARNING,
                        "AqRaft B#1 donor timeout: recipient leader unresponsive "
                        "~100ms (id=%lld) — declaring recipient dead, driving re-home",
                        mig->id);
                    break;
                }
                usleep(10000);
                polls++;
                continue;
            }
            conn_fail_streak = 0;   /* got a reply — recipient alive */
            if (r->type == REDIS_REPLY_ERROR && r->str != NULL &&
                strncmp(r->str, "NOTLEADER", 9) == 0) {
                /* The recipient leader was deposed (it is alive, but it cannot
                 * finish the batch): same as a dead recipient — re-home. */
                serverLog(LL_WARNING,
                    "AqRaft donor: recipient %s is no longer its group's leader "
                    "(id=%lld) — driving re-home", mig->addr, mig->id);
                freeReplyObject(r);
                break;
            }
            if (r->type == REDIS_REPLY_ERROR) {
                if (!odd_err_logged && polls >= 100) {
                    odd_err_logged = 1;
                    serverLog(LL_WARNING, "AqRaft donor: BACKPATCH-STATUS for id=%lld still "
                        "answers an error after 1 s: %s", mig->id, r->str ? r->str : "(null)");
                }
                /* Recipient says no such batch (yet) — early poll race; retry. */
                freeReplyObject(r);
                usleep(10000);
                polls++;
                continue;
            }
            if (r->type == REDIS_REPLY_ARRAY && r->elements >= 6) {
                const char *state_str = r->element[0]->str;
                /* AqRaft Round 2: element[6] (when present) is the chain-durable
                 * flag - merge_done && chain_acked, with only the metadata-only
                 * MGN_RECP_DURABLE raft append still pending. Signal the orchestrator
                 * NOW (once) so it can dispatch the next donor while our RECP_DURABLE
                 * commits, overlapping the raft round-trip with the next donor's
                 * PREP+TRANSFER. We keep polling here until full "done" so the
                 * donor still holds its slots until all three durability flags
                 * are set (the 3-flag DONE invariant is unchanged). */
                /* Early dispatch signal to the orchestrator. Default: gate on
                 * element[6] = chain_durable (md && ca). With rdma-chain-xsession:
                 * gate on element[7] = merge_done alone — the landing pool is free
                 * once the merge is done (the chain forwards from a separate
                 * snapshot copy), so donor N+1 can start its TRANSFER while donor
                 * N's CHAIN-REPLICATION is still running. The recipient serializes
                 * the two chains on the shared F1 QP. */
                int xsession = server.rdma_chain_xsession;
                int gate_idx = (xsession && r->elements >= 8) ? 7 : 6;
                if (!chain_durable_sent && r->elements > gate_idx &&
                    r->element[gate_idx]->type == REDIS_REPLY_INTEGER &&
                    r->element[gate_idx]->integer == 1) {
                    chain_durable_sent = 1;
                    migNotifyOrchestratorIfAny(mig, "CHAIN_DURABLE",
                                               (long long) mig->n_slots);
                }
                if (state_str && strcmp(state_str, "done") == 0) {
                    done = 1;
                    /* C3: donor crash after the recipient reported the range durable,
                     * before TXN_DONE commits here. */
                    rdmaTestHook("before_txn_done", mig->id);
                    /* Protocol log: donor sees recipient acked done. All
                     * donor replicas record the session close. */
                    char mgn_payload[64];
                    snprintf(mgn_payload, sizeof(mgn_payload),
                             "sess=%lld", mig->id);
                    (void) rdmaMgnLogSyncRetry("TXN_DONE", mgn_payload, 3);
                    /* S2 resume: the crashed session it replaced is now complete
                     * too — close it so a later promotion doesn't resume it again. */
                    if (mig->resume_of_sess > 0) {
                        snprintf(mgn_payload, sizeof(mgn_payload),
                                 "sess=%lld", mig->resume_of_sess);
                        (void) rdmaMgnLogSyncRetry("TXN_DONE", mgn_payload, 3);
                    }
                }
                else if (state_str && strcmp(state_str, "failed") == 0) {
                    backpatch_err = sdscatfmt(sdsempty(),
                        "recipient backpatch FAILED: %s",
                        (r->element[5]->str ? r->element[5]->str : "(no detail)"));
                    freeReplyObject(r);
                    break;
                }
            }
            freeReplyObject(r);
            if (!done) {
                usleep(10000);
                polls++;
            }
        }
        if (backpatch_err) {
            migFail(mig, backpatch_err);
            return NULL;
        }
        if (!done) {
            /* B#1 donor re-home: the recipient leader died mid-backpatch. */
            if (donorRehomeReship(mig, "backpatch", 30000, 0)) return NULL;
            migFail(mig, sdsnew("recipient leader dead and no re-home endpoint "
                                "recorded within 30s"));
            return NULL;
        }
    }

    /* Donor migration DONE: backpatch is genuinely applied on the recipient.
     * Flip the donor's slot meta state back to STABLE for the migrated slots.
     * With state=STABLE, the slot_meta bypass at cluster.c:1326 stops firing
     * on this node — reads fall through to standard cluster routing, which
     * returns MOVED → recipient (since the cluster table was flipped at FLIP
     * time). JedisCluster refreshes once per slot and all subsequent client
     * traffic on those slots routes to the recipient.
     *
     * Direct byte-write rather than per-slot slotMigStateSet to avoid 1365
     * lock cycles racing with the donor's main thread serving live client
     * traffic. */
    /* Slot-meta cleanup is a vanilla-cluster concept; AqRaft donors (no
     * server.cluster) don't maintain slot_mig_state / slot_peer_endpoint. */
    if (server.cluster != NULL) {
        for (int i = 0; i < mig->n_slots; i++) {
            int s = mig->chosen[i];
            server.cluster->slot_mig_state[s] = (uint8_t) SLOT_STATE_STABLE;
            server.cluster->slot_peer_endpoint[s][0] = '\0';
        }
    }

    /* NOTE: previously cleared migrating_slots_to[] here to close the
     * ~5.5% throughput gap vs 4-node-baseline (the cluster.c routing
     * walks importing_slot/v2_src_serving branches when this is set).
     * Reverted because it broke quorum: ~10s after cleanup, the
     * cluster marked the recipient as failing. Root cause not yet
     * identified — likely a routing interaction post-FLIP+post-cleanup
     * that causes redis3's main thread to fall behind on cluster
     * heartbeats. Keep migrating_slots_to[] set for now. */

    (void) rdmaNarrowSync(sess_lo, sess_hi);

    pthread_mutex_lock(&mig->mu);
    mig->state = RDMA_MIG_DONE;
    mig->t_ended = time(NULL);
    pthread_mutex_unlock(&mig->mu);
    serverLog(LL_NOTICE,
        "RDMA MIGRATE worker: id=%lld DONE n_slots=%d", mig->id, mig->n_slots);
    warmUnpinSlots(mig->chosen, mig->n_slots);
    migNotifyOrchestratorIfAny(mig, "DONE", (long long) mig->n_slots);
    return NULL;
}

/* ---- public commands ------------------------------------------------- */

/* RDMA MIGRATE recipient-host recipient-port n-slots
 *   [--orchestrator orch-host:orch-port orch-id]
 *
 * The optional --orchestrator triplet is set by `RDMA MIGRATE-ALL` when a
 * peer donor is dispatched from the orchestrator node; on entering
 * DONE/FAILED the worker dials back to the orchestrator with
 * `RDMA MIGRATE-COMPLETE`. When not set the command behaves identically
 * to the legacy 5-arg form (full backwards compatibility). */
/* Core dispatch routine extracted from rdmaMigrateCommand so that the
 * orchestrator (RDMA MIGRATE-ALL) can drive its OWN local migration
 * without going through a hiredis loopback (which would deadlock — the
 * orchestrator command is currently holding the event loop and can't
 * service its own dial-back).
 *
 * On success: returns the new migration's id and `*err_out` is NULL.
 * On failure: returns -1 and `*err_out` is a static string with the
 * cause. The function owns `orch_endpoint` (takes it; caller must not
 * free it after a successful call). On failure the function frees it. */
static long long startLocalMigration(const char *host, int port, int n_slots,
                                     sds orch_endpoint, long long orch_id,
                                     int start_delay_ms,
                                     const char **err_out,
                                     const int *want_slots,
                                     long long resume_of_sess) {
    *err_out = NULL;

    /* AqRaft-aware guard: ok if either vanilla-cluster is up OR
     * redisraft-mode slot config is set. */
    int aqraft_ok = (server.rdma_migration_redisraft_mode &&
                     server.rdma_migration_redisraft_slots != NULL &&
                     sdslen(server.rdma_migration_redisraft_slots) > 0);
    if ((server.cluster == NULL || server.cluster->myself == NULL) && !aqraft_ok) {
        if (orch_endpoint) sdsfree(orch_endpoint);
        *err_out = "cluster mode not enabled on this node";
        return -1;
    }

    /* AqRaft multi-round (server-side offset): skip the first
     * server.rdma_reshard_migrated owned slots — the ones prior rounds of THIS
     * reshard already migrated — and take the next n_slots. This lets ansible
     * fire each round back-to-back (no inter-round NARROW needed for chunk
     * selection; NARROW + EVICT are batched once at the end), collapsing the
     * inter-round gap to a dispatch+poll (~0.2s). The donor self-advances the
     * counter so successive RDMA MIGRATE-ALLs pick successive chunks. Reset to 0
     * (CONFIG SET rdma-reshard-migrated 0) before round 0. */
    int *chosen = zmalloc((size_t) n_slots * sizeof(int));
    int picked = 0;
    if (want_slots != NULL) {
        /* B#1 recovery re-ship: migrate the crashed session's EXACT slots (still
         * owned — the donor never evicted after the failed migration), not the
         * offset-based next chunk. Do NOT advance the reshard offset. */
        clusterTopoLockRead();
        for (int i = 0; i < n_slots; i++)
            if (rdmaMigrationOwnsSlot(want_slots[i])) chosen[picked++] = want_slots[i];
        clusterTopoUnlock();
        if (picked < n_slots) {
            zfree(chosen);
            if (orch_endpoint) sdsfree(orch_endpoint);
            *err_out = "recovery: self no longer owns all requested slots";
            return -1;
        }
    } else {
        int reshard_skip = server.rdma_reshard_migrated;
        int seen_owned = 0;
        clusterTopoLockRead();
        for (int i = 0; i < CLUSTER_SLOTS && picked < n_slots; i++) {
            if (rdmaMigrationOwnsSlot(i)) {
                if (seen_owned++ < reshard_skip) continue;   /* already migrated by a prior round */
                chosen[picked++] = i;
            }
        }
        clusterTopoUnlock();
        if (picked < n_slots) {
            zfree(chosen);
            if (orch_endpoint) sdsfree(orch_endpoint);
            *err_out = "self owns fewer slots than requested (after reshard offset)";
            return -1;
        }
        server.rdma_reshard_migrated += n_slots;   /* advance offset for the next round */
    }

    char canon_host_buf[64];
    host = rdmaLinkHostCanon(host, canon_host_buf, sizeof(canon_host_buf));
    sds key = sdscatfmt(sdsempty(), "%s:%i", host, port);
    rdmaOutboundLink *L = dictFetchValue(server.rdma_outbound_links, key);
    if (L != NULL && L->broken) {
        /* A previous migration's RDMA write on this link failed, so its QP is in
         * the error state and every later write would be flushed: every later
         * round to this recipient failed the same way. Open a new link. The old
         * object is left allocated (a finished worker may still point at it),
         * only dropped from the cache; the startup source pool it adopted is
         * handed back so the new link adopts it instead of registering another. */
        pthread_mutex_lock(&L->mu);
        if (g_src_prereg_pool != NULL && L->src_mr_pool == g_src_prereg_pool) {
            L->src_mr_pool = NULL;
            L->src_mr_pool_bytes = 0;
            L->src_mr_parent = NULL;
            L->src_mr_used_blocks = 0;
            memset(L->source_buffers, 0, sizeof(L->source_buffers));
            atomic_store(&g_src_prereg_state, SRC_PREREG_READY);
        }
        pthread_mutex_unlock(&L->mu);
        serverLog(LL_WARNING, "RDMA MIGRATE: outbound link to %s:%d had a failed RDMA write; "
                  "opening a new one", host, port);
        rdmaOutboundLink *NL = rdmaOutboundLinkOpen(host, port);
        if (NL == NULL) {
            sdsfree(key);
            zfree(chosen);
            if (orch_endpoint) sdsfree(orch_endpoint);
            *err_out = "could not re-establish outbound RDMA link (see server log)";
            return -1;
        }
        /* Swap the new link into the cache entry in place: the entry keeps its
         * key, and the old link is not freed (a finished worker may still hold
         * it). Deleting the entry instead crashed in the dict's free path. */
        dictEntry *bde = dictFind(server.rdma_outbound_links, key);
        if (bde) dictSetVal(server.rdma_outbound_links, bde, NL);
        L = NL;   /* falls through to the "already cached" branch: key not inserted */
    }
    if (L == NULL) {
        L = rdmaOutboundLinkOpen(host, port);
        if (L == NULL) {
            sdsfree(key);
            zfree(chosen);
            if (orch_endpoint) sdsfree(orch_endpoint);
            *err_out = "could not establish outbound RDMA link (see server log)";
            return -1;
        }
        dictAdd(server.rdma_outbound_links, key, L);
    } else {
        sdsfree(key);
    }

    /* A resumed session goes to the recipient group's CURRENT leader. If the
     * startup-registered source pool is still held by a link to a previous leader
     * (it adopted the pool at warm-up, then that leader died), take it back so
     * this link adopts it. Otherwise the re-ship mmaps and registers a new pool,
     * which stalls this donor for 1.5-4 s in the middle of the recovery. */
    if (resume_of_sess > 0 && g_src_prereg_pool != NULL) {
        dictIterator *di = dictGetIterator(server.rdma_outbound_links);
        dictEntry *de;
        while ((de = dictNext(di)) != NULL) {
            rdmaOutboundLink *Lo = dictGetVal(de);
            if (Lo == NULL || Lo == L) continue;
            pthread_mutex_lock(&Lo->mu);
            if (Lo->src_mr_pool == g_src_prereg_pool) {
                Lo->src_mr_pool = NULL;
                Lo->src_mr_pool_bytes = 0;
                Lo->src_mr_parent = NULL;
                Lo->src_mr_used_blocks = 0;
                memset(Lo->source_buffers, 0, sizeof(Lo->source_buffers));
                atomic_store(&g_src_prereg_state, SRC_PREREG_READY);
                serverLog(LL_NOTICE, "AqRaft resume: startup source pool taken back from the "
                          "link to a previous recipient leader for the re-ship to %s:%d", host, port);
            }
            pthread_mutex_unlock(&Lo->mu);
        }
        dictReleaseIterator(di);
    }

    rdmaMigration *mig = zcalloc(sizeof(*mig));
    mig->id        = server.rdma_migration_next_id++;
    mig->addr      = sdscatfmt(sdsempty(), "%s:%i", host, port);
    mig->host      = sdsnew(host);
    mig->port      = port;
    mig->n_slots   = n_slots;
    mig->chosen    = chosen;
    mig->L         = L;
    mig->orchestrator_endpoint = orch_endpoint;   /* takes ownership */
    mig->orchestrator_orch_id  = orch_id;
    mig->start_delay_ms        = (start_delay_ms > 0) ? start_delay_ms : 0;
    mig->resume_of_sess        = (resume_of_sess > 0) ? resume_of_sess : 0;
    /* Writes redirected by this donor for these slots go to this recipient
     * (the leader we ship to; on a re-home, the new leader). */
    rdmaRedirectHintSet(mig->chosen, mig->n_slots, host, port);
    pthread_mutex_init(&mig->mu, NULL);
    mig->state     = RDMA_MIG_INIT;
    mig->registered = 0;
    mig->err       = NULL;
    mig->t_started = time(NULL);
    mig->t_ended   = 0;

    sds dict_key = sdsfromlonglong(mig->id);
    dictAdd(server.rdma_migrations, dict_key, mig);
    server.rdma_migration_last_id = mig->id;

    if (pthread_create(&mig->thr, NULL, migrationWorker, mig) != 0) {
        dictDelete(server.rdma_migrations, dict_key);
        *err_out = "pthread_create failed";
        return -1;
    }
    pthread_detach(mig->thr);
    return mig->id;
}

void rdmaMigrateCommand(client *c) {
    /* Accepted argcs:
     *   5  : RDMA MIGRATE host port n-slots
     *   7  : RDMA MIGRATE host port n-slots --start-delay-ms N
     *   8  : RDMA MIGRATE host port n-slots --orchestrator ep id
     *   10 : RDMA MIGRATE host port n-slots --orchestrator ep id --start-delay-ms N
     */
    if (c->argc != 5 && c->argc != 7 && c->argc != 8 && c->argc != 10) {
        addReplyError(c, "syntax: RDMA MIGRATE recipient-host recipient-port n-slots "
                         "[--orchestrator orch-host:orch-port orch-id] "
                         "[--start-delay-ms N]");
        return;
    }
    const char *host = c->argv[2]->ptr;
    long long port_ll, n_slots_ll;
    if (getLongLongFromObject(c->argv[3], &port_ll) != C_OK ||
        port_ll <= 0 || port_ll > 65535) {
        addReplyError(c, "port out of range");
        return;
    }
    if (getLongLongFromObject(c->argv[4], &n_slots_ll) != C_OK ||
        n_slots_ll <= 0 || n_slots_ll > CLUSTER_SLOTS) {
        addReplyError(c, "n-slots out of range");
        return;
    }
    int port = (int) port_ll;
    int n_slots = (int) n_slots_ll;

    sds       orch_endpoint  = NULL;
    long long orch_id        = 0;
    long long start_delay_ms = 0;

    int idx = 5;
    /* Optional --orchestrator block (3 tokens). */
    if (c->argc >= 8 && strcasecmp(c->argv[5]->ptr, "--orchestrator") == 0) {
        orch_endpoint = sdsdup((sds) c->argv[6]->ptr);
        if (getLongLongFromObject(c->argv[7], &orch_id) != C_OK || orch_id <= 0) {
            sdsfree(orch_endpoint);
            addReplyError(c, "orchestrator id must be a positive integer");
            return;
        }
        idx = 8;
    }
    /* Optional --start-delay-ms block (2 tokens). */
    if (c->argc > idx) {
        if (c->argc != idx + 2 ||
            strcasecmp(c->argv[idx]->ptr, "--start-delay-ms") != 0 ||
            getLongLongFromObject(c->argv[idx + 1], &start_delay_ms) != C_OK ||
            start_delay_ms < 0 || start_delay_ms > 600000) {
            if (orch_endpoint) sdsfree(orch_endpoint);
            addReplyError(c, "--start-delay-ms must be in [0..600000] (ms)");
            return;
        }
    }

    const char *err = NULL;
    long long mig_id = startLocalMigration(host, port, n_slots,
                                           orch_endpoint, orch_id,
                                           (int) start_delay_ms, &err, NULL, 0);
    if (mig_id < 0) {
        addReplyError(c, err ? err : "RDMA MIGRATE: dispatch failed");
        return;
    }
    addReplyStatusFormat(c, "OK migration_id=%lld running (n_slots=%d, %s:%d, start_delay_ms=%d)",
                         mig_id, n_slots, host, port, (int) start_delay_ms);
}

/* RDMA MIGRATE-STATUS [migration_id] */
void rdmaMigrateStatusCommand(client *c) {
    if (c->argc > 3) {
        addReplyError(c, "syntax: RDMA MIGRATE-STATUS [migration_id]");
        return;
    }

    long long want_id;
    if (c->argc == 3) {
        if (getLongLongFromObject(c->argv[2], &want_id) != C_OK || want_id <= 0) {
            addReplyError(c, "migration_id must be a positive integer");
            return;
        }
    } else {
        want_id = server.rdma_migration_last_id;
        if (want_id == 0) {
            addReplyError(c, "no migrations have been dispatched yet");
            return;
        }
    }

    sds key = sdsfromlonglong(want_id);
    rdmaMigration *mig = dictFetchValue(server.rdma_migrations, key);
    sdsfree(key);
    if (mig == NULL) {
        addReplyErrorFormat(c, "no such migration id: %lld", want_id);
        return;
    }

    pthread_mutex_lock(&mig->mu);
    const char *state = migStateName(mig->state);
    int registered   = mig->registered;
    int n_slots      = mig->n_slots;
    sds err_copy     = mig->err ? sdsdup(mig->err) : sdsempty();
    time_t t_started = mig->t_started;
    time_t t_ended   = mig->t_ended;
    int slot_first   = (n_slots > 0) ? mig->chosen[0] : -1;
    int slot_last    = (n_slots > 0) ? mig->chosen[n_slots - 1] : -1;
    pthread_mutex_unlock(&mig->mu);

    long long elapsed = (long long) ((t_ended ? t_ended : time(NULL)) - t_started);

    /* 8-element flat reply: state, registered, n_slots, slot_first, slot_last,
     * elapsed_seconds, ended (0 if still running), err (empty if none). */
    addReplyArrayLen(c, 8);
    addReplyBulkCString(c, state);
    addReplyLongLong(c, registered);
    addReplyLongLong(c, n_slots);
    addReplyLongLong(c, slot_first);
    addReplyLongLong(c, slot_last);
    addReplyLongLong(c, elapsed);
    addReplyLongLong(c, t_ended ? 1 : 0);
    addReplyBulkSds(c, err_copy);
    /* err_copy is consumed by addReplyBulkSds (it takes ownership of the sds). */
}

/* Dict valDestructor for server.rdma_migrations. */
void rdmaMigrationFree(dict *d, void *v) {
    (void) d;
    rdmaMigration *mig = v;
    if (mig == NULL) return;
    /* mig->chosen is freed here; the worker only reads it. By the time the
     * dict frees this entry (server shutdown, manual eviction), the worker
     * has either DONE or FAILED — we don't attempt to cancel in-flight
     * threads. */
    if (mig->chosen) zfree(mig->chosen);
    if (mig->addr)   sdsfree(mig->addr);
    if (mig->host)   sdsfree(mig->host);
    if (mig->err)    sdsfree(mig->err);
    if (mig->orchestrator_endpoint) sdsfree(mig->orchestrator_endpoint);
    pthread_mutex_destroy(&mig->mu);
    zfree(mig);
}

/* ====================================================================== *
 *  Server-side reshard orchestrator: RDMA MIGRATE-ALL                    *
 *                                                                        *
 *  Replaces ansible's per-source serial loop with a single redis command *
 *  that dispatches RDMA MIGRATE to N donors (self + peer-host:port list) *
 *  in parallel. Each peer donor's worker thread, on entering DONE or     *
 *  FAILED, dials back to this orchestrator with RDMA MIGRATE-COMPLETE.   *
 *  Ansible polls one aggregated status command instead of N separate    *
 *  MIGRATE-STATUS polls.                                                 *
 * ====================================================================== */

static const char *orchStateName(rdmaOrchestrationState s) {
    switch (s) {
        case RDMA_ORCH_INIT:        return "INIT";
        case RDMA_ORCH_DISPATCHING: return "DISPATCHING";
        case RDMA_ORCH_RUNNING:     return "RUNNING";
        case RDMA_ORCH_DONE:        return "DONE";
        case RDMA_ORCH_FAILED:      return "FAILED";
    }
    return "?";
}

/* Helper: parse "host:port" → (host_buf, port). Returns -1 on parse error. */
static int parseHostPort(const char *s, char *host_buf, size_t host_buf_sz, int *port_out) {
    const char *colon = strrchr(s, ':');
    if (!colon) return -1;
    size_t hostlen = (size_t) (colon - s);
    if (hostlen == 0 || hostlen >= host_buf_sz) return -1;
    memcpy(host_buf, s, hostlen);
    host_buf[hostlen] = '\0';
    int p = atoi(colon + 1);
    if (p <= 0 || p > 65535) return -1;
    *port_out = p;
    return 0;
}

/* Dispatch RDMA MIGRATE to a peer donor over hiredis TCP. Returns the
 * peer's migration id on success, -1 on failure (and sets *err_out to a
 * borrowed static string describing the failure). The connection is
 * closed before returning — short-lived, one-shot.
 *
 * `rdma_port` is the per-source RDMA port this donor should tell the
 * recipient to bind for it. The function does a CONFIG SET first to
 * avoid the recipient-port-collision that happens if all donors default
 * to the same port (17777). */
static long long orchDispatchPeer(const char *peer_host, int peer_port,
                                  const char *recipient_host, int recipient_port,
                                  int n_slots, int rdma_port,
                                  const char *orch_endpoint, long long orch_id,
                                  int start_delay_ms,
                                  const char **err_out) {
    *err_out = NULL;
    struct timeval tv = {.tv_sec = 5, .tv_usec = 0};
    redisContext *cc = redisConnectWithTimeout(peer_host, peer_port, tv);
    if (cc == NULL || cc->err) {
        *err_out = "peer connect failed";
        if (cc) redisFree(cc);
        return -1;
    }
    redisSetTimeout(cc, tv);

    /* Set the per-source RDMA port BEFORE dispatching MIGRATE — otherwise
     * the second/third concurrent donor will collide with the first on
     * the recipient's RDMA listener. */
    {
        redisReply *cfg = redisCommand(cc,
            "CONFIG SET rdma-migration-port %d", rdma_port);
        if (cfg == NULL) {
            *err_out = "peer CONFIG SET timed out";
            redisFree(cc);
            return -1;
        }
        int ok = (cfg->type == REDIS_REPLY_STATUS && strcasecmp(cfg->str, "OK") == 0);
        freeReplyObject(cfg);
        if (!ok) {
            *err_out = "peer CONFIG SET failed";
            redisFree(cc);
            return -1;
        }
    }

    redisReply *r = redisCommand(cc,
        "RDMA MIGRATE %s %d %d --orchestrator %s %lld --start-delay-ms %d",
        recipient_host, recipient_port, n_slots,
        orch_endpoint, orch_id, start_delay_ms);
    long long peer_mig_id = -1;
    if (r == NULL) {
        *err_out = "peer dispatch timed out";
    } else if (r->type == REDIS_REPLY_ERROR) {
        *err_out = "peer returned -ERR";
        serverLog(LL_WARNING, "RDMA MIGRATE-ALL: peer %s:%d returned -ERR: %s",
                  peer_host, peer_port, r->str);
    } else if (r->type == REDIS_REPLY_STATUS || r->type == REDIS_REPLY_STRING) {
        /* Reply form: "OK migration_id=<N> running (...)". */
        const char *p = strstr(r->str, "migration_id=");
        if (p) {
            peer_mig_id = strtoll(p + strlen("migration_id="), NULL, 10);
        }
        if (peer_mig_id <= 0) {
            *err_out = "could not parse migration_id from peer reply";
            peer_mig_id = -1;
        }
    } else {
        *err_out = "unexpected peer reply type";
    }
    if (r) freeReplyObject(r);
    redisFree(cc);
    return peer_mig_id;
}

/* AqRaft completion-driven dispatch: the sequencer dispatches each peer
 * donor the instant the prior donor reaches terminal state — strictly
 * sequential, zero idle gap, zero overlap. Replaces the fixed per-peer
 * stagger when server.rdma_migration_peer_stagger_ms == 0. Spawned by
 * orchAllocateAndDispatch after SELF is dispatched; runs detached on its
 * own thread so the orchestrator's main-thread MIGRATE-ALL handler returns
 * immediately. Owns all sds and the arg block. */
typedef struct {
    rdmaOrchestration *orch;    /* not owned; lifetime managed by orch dict */
    int                n_peers;
    sds               *peer_endpoints; /* owned: n_peers entries + the array */
    char               recipient_host[256];
    int                recipient_port;
    int                n_slots_per_source;
    sds                self_endpoint;  /* owned */
    int                rdma_port_base;
} orchSequencerArg;

static void *orchSequencerMain(void *arg) {
    orchSequencerArg *sa = (orchSequencerArg *) arg;
    rdmaOrchestration *orch = sa->orch;

    /* donors[0] = self; peer i lives at donors[i+1]. To dispatch peer i we
     * wait for donors[i] (the prior donor in the chain) to reach terminal. */
    for (int i = 0; i < sa->n_peers; i++) {
        /* Spin-wait for the prior donor's terminal flag. 10ms poll is fine —
         * a per-donor cycle is hundreds of ms to seconds. */
        /* AqRaft Round 2: gate on chain_durable OR terminal, not terminal
         * alone. chain_durable means the prior donor's data is merged on the
         * recipient and chain-replicated to a majority; only its metadata-only
         * MGN_RECP_DURABLE raft append is still in flight. Dispatching the next
         * donor now overlaps that raft round-trip with the next donor's
         * PREP+TRANSFER. terminal is still honored so a FAILED prior donor
         * (which may never go chain_durable) doesn't stall the chain. */
        while (1) {
            pthread_mutex_lock(&orch->mu);
            int ready = orch->donors[i].chain_durable || orch->donors[i].terminal;
            pthread_mutex_unlock(&orch->mu);
            if (ready) break;
            struct timespec ts = { .tv_sec = 0, .tv_nsec = 10 * 1000 * 1000 };
            nanosleep(&ts, NULL);
        }

        /* Dispatch peer i with zero start delay — the wait above is the only
         * sequencing point we need. */
        char host_buf[256]; int peer_port;
        if (parseHostPort(sa->peer_endpoints[i], host_buf, sizeof(host_buf), &peer_port) != 0) {
            serverLog(LL_WARNING,
                "RDMA MIGRATE-ALL (completion-driven): bad peer endpoint '%s'",
                sa->peer_endpoints[i]);
            pthread_mutex_lock(&orch->mu);
            orch->donors[i + 1].terminal = 1;
            orch->donors[i + 1].terminal_state = RDMA_MIG_FAILED;
            orch->donors[i + 1].err = sdsnew("bad endpoint format");
            orch->n_terminal++;
            orch->n_failed++;
            pthread_mutex_unlock(&orch->mu);
            continue;
        }
        int peer_rdma_port = sa->rdma_port_base + 1 + i;
        const char *perr = NULL;
        long long peer_mig_id = orchDispatchPeer(host_buf, peer_port,
                                                 sa->recipient_host, sa->recipient_port,
                                                 sa->n_slots_per_source, peer_rdma_port,
                                                 sa->self_endpoint, orch->id,
                                                 0 /* zero start delay — gapless */,
                                                 &perr);
        pthread_mutex_lock(&orch->mu);
        if (peer_mig_id < 0) {
            serverLog(LL_WARNING,
                "RDMA MIGRATE-ALL (completion-driven): failed to dispatch to %s: %s",
                sa->peer_endpoints[i], perr ? perr : "?");
            orch->donors[i + 1].terminal = 1;
            orch->donors[i + 1].terminal_state = RDMA_MIG_FAILED;
            orch->donors[i + 1].err = sdsnew(perr ? perr : "dispatch failed");
            orch->n_terminal++;
            orch->n_failed++;
        } else {
            orch->donors[i + 1].migration_id = peer_mig_id;
            serverLog(LL_NOTICE,
                "RDMA MIGRATE-ALL (completion-driven): dispatched peer %d (%s) "
                "after donor %d terminal",
                i, sa->peer_endpoints[i], i);
        }
        pthread_mutex_unlock(&orch->mu);
    }

    /* Cleanup owned state. */
    for (int i = 0; i < sa->n_peers; i++) sdsfree(sa->peer_endpoints[i]);
    zfree(sa->peer_endpoints);
    sdsfree(sa->self_endpoint);
    zfree(sa);
    return NULL;
}

/* Allocate, dispatch, and register an orchestration. Returns the
 * orchestration id on success; 0 on failure with an error reply already
 * sent to the client `c`. */
static long long orchAllocateAndDispatch(client *c,
                                         const char *recipient_host, int recipient_port,
                                         int n_slots_per_source,
                                         sds *peer_endpoints, int n_peers)
{
    /* Figure out our own endpoint to pass to peers. Prefer the cluster
     * node's announced ip+port; fall back to bindaddr. */
    int aqraft_ok = (server.rdma_migration_redisraft_mode &&
                     server.rdma_migration_redisraft_slots != NULL &&
                     sdslen(server.rdma_migration_redisraft_slots) > 0);
    if ((server.cluster == NULL || server.cluster->myself == NULL) && !aqraft_ok) {
        addReplyError(c, "cluster mode not enabled on this node");
        return 0;
    }
    char self_host[256];
    int  self_port = server.port;     /* the client port we accept commands on */
    if (server.cluster != NULL && server.cluster->myself != NULL) {
        clusterNode *me = server.cluster->myself;
        if (me->ip && me->ip[0])
            snprintf(self_host, sizeof(self_host), "%s", me->ip);
        else
            snprintf(self_host, sizeof(self_host), "127.0.0.1");
    } else {
        /* AqRaft: fall back to hostname for self ip. */
        if (gethostname(self_host, sizeof(self_host)) != 0)
            snprintf(self_host, sizeof(self_host), "127.0.0.1");
        self_host[sizeof(self_host) - 1] = '\0';
    }
    sds self_endpoint = sdscatfmt(sdsempty(), "%s:%i", self_host, self_port);

    /* Allocate the orchestration. n_donors = self + n_peers. */
    int n_donors = 1 + n_peers;
    rdmaOrchestration *orch = zcalloc(sizeof(*orch));
    orch->id = server.rdma_orchestration_next_id++;
    orch->n_donors = n_donors;
    orch->donors = zcalloc((size_t) n_donors * sizeof(orch->donors[0]));
    pthread_mutex_init(&orch->mu, NULL);
    orch->state = RDMA_ORCH_INIT;
    orch->t_started = time(NULL);

    /* Slot 0 = self; subsequent slots = peers. */
    char self_name[CLUSTER_NAMELEN + 1];
    rdmaMigrationSelfName(self_name);
    orch->donors[0].endpoint = sdsdup(self_endpoint);
    orch->donors[0].node_id  = sdsnewlen(self_name, CLUSTER_NAMELEN);
    orch->donors[0].is_local = 1;
    orch->donors[0].migration_id = 0;     /* set after self-dispatch */

    for (int i = 0; i < n_peers; i++) {
        orch->donors[i + 1].endpoint = sdsdup(peer_endpoints[i]);
        orch->donors[i + 1].node_id  = NULL;
        orch->donors[i + 1].is_local = 0;
    }

    /* Register before dispatching so MIGRATE-COMPLETE callbacks can find us. */
    sds dict_key = sdsfromlonglong(orch->id);
    dictAdd(server.rdma_orchestrations, dict_key, orch);
    server.rdma_orchestration_last_id = orch->id;

    orch->state = RDMA_ORCH_DISPATCHING;

    /* Per-donor RDMA ports. Same base as the legacy playbook (17777) so
     * the recipient's binding behaviour is identical. Self takes index 0
     * (matching the existing single-source path), peers take 1.. n_peers.
     * This must be different per donor because all donors send INIT-SERVER
     * to the recipient and the recipient binds the requested port. */
    const int RDMA_PORT_BASE = 17777;

    /* Dispatch to peer donors first (so they're already in-flight while we
     * set up our own).
     *
     * AqRaft Patch 22: server-side stagger. Each peer is stamped with a
     * per-peer start delay so peers don't all start RDMA-WRITEing the
     * recipient simultaneously. Self gets delay=0 (runs immediately).
     * Stagger amount is from CONFIG rdma-migration-peer-stagger-ms
     * (default 10000ms, 0 disables). Peer i gets (i+1)*stagger. */
    const int PEER_STAGGER_MS = server.rdma_migration_peer_stagger_ms;
    int n_dispatched = 0;

    if (PEER_STAGGER_MS == 0) {
        /* AqRaft COMPLETION-DRIVEN sequential dispatch (PEER_STAGGER_MS=0):
         * dispatch SELF first; spawn a sequencer thread that dispatches each
         * peer the moment the prior donor reaches terminal state. Donors run
         * strictly sequentially with zero idle gap (vs the fixed-stagger
         * path's idle gap when per-donor work < stagger) and zero overlap
         * (vs the simultaneous-donors crash at stagger=0 in the old code).
         * See orchSequencerMain above. */
        server.rdma_migration_port = RDMA_PORT_BASE;
        const char *self_err = NULL;
        sds self_orch_ep = sdsdup(self_endpoint);
        long long self_mig_id = startLocalMigration(recipient_host, recipient_port,
                                                    n_slots_per_source,
                                                    self_orch_ep, orch->id,
                                                    0, &self_err, NULL, 0);
        if (self_mig_id < 0) {
            serverLog(LL_WARNING, "RDMA MIGRATE-ALL: self dispatch failed: %s",
                      self_err ? self_err : "?");
            orch->donors[0].terminal = 1;
            orch->donors[0].terminal_state = RDMA_MIG_FAILED;
            orch->donors[0].err = sdsnew(self_err ? self_err : "self dispatch failed");
            orch->n_terminal++;
            orch->n_failed++;
        } else {
            orch->donors[0].migration_id = self_mig_id;
            n_dispatched++;
        }

        if (n_peers > 0) {
            orchSequencerArg *sa = zcalloc(sizeof(*sa));
            sa->orch = orch;
            sa->n_peers = n_peers;
            sa->peer_endpoints = zcalloc((size_t) n_peers * sizeof(sds));
            for (int i = 0; i < n_peers; i++) sa->peer_endpoints[i] = sdsdup(peer_endpoints[i]);
            snprintf(sa->recipient_host, sizeof(sa->recipient_host), "%s", recipient_host);
            sa->recipient_port = recipient_port;
            sa->n_slots_per_source = n_slots_per_source;
            sa->self_endpoint = sdsdup(self_endpoint);
            sa->rdma_port_base = RDMA_PORT_BASE;
            pthread_t tid;
            if (pthread_create(&tid, NULL, orchSequencerMain, sa) != 0) {
                serverLog(LL_WARNING,
                    "RDMA MIGRATE-ALL: completion-driven sequencer spawn failed; "
                    "marking %d peers as failed", n_peers);
                for (int i = 0; i < n_peers; i++) {
                    sdsfree(sa->peer_endpoints[i]);
                    orch->donors[i + 1].terminal = 1;
                    orch->donors[i + 1].terminal_state = RDMA_MIG_FAILED;
                    orch->donors[i + 1].err = sdsnew("sequencer spawn failed");
                    orch->n_terminal++;
                    orch->n_failed++;
                }
                zfree(sa->peer_endpoints);
                sdsfree(sa->self_endpoint);
                zfree(sa);
            } else {
                pthread_detach(tid);
                /* Don't pre-bump n_dispatched for peers — the sequencer
                 * dispatches them asynchronously and reports actual
                 * outcomes into orch state via the same terminal/migration_id
                 * fields. Self alone keeps orch in RUNNING below. */
            }
        }
    } else {
        /* Legacy fixed-stagger dispatch (PEER_STAGGER_MS > 0): each peer is
         * stamped with start_delay_ms = (i+1)*PEER_STAGGER_MS. Self runs
         * immediately. Kept for back-compat; new default is the
         * completion-driven path above (PEER_STAGGER_MS=0). */
        for (int i = 0; i < n_peers; i++) {
            char host_buf[256]; int peer_port;
            if (parseHostPort(peer_endpoints[i], host_buf, sizeof(host_buf), &peer_port) != 0) {
                serverLog(LL_WARNING, "RDMA MIGRATE-ALL: bad peer endpoint '%s'",
                          peer_endpoints[i]);
                orch->donors[i + 1].terminal = 1;
                orch->donors[i + 1].terminal_state = RDMA_MIG_FAILED;
                orch->donors[i + 1].err = sdsnew("bad endpoint format");
                orch->n_terminal++;
                orch->n_failed++;
                continue;
            }
            int peer_rdma_port = RDMA_PORT_BASE + 1 + i;
            int peer_delay_ms = (i + 1) * PEER_STAGGER_MS;
            const char *perr = NULL;
            long long peer_mig_id = orchDispatchPeer(host_buf, peer_port,
                                                     recipient_host, recipient_port,
                                                     n_slots_per_source, peer_rdma_port,
                                                     self_endpoint, orch->id,
                                                     peer_delay_ms,
                                                     &perr);
            if (peer_mig_id < 0) {
                serverLog(LL_WARNING, "RDMA MIGRATE-ALL: failed to dispatch to %s: %s",
                          peer_endpoints[i], perr ? perr : "?");
                orch->donors[i + 1].terminal = 1;
                orch->donors[i + 1].terminal_state = RDMA_MIG_FAILED;
                orch->donors[i + 1].err = sdsnew(perr ? perr : "dispatch failed");
                orch->n_terminal++;
                orch->n_failed++;
            } else {
                orch->donors[i + 1].migration_id = peer_mig_id;
                n_dispatched++;
            }
        }

        /* Dispatch self in-process, NOT via hiredis loopback. The orchestrator
         * command currently holds the event loop, so a hiredis dial-back to
         * ourselves would deadlock waiting for the listener to accept the new
         * connection. startLocalMigration sets up and detaches the worker
         * thread without going through redis-cli.
         *
         * Set our own rdma-migration-port to the base value first so the
         * recipient binds a port that doesn't collide with the peers'. */
        server.rdma_migration_port = RDMA_PORT_BASE;
        const char *self_err = NULL;
        sds self_orch_ep = sdsdup(self_endpoint);   /* startLocalMigration takes ownership */
        long long self_mig_id = startLocalMigration(recipient_host, recipient_port,
                                                    n_slots_per_source,
                                                    self_orch_ep, orch->id,
                                                    0, &self_err, NULL, 0);
        if (self_mig_id < 0) {
            serverLog(LL_WARNING, "RDMA MIGRATE-ALL: self dispatch failed: %s",
                      self_err ? self_err : "?");
            orch->donors[0].terminal = 1;
            orch->donors[0].terminal_state = RDMA_MIG_FAILED;
            orch->donors[0].err = sdsnew(self_err ? self_err : "self dispatch failed");
            orch->n_terminal++;
            orch->n_failed++;
        } else {
            orch->donors[0].migration_id = self_mig_id;
            n_dispatched++;
        }
    }

    orch->state = (n_dispatched == 0) ? RDMA_ORCH_FAILED : RDMA_ORCH_RUNNING;
    if (orch->n_terminal == orch->n_donors) {
        /* All donors failed to dispatch — already terminal. */
        orch->state = (orch->n_failed > 0) ? RDMA_ORCH_FAILED : RDMA_ORCH_DONE;
        orch->t_ended = time(NULL);
    }

    serverLog(LL_NOTICE,
        "RDMA MIGRATE-ALL orchestration_id=%lld dispatched: n_donors=%d n_dispatched=%d target=%s:%d slots_per_source=%d",
        orch->id, n_donors, n_dispatched, recipient_host, recipient_port,
        n_slots_per_source);

    sdsfree(self_endpoint);
    return orch->id;
}

/* RDMA MIGRATE-ALL recipient-host recipient-port slots-per-source peer-host:port ... */
void rdmaMigrateAllCommand(client *c) {
    if (c->argc < 5) {
        addReplyError(c, "syntax: RDMA MIGRATE-ALL recipient-host recipient-port slots-per-source peer-host:port ...");
        return;
    }
    const char *recipient_host = c->argv[2]->ptr;
    long long port_ll, n_slots_ll;
    if (getLongLongFromObject(c->argv[3], &port_ll) != C_OK ||
        port_ll <= 0 || port_ll > 65535) {
        addReplyError(c, "recipient port out of range");
        return;
    }
    if (getLongLongFromObject(c->argv[4], &n_slots_ll) != C_OK ||
        n_slots_ll <= 0 || n_slots_ll > CLUSTER_SLOTS) {
        addReplyError(c, "slots-per-source out of range");
        return;
    }
    int recipient_port = (int) port_ll;
    int n_slots = (int) n_slots_ll;
    int n_peers = c->argc - 5;

    sds *peers = (n_peers > 0) ? zmalloc((size_t) n_peers * sizeof(sds)) : NULL;
    for (int i = 0; i < n_peers; i++) {
        peers[i] = (sds) c->argv[5 + i]->ptr;
    }

    long long orch_id = orchAllocateAndDispatch(c, recipient_host, recipient_port,
                                                n_slots, peers, n_peers);
    if (peers) zfree(peers);
    if (orch_id == 0) return;  /* reply already sent */

    addReplyStatusFormat(c, "OK orchestration_id=%lld running (n_donors=%d, target=%s:%d, slots_per_source=%d)",
                         orch_id, 1 + n_peers, recipient_host, recipient_port, n_slots);
}

/* RDMA MIGRATE-WARM <recipient-host> <recipient-port> <slots-per-source>
 *
 * AqRaft Stage 6 (pre-establish): warm up the migration path for THIS donor
 * WITHOUT moving any data or touching any slot state, so a later RDMA MIGRATE-ALL
 * pays only the data-movement window (FLIP → TRANSFER → merge → chain-ack).
 *
 * Warm-up does exactly two state-free things:
 *   1. Open (or reuse) the outbound RDMA link to the recipient — TCP ctrl +
 *      INIT-SERVER + RDMA client QP (rdmaOutboundLinkOpen; cached in
 *      server.rdma_outbound_links across rounds).
 *   2. Pre-register THIS donor's source staging buffers for the first-N owned
 *      slots (rdmaReshardRegisterHelper → Stage-5 one-mmap+one-ibv_reg_mr big-MR
 *      pool + per-slot views). This is the ~16s-pre-Stage-5 / ~0.9s-now donor
 *      ibv_reg_mr work, hoisted out of the timed window.
 *
 * CRITICAL INVARIANT: warm-up performs NO slot-state change. It does NOT send
 * the recipient RDMA REGISTER-BLOCK-SLOTS (which flips the recipient to
 * MIGRATING) and does NOT call slotMigStateSet. ALL MIGRATING/FLIP transitions
 * stay in the in-window migrationWorker (recipient flip in
 * rdmaRegisterBlockSlotsCommand; donor flip + RESHARD-FLIP in the worker). The
 * recipient landing-pool MR is intentionally NOT warmed — it must be a fresh
 * pool per round for r_allocator same-slot safety (see Stage 6 notes).
 *
 * Idempotent: the link is cached and source_buffers[slot] registration skips
 * already-registered slots, so calling WARM repeatedly (or before each round)
 * is cheap. Run it on each donor leader during the pre-reshard pause. */
/* AqRaft prepare-ahead: async source-buffer registration for MIGRATE-WARM.
 * Runs the heavy ibv_reg_mr off the main thread so it can't stall raft
 * heartbeats (see the comment in rdmaMigrateWarmCommand). On success, flags
 * the warmed slots so migrationWorker skips the REGISTERING phase. */
typedef struct {
    rdmaOutboundLink *L;
    int *chosen;        /* owned by the thread; freed here */
    int n_slots;
} warmRegisterArg;

static void *warmRegisterThread(void *arg) {
    warmRegisterArg *wa = (warmRegisterArg *) arg;
    sds err = NULL;
    int registered = 0;
    /* rdmaReshardRegisterHelper locks L->mu internally — do NOT hold it here. */
    int rc = rdmaReshardRegisterHelper(wa->L, wa->chosen, wa->n_slots,
                                       &registered, &err);
    if (rc == 0) {
        pthread_mutex_lock(&wa->L->mu);
        if (wa->L->prepared_slot == NULL)
            wa->L->prepared_slot = zcalloc((size_t) CLUSTER_SLOTS * sizeof(uint8_t));
        for (int i = 0; i < wa->n_slots; i++)
            wa->L->prepared_slot[wa->chosen[i]] = 1;
        /* Zero-copy: create the live-block MR side table (against this link's
         * client cm_id — the QP TRANSFER posts on). */
        struct blockMrTable *tbl = blockMrTableForLink(wa->L);
        pthread_mutex_unlock(&wa->L->mu);

        /* Pre-register every migrated slot's live r_allocator blocks so TRANSFER
         * pays no ibv_reg_mr in the measured window. We hold the slot's
         * allocator mutex (r_allocator_lock_slot — the SAME recursive mutex
         * r_allocator_insert_kv takes, NOT lock_slot_blocks) only for the
         * duration of the read-only enumeration: this serialises against a
         * concurrent insert (which could prepend a block and race
         * r_allocator_get_block_buffers_for_slot's count-then-walk into an
         * array overrun) WITHOUT freezing the slot or resetting its freelist —
         * warm stays side-effect-free; FLIP freezes the blocks later. Blocks
         * added after warm are caught by GetOrRegister's fallback at TRANSFER. */
        /* The slot mutex is held only to list the blocks and pin the slot, NOT
         * across ibv_reg_mr: the main thread takes the same mutex on every write
         * to the slot, so registering under it stalled the donor's main thread
         * (the pre-migration client dip). The pin stops coalesce() from freeing a
         * listed block while it is being registered, and stays until the
         * migration that ships the slot ends (warmPinSlot / warmUnpinSlots). */
        warmUnpinStale();
        long long live_blocks = 0, registered_blocks = 0;
        /* Optional throttle (rdma-warm-reg-batch / -pause-us): registering ~2.9 GB of
         * live blocks back to back dented the donor's client throughput for ~1-2 s
         * right before the migration even though it runs off the main thread. */
        int thr_batch = server.rdma_warm_reg_batch, thr_pause = server.rdma_warm_reg_pause_us;
        long long since_pause = 0;
        long long t_warm0 = ustime();
        for (int i = 0; i < wa->n_slots; i++) {
            int slot = wa->chosen[i];
            r_allocator_lock_slot(slot);
            int nb = 0;
            char **blks = r_allocator_get_block_buffers_for_slot(slot, &nb);
            warmPinSlot(slot);   /* held until the migration shipping this slot ends */
            r_allocator_unlock_slot(slot);
            if (blks != NULL) {
                for (int k = 0; k < nb; k++) {
                    if (blks[k] == NULL) continue;
                    live_blocks++;
                    if (blockMrTableGetOrRegister(tbl, blks[k],
                                                  RDMAMIG_BLOCK_SIZE_BYTES) != NULL)
                        registered_blocks++;
                    if (thr_batch > 0 && thr_pause > 0 && ++since_pause >= thr_batch) {
                        usleep((useconds_t) thr_pause);
                        since_pause = 0;
                    }
                }
                zfree(blks);
            }
        }
        serverLog(LL_NOTICE,
            "RDMA MIGRATE-WARM(async): registered=%d n_slots=%d — %d slots flagged "
            "prepared (REGISTERING will be skipped in-window); zero-copy MR table "
            "%lld/%lld live blocks registered in %lld ms (throttle batch=%d pause=%dus)",
            registered, wa->n_slots, wa->n_slots, registered_blocks, live_blocks,
            (ustime() - t_warm0) / 1000, thr_batch, thr_pause);
    } else {
        serverLog(LL_WARNING,
            "RDMA MIGRATE-WARM(async): source register failed: %s "
            "(migration will register in-window as usual)", err ? err : "?");
    }
    if (err) sdsfree(err);
    zfree(wa->chosen);
    zfree(wa);
    return NULL;
}

/* RDMA EVICT-SLOTS <lo> <hi>
 *
 * Drop every key this node still holds in the slot range [lo,hi]. Issued on a
 * DONOR right after its RAFT.SHARDGROUP NARROW handed those slots to the
 * recipient (sg4), so the donor stops serving the now-foreign slots and its
 * memory + CPU are actually freed.
 *
 * Why this is needed: the RDMA migration COPIES a slot's keys to the recipient
 * but never deletes the donor's originals (the donor keeps its snapshot "for
 * readers"). Without an eviction the migration is a copy, not a move — the
 * donor keeps all migrated keys and keeps serving them (client double-reads
 * donor+recipient), so the donor is never offloaded and aggregate throughput
 * never scales after the migration. Deleting the donor's copy turns the slot
 * empty: reads to it now -MOVED to sg4 (single hop), and the donor's load drops.
 *
 * Local delete on the leader only (by_command=1); the recipient already owns
 * and serves the slot, so the donor's residual replicas are irrelevant. */
/* AqRaft B#1 donor re-home table. When a recipient leader dies mid-migration, its
 * elected successor tells each affected donor where it re-homed via
 * RDMA MGN-DONOR-REHOME <slot_lo> <host> <port>. The donor's in-flight migration,
 * on its backpatch-status timeout (by which the new leader is stable), re-ships to
 * the recorded endpoint instead of failing. Keyed by the session's first slot. */
#define DONOR_REHOME_MAX 16
static struct { int slot_lo; char host[128]; int port; unsigned seq; } g_donor_rehome[DONOR_REHOME_MAX];
static pthread_mutex_t g_donor_rehome_mu = PTHREAD_MUTEX_INITIALIZER;

void rdmaMgnDonorRehomeCommand(client *c) {
    /* RDMA MGN-DONOR-REHOME <slot_lo> <host> <port> */
    long long slot_lo = -1, port = 0;
    if (getLongLongFromObject(c->argv[2], &slot_lo) != C_OK ||
        getLongLongFromObject(c->argv[4], &port) != C_OK) {
        addReplyError(c, "syntax: RDMA MGN-DONOR-REHOME <slot_lo> <host> <port>");
        return;
    }
    const char *host = c->argv[3]->ptr;
    pthread_mutex_lock(&g_donor_rehome_mu);
    int idx = -1;
    for (int i = 0; i < DONOR_REHOME_MAX; i++)
        if (g_donor_rehome[i].host[0] && g_donor_rehome[i].slot_lo == (int) slot_lo) { idx = i; break; }
    if (idx < 0)
        for (int i = 0; i < DONOR_REHOME_MAX; i++) if (g_donor_rehome[i].host[0] == 0) { idx = i; break; }
    if (idx >= 0) {
        /* A different endpoint than the one on record is a new leader: workers
         * shipping to the previous one watch seq and re-home at once. */
        if (g_donor_rehome[idx].host[0] == 0 || g_donor_rehome[idx].port != (int) port ||
            strcmp(g_donor_rehome[idx].host, host) != 0)
            g_donor_rehome[idx].seq++;
        g_donor_rehome[idx].slot_lo = (int) slot_lo;
        snprintf(g_donor_rehome[idx].host, sizeof(g_donor_rehome[idx].host), "%s", host);
        g_donor_rehome[idx].port = (int) port;
    }
    pthread_mutex_unlock(&g_donor_rehome_mu);
    serverLog(LL_NOTICE,
        "AqRaft B#1 DONOR-REHOME recorded: slot_lo=%lld -> new recipient leader %s:%lld "
        "(in-flight migration for this range will re-ship there on its next backpatch timeout)",
        slot_lo, host, port);
    addReply(c, shared.ok);
}

static int donorRehomeLookup(int slot_lo, char *host_out, int host_len, int *port_out) {
    int found = 0;
    pthread_mutex_lock(&g_donor_rehome_mu);
    for (int i = 0; i < DONOR_REHOME_MAX; i++)
        if (g_donor_rehome[i].host[0] && g_donor_rehome[i].slot_lo == slot_lo) {
            snprintf(host_out, host_len, "%s", g_donor_rehome[i].host);
            *port_out = g_donor_rehome[i].port; found = 1; break;
        }
    pthread_mutex_unlock(&g_donor_rehome_mu);
    return found;
}

static unsigned donorRehomeSeq(int slot_lo) {
    unsigned seq = 0;
    pthread_mutex_lock(&g_donor_rehome_mu);
    for (int i = 0; i < DONOR_REHOME_MAX; i++)
        if (g_donor_rehome[i].host[0] && g_donor_rehome[i].slot_lo == slot_lo) { seq = g_donor_rehome[i].seq; break; }
    pthread_mutex_unlock(&g_donor_rehome_mu);
    return seq;
}

/* AqRaft B#1 — recipient-leader crash recovery (Increment 1: execute held merges).
 * On promotion the new sg4 leader must finish the adoption the dead leader never
 * finalized. A chain follower registers each chain-forwarded raw block into the
 * r_allocator and installs it into live keyspace via the follower-merge; but the
 * shadow->live drain / late blocks can be left pending when the leader dies. Re-
 * drive rdmaFollowerEnqueueSlotMerge for EVERY slot that still holds landing
 * blocks: the don't-clobber merge is idempotent, so re-merging a partially-merged
 * slot is safe and only adds the not-yet-adopted keys. Instrumented so a real S1
 * run reports exactly what the promoted node holds (gap-pull for un-received slots
 * is Increment 2). */
/* Main thread: run the merge queue to empty right here. Used on promotion, where
 * the new leader must not serve (or log RECP_DURABLE for) slots whose held data is
 * not yet in its keyspace. */
static void mergeQueueDrainSync(long long sess) {
    long long t0 = ustime(); int ticks = 0;
    for (;;) {
        pthread_mutex_lock(&backpatch_merge_mu);
        int empty = (backpatch_merge_queue == NULL || listLength(backpatch_merge_queue) == 0);
        pthread_mutex_unlock(&backpatch_merge_mu);
        if (empty) break;
        if (ustime() - t0 > 60LL * 1000000) {
            serverLog(LL_WARNING, "AqRaft B#1 recipient-recover: sess=%lld — merge queue "
                      "not drained after 60 s; continuing (remaining items merge in the "
                      "background)", sess);
            armMergeTimer();
            break;
        }
        mergeBackpatchTick(server.el, -1, NULL);
        ticks++;
    }
    serverLog(LL_NOTICE, "AqRaft B#1 recipient-recover: sess=%lld — merge queue drained "
              "in %lld ms (%d ticks)", sess, (ustime() - t0) / 1000, ticks);
}

/* This node's externally reachable name, as the other replicas know it (the
 * short host name: it resolves to the experiment network, see below). */
static void rdmaSelfShortHost(char *buf, size_t len) {
    if (server.cluster && server.cluster->myself && server.cluster->myself->ip[0]) {
        snprintf(buf, len, "%s", server.cluster->myself->ip);
    } else if (gethostname(buf, len) == 0) {
        buf[len - 1] = '\0';
        char *dot = strchr(buf, '.');
        if (dot) *dot = '\0';
    } else {
        snprintf(buf, len, "127.0.0.1");
    }
}

/* Recipient-leader recovery of ONE in-flight session, off the main thread.
 *
 * A newly elected leader may close the session itself — commit MGN_RECP_DURABLE
 * with no donor re-ship — if it and enough other replicas for a majority hold
 * the whole range (the durability rule was met although the old leader died
 * before logging it). If this node lacks the range but another replica holds
 * it, it first FETCHES it from that replica: the holder serves the batch down a
 * recipe (this node first, then the other replicas that lack it), exactly like
 * a chain repair. If nobody holds it, nothing is done here: the donor still
 * has its copy and re-ships.
 *
 * While this runs the range is reported "pending" to the donor
 * (rdmaMgnAdoptingMark), so it waits instead of re-shipping; the mark is
 * cleared if the range cannot be closed here. */
#define RECOVER_MAX_PEERS 16
typedef struct {
    long long sess;
    int lo, hi;
    int mine_full;                         /* this node held every slot at promotion */
    int npeers;
    char phost[RECOVER_MAX_PEERS][128];
    int  pport[RECOVER_MAX_PEERS];
    unsigned char pfull[RECOVER_MAX_PEERS]; /* 1 = holds the whole range, 2 = reachable, lacks it */
    char dhost[256]; int dport; int nslots; /* the session's donor (from the TXN_START payload) */
} recipientRecoverJob;

/* Tell the session's donor where the recipient leader is now, so its in-flight
 * (or resumed) migration for this range re-homes here. Short timeouts: the
 * donor leader may be gone too. */
static void recoverPushRehome(recipientRecoverJob *j) {
    if (j->dhost[0] == '\0' || j->dport <= 0 || j->nslots <= 0) {
        serverLog(LL_WARNING, "AqRaft recipient-recover: sess=%lld — no donor in the "
                  "TXN_START payload; donor re-home not sent", j->sess);
        return;
    }
    char self[256];
    rdmaSelfShortHost(self, sizeof(self));
    struct timeval tv = { 1, 0 };
    redisContext *ctx = redisConnectWithTimeout(j->dhost, j->dport, tv);
    if (ctx == NULL || ctx->err) {
        serverLog(LL_WARNING, "AqRaft recipient-recover: sess=%lld — connect to donor %s:%d "
                  "failed: %s", j->sess, j->dhost, j->dport, ctx ? ctx->errstr : "(null)");
        if (ctx) redisFree(ctx);
        return;
    }
    redisSetTimeout(ctx, tv);
    redisReply *rep = redisCommand(ctx, "RDMA MGN-DONOR-REHOME %d %s %d",
                                   j->lo, self, (int) server.port);
    serverLog(rep ? LL_NOTICE : LL_WARNING,
        "AqRaft recipient-recover: sess=%lld — told donor %s:%d the recipient leader for "
        "slots=%d-%d is now %s:%d%s", j->sess, j->dhost, j->dport, j->lo, j->hi, self,
        (int) server.port, rep ? "" : " (no reply)");
    if (rep) freeReplyObject(rep);
    /* 2026-11-06: and have the donor refresh its view of this group from us now. Its
     * CLUSTER SLOTS lists our nodes in a stored order and clients take the first as the
     * master; that order was refreshed only every 5 s, so clients kept being sent to the
     * dead leader for seconds after we were serving (S6: out 2.7 s, leader at +0.70 s). */
    rep = redisCommand(ctx, "RAFT.SHARDGROUP REFRESH %d %s %d", j->lo, self, (int) server.port);
    serverLog(LL_NOTICE,
        "AqRaft recipient-recover: sess=%lld — asked donor %s:%d to refresh its view of this "
        "group from %s:%d (%s)", j->sess, j->dhost, j->dport, self, (int) server.port,
        rep == NULL ? "no reply" : (rep->type == REDIS_REPLY_ERROR ? rep->str : "ok"));
    if (rep) freeReplyObject(rep);
    redisFree(ctx);
}

static void *recipientClosedRehomeWorker(void *arg) {
    recipientRecoverJob *j = arg;
    recoverPushRehome(j);
    zfree(j);
    return NULL;
}

static int recoverRangeMergedHere(int lo, int hi) {
    for (int s = lo; s <= hi; s++) if (!rdmaInvSlotFullyMerged(s)) return 0;
    return 1;
}

/* How many of the job's peers hold the whole range right now. */
/* Ask every peer at once (one thread each) whether it holds the whole range, and wait
 * at most RECOVER_PROBE_MS for an answer.
 * 2026-11-06: was one peer after another with 500 ms each. The new leader's peer list
 * holds the leader that just died, which accepts the connection and never answers, so
 * every recovery spent 0.5 s on it before re-homing the donor (S1/S6: the whole
 * "probe peers" step). A live peer answers in ~1 ms. A slower one is counted as not
 * holding the range, which can only cost an unnecessary re-ship from the donor (the
 * re-ship is idempotent) -- never a RECP_DURABLE for a range a majority lacks. */
#define RECOVER_PROBE_MS 100
typedef struct { const char *host; int port; long long sess; int lo, hi, nrange, result; } recoverProbeArg;

static void *recoverProbeOne(void *v) {
    recoverProbeArg *a = v;
    struct timeval tv = { RECOVER_PROBE_MS / 1000, (RECOVER_PROBE_MS % 1000) * 1000 };
    a->result = 0;
    redisContext *pc = redisConnectWithTimeout(a->host, a->port, tv);
    if (pc == NULL || pc->err) { if (pc) redisFree(pc); return NULL; }
    redisSetTimeout(pc, tv);
    redisReply *rep = redisCommand(pc, "RDMA CHAIN-STATUS %lld %d %d", a->sess, a->lo, a->hi);
    if (rep && rep->type == REDIS_REPLY_ARRAY)
        a->result = ((int) rep->elements == a->nrange) ? 1 : 2;
    if (rep) freeReplyObject(rep);
    redisFree(pc);
    return NULL;
}

static int recoverCountPeersFull(recipientRecoverJob *j) {
    int nrange = j->hi - j->lo + 1, full = 0;
    recoverProbeArg a[RECOVER_MAX_PEERS];
    pthread_t tid[RECOVER_MAX_PEERS];
    int started[RECOVER_MAX_PEERS];
    for (int i = 0; i < j->npeers; i++) {
        a[i] = (recoverProbeArg) { j->phost[i], j->pport[i], j->sess, j->lo, j->hi, nrange, 0 };
        started[i] = (pthread_create(&tid[i], NULL, recoverProbeOne, &a[i]) == 0);
        if (!started[i]) recoverProbeOne(&a[i]);   /* no thread: ask inline */
    }
    for (int i = 0; i < j->npeers; i++) {
        if (started[i]) pthread_join(tid[i], NULL);
        j->pfull[i] = a[i].result;
        if (a[i].result == 1) full++;
    }
    return full;
}

static void *recipientRecoverWorker(void *arg) {
    recipientRecoverJob *j = arg;
    int nrange = j->hi - j->lo + 1;
    int need = (j->npeers + 1) / 2;   /* peers besides me for a majority of npeers+1 */
    int have_me = j->mine_full;
    /* Every call to another node happens HERE, never on the main thread: a
     * leader whose event loop waits on a peer stops sending heartbeats, loses
     * its leadership, and two replicas promoted in turn can end up each waiting
     * for the other's event loop forever (seen with a 5-replica group). */
    /* A round this node received as a follower but has not applied yet (a non-tail
     * applies only after forwarding it to its successor) is held here all the same:
     * apply it now instead of reporting the range missing, which made the donor
     * re-ship it (C6, 2026-10-22). */
    if (!have_me && rdmaChainApplyHeldRange(j->lo, j->hi, 30000)) {
        long long t0 = mstime();
        while (mstime() - t0 < 20000 && !(have_me = recoverRangeMergedHere(j->lo, j->hi)))
            usleep(50000);
        serverLog(have_me ? LL_NOTICE : LL_WARNING,
            "AqRaft recipient-recover: sess=%lld range=%d-%d — the batch held here as a "
            "follower was applied on promotion%s (%lld ms)", j->sess, j->lo, j->hi,
            have_me ? " and merged" : ", NOT merged within 20 s", mstime() - t0);
    }
    long long t_probe = mstime();
    int peers_full = recoverCountPeersFull(j);
    {   /* hand the chain establish who answered */
        const char *ph[RECOVER_MAX_PEERS]; int ans[RECOVER_MAX_PEERS];
        for (int i = 0; i < j->npeers; i++) { ph[i] = j->phost[i]; ans[i] = (j->pfull[i] != 0); }
        rdmaChainRecoverProbeEnd(j->npeers, ph, j->pport, ans, need);
    }
    serverLog(LL_NOTICE,
        "AqRaft recipient-recover: sess=%lld range=%d-%d — I %s the range, %d/%d peers "
        "hold all of it (asked in %lld ms)", j->sess, j->lo, j->hi, have_me ? "hold" : "lack", peers_full,
        j->npeers, mstime() - t_probe);
    recoverPushRehome(j);
    if (!have_me && peers_full == 0) {
        /* Nobody holds the range: the donor re-ships it. */
        rdmaMgnAdoptingClear(j->lo, j->hi);
        zfree(j);
        return NULL;
    }

    /* FETCH: ask a holder to serve the batch to me and to the replicas that
     * lack it. Up to 3 tries, another holder each time. */
    char self[256];
    rdmaSelfShortHost(self, sizeof(self));
    for (int attempt = 1; !have_me && attempt <= 3 && peers_full > 0 && !rdmaNotRaftLeader(); attempt++) {
        int h = -1, seen = 0;
        for (int i = 0; i < j->npeers; i++)
            if (j->pfull[i] == 1 && seen++ == (attempt - 1) % peers_full) { h = i; break; }
        if (h < 0) break;
        sds cmd = sdscatprintf(sdsempty(), "RDMA CHAIN-STATUS %lld %d %d SEND %d %s %d",
                               j->sess, j->lo, j->hi, 1000 + attempt, self, (int) server.port);
        for (int i = 0; i < j->npeers; i++)
            if (j->pfull[i] == 2) cmd = sdscatprintf(cmd, " %s %d", j->phost[i], j->pport[i]);
        struct timeval tv = { 2, 0 };
        redisContext *pc = redisConnectWithTimeout(j->phost[h], j->pport[h], tv);
        redisReply *rep = NULL;
        if (pc != NULL && !pc->err) {
            redisSetTimeout(pc, tv);
            rep = redisCommand(pc, cmd);   /* no '%' in cmd: hiredis splits it into args */
        }
        int asked = (rep != NULL && rep->type != REDIS_REPLY_ERROR);
        serverLog(asked ? LL_NOTICE : LL_WARNING,
            "AqRaft recipient-recover: sess=%lld range=%d-%d — %s holder %s:%d to send the "
            "range here (try %d)%s%s", j->sess, j->lo, j->hi, asked ? "asked" : "could not ask",
            j->phost[h], j->pport[h], attempt,
            (rep && rep->type == REDIS_REPLY_ERROR) ? ": " : "",
            (rep && rep->type == REDIS_REPLY_ERROR) ? rep->str : "");
        if (rep) freeReplyObject(rep);
        if (pc) redisFree(pc);
        sdsfree(cmd);
        if (asked) {
            long long t0 = mstime();
            while (mstime() - t0 < 20000 && !(have_me = recoverRangeMergedHere(j->lo, j->hi)))
                usleep(50000);
            if (have_me)
                serverLog(LL_NOTICE, "AqRaft recipient-recover: sess=%lld range=%d-%d fetched "
                          "from %s:%d and merged here in %lld ms", j->sess, j->lo, j->hi,
                          j->phost[h], j->pport[h], mstime() - t0);
        }
        if (!have_me) peers_full = recoverCountPeersFull(j);
    }

    /* The holder also served the other lacking replicas: give them a moment
     * if the majority is not there yet. */
    if (have_me) {
        long long t0 = mstime();
        peers_full = recoverCountPeersFull(j);
        while (peers_full < need && mstime() - t0 < 20000) {
            usleep(200000);
            peers_full = recoverCountPeersFull(j);
        }
    }

    int closed = 0;
    if (rdmaNotRaftLeader()) {
        serverLog(LL_NOTICE, "AqRaft recipient-recover: sess=%lld range=%d-%d — no longer "
                  "the leader, leaving the session to the new one", j->sess, j->lo, j->hi);
    } else if (have_me && j->npeers > 0 && peers_full >= need) {
        char pl[256];
        snprintf(pl, sizeof(pl), "sess=%lld slots=%d-%d n_slots=%d applied=0 adopted=1",
                 j->sess, j->lo, j->hi, nrange);
        closed = (rdmaMgnLogSyncRetry("RECP_DURABLE", pl, 3) == 0);
    }
    if (closed) {
        serverLog(LL_NOTICE,
            "AqRaft recipient-recover: sess=%lld range=%d-%d held by me + %d/%d peers "
            "(majority) — RECP_DURABLE committed here, donor will not re-ship",
            j->sess, j->lo, j->hi, peers_full, j->npeers);
    } else {
        rdmaMgnAdoptingClear(j->lo, j->hi);
        serverLog(LL_NOTICE,
            "AqRaft recipient-recover: sess=%lld range=%d-%d not closed here (me=%d, peers "
            "holding all=%d, need %d) — donor re-ships", j->sess, j->lo, j->hi, have_me,
            peers_full, need);
    }
    zfree(j);
    return NULL;
}

/* The election term whose chain warm-up was started (rdmaRecipientRecover or a
 * recipient-closed promotion), so one promotion warms the chain once. Main thread. */
static long long g_chain_warm_term = -1;

static void rdmaRecipientRecover(long long sess, const char *payload) {
    /* The warm-up chain below waits for this recovery's peer probe (see
     * rdmaChainRecoverProbeBegin); every path out of here ends it or hands it on. */
    rdmaChainRecoverProbeBegin();
    redisDb *db = &server.db[0];
    unsigned long long db_before = dbSize(db);
    int slots_with_blocks = 0, staged = 0;
    /* The held-block merge covers EVERY slot with landing blocks, not just this
     * session's, so it is needed once per promotion. The become-leader hook calls
     * us once per in-flight session with the same term (payload "term=N"); only
     * the first call merges. It blocks on purpose: the new leader must not serve
     * those slots before their held data is merged. */
    static long long merged_term = -1;
    long long term = -1;
    const char *tp = payload ? strstr(payload, "term=") : NULL;
    if (tp) term = strtoll(tp + 5, NULL, 10);
    if (term < 0 || term != merged_term) {
        long long t0 = ustime();
        int already_merged = 0;
        int *pm_slots = zmalloc(sizeof(int) * CLUSTER_SLOTS);   /* slots merged here */
        int pm_n = 0;
        for (int slot = 0; slot < CLUSTER_SLOTS; slot++) {
            int nb = r_allocator_get_landing_blocks_for_slot(slot, NULL, 0);
            if (nb > 0) {
                /* Skip slots this node already merged as a follower (every session
                 * that delivered them here has its merged bit): re-merging them
                 * rebuilt shadows for ~2.5M keys only to skip every one (~4 s of
                 * blocked main thread on promotion). Anything not fully merged is
                 * still merged here, before the new leader serves. */
                if (rdmaInvSlotFullyMerged(slot)) { already_merged++; continue; }
                slots_with_blocks++;
                pm_slots[pm_n++] = slot;
                staged += rdmaFollowerEnqueueSlotMerge(db, slot, NULL, 0);   /* promotion: all held blocks */
            }
        }
        serverLog(LL_NOTICE, "AqRaft B#1 recipient-recover: sess=%lld — held-block merge "
                  "staged in %lld ms (term=%lld; %d slots to merge, %d already merged as follower)",
                  sess, (ustime() - t0) / 1000, term, slots_with_blocks, already_merged);
        mergeQueueDrainSync(sess);
        rdmaLogIndexUpdateDone("promoted", sess, pm_slots, pm_n);
        zfree(pm_slots);
        merged_term = term;
        /* A new leader has no connections to its followers and has not registered
         * its landing memory for them: the first re-sent round paid for both while
         * its replication waited (0.30 s of ibv_reg_mr after the chain was up, S1
         * 2026-10-05). Start both now, off the main thread, under a warm-up session
         * of its own; the round's chain then reuses the connections. */
        if (server.rdma_chain_warm_on_promote && term >= 0 && server.rdma_chain_followers != NULL &&
            sdslen(server.rdma_chain_followers) > 0) {
            const char *np = payload ? strstr(payload, " n=") : NULL;
            long long n = np ? strtoll(np + 3, NULL, 10) : 0;
            if (n > 0 && n <= CLUSTER_SLOTS) {
                rdmaChainSpawnEstablish(900000000000000001LL + term,
                                        n * (long long) RDMAMIG_BLOCK_SIZE_BYTES,
                                        server.rdma_chain_followers, -1, -1);
                g_chain_warm_term = term;
                serverLog(LL_NOTICE, "AqRaft recipient-recover: term=%lld -- chain warm-up started "
                          "(connections to the followers + landing registration, %lld slots)", term, n);
            }
        }
    } else {
        serverLog(LL_NOTICE, "AqRaft B#1 recipient-recover: sess=%lld — held blocks already "
                  "merged this term (%lld); skipping the re-merge", sess, term);
    }
    serverLog(LL_NOTICE,
        "AqRaft B#1 recipient-recover: sess=%lld payload=\"%s\" — held landing state: "
        "slots_with_blocks=%d re-staged=%d DBSIZE_before=%llu "
        "(follower-merge drains async -> adopting held blocks into live keyspace)",
        sess, payload ? payload : "", slots_with_blocks, staged, db_before);

    /* The rest of the recovery talks to other nodes (which replicas hold the
     * range, fetch it if this node lacks it, close the session if a majority
     * holds it, tell the donor where the leader is now): all of it runs in
     * recipientRecoverWorker. Nothing below blocks the event loop. */
    int alo = -1, ahi = -1;
    const char *asp = payload ? strstr(payload, "slots=") : NULL;
    if (asp) sscanf(asp, "slots=%d-%d", &alo, &ahi);
    if (alo < 0 || ahi < alo || ahi >= CLUSTER_SLOTS) {
        rdmaChainRecoverProbeEnd(0, NULL, NULL, NULL, 0);
        serverLog(LL_WARNING, "AqRaft recipient-recover: sess=%lld — no slot range in the "
                  "payload; nothing to recover", sess);
        return;
    }
    /* What the old leader last told this node about the range's chain. */
    {
        char cv[512];
        if (chainViewLookup(alo, cv, sizeof(cv)))
            serverLog(LL_NOTICE, "AqRaft recipient-recover: sess=%lld — last chain known here: %s",
                      sess, cv);
        else
            serverLog(LL_NOTICE, "AqRaft recipient-recover: sess=%lld range=%d-%d — no chain "
                      "known here (none established, or its view never arrived)", sess, alo, ahi);
    }
    int nrange = ahi - alo + 1, mine = 0;
    for (int slot = alo; slot <= ahi; slot++)
        if (r_allocator_get_landing_blocks_for_slot(slot, NULL, 0) > 0) mine++;
    recipientRecoverJob *job = zcalloc(sizeof(*job));
    job->sess = sess; job->lo = alo; job->hi = ahi;
    job->mine_full = (mine == nrange);
    const char *dp = payload ? strstr(payload, "donor=") : NULL;
    const char *np = payload ? strstr(payload, "n=") : NULL;
    if (dp) sscanf(dp, "donor=%255[^: ]:%d", job->dhost, &job->dport);
    if (np) sscanf(np, "n=%d", &job->nslots);
    if (server.rdma_chain_followers && sdslen(server.rdma_chain_followers) > 0) {
        int npl = 0;
        sds *peers = sdssplitlen(server.rdma_chain_followers,
                                 sdslen(server.rdma_chain_followers), " ", 1, &npl);
        for (int pi = 0; pi < npl && job->npeers < RECOVER_MAX_PEERS; pi++) {
            char phost[128]; int pport = 0;
            if (sscanf(peers[pi], "%127[^:]:%d", phost, &pport) != 2 || pport <= 0) continue;
            snprintf(job->phost[job->npeers], sizeof(job->phost[0]), "%s", phost);
            job->pport[job->npeers] = pport;
            job->npeers++;
        }
        if (peers) sdsfreesplitres(peers, npl);
    }

    /* AqRaft crash-recovery right-sizing: publish this session's slot range so an
     * incoming donor re-ship's registerWorkerThread registers ONE landing pool,
     * not the full xsession ring. See g_recov_active_lo/hi. */
    atomic_store(&g_recov_active_lo, alo);
    atomic_store(&g_recov_active_hi, ahi);

    /* "Pending" to the donor until the worker has decided: it then waits for our
     * answer instead of re-shipping a range we may be about to close. */
    rdmaMgnAdoptingMark(alo, ahi);
    serverLog(LL_NOTICE,
        "AqRaft recipient-recover: sess=%lld range=%d-%d — I hold %d/%d slots; probing "
        "%d peers and the donor off the main thread", sess, alo, ahi, mine, nrange,
        job->npeers);
    pthread_t tid;
    if (pthread_create(&tid, NULL, recipientRecoverWorker, job) == 0) {
        pthread_detach(tid);
    } else {
        rdmaMgnAdoptingClear(alo, ahi);
        zfree(job);
        rdmaChainRecoverProbeEnd(0, NULL, NULL, NULL, 0);
        serverLog(LL_WARNING, "AqRaft recipient-recover: sess=%lld — could not start the "
                  "recovery thread; the donor's own timeout drives the re-ship", sess);
    }
}

/* AqRaft roll-forward recovery entry point (reverse loopback). The redisraft
 * module's become-leader hook calls `RDMA MGN-RECOVER <role> <sess> <payload>`
 * for every in-flight migration session (START seen, no DONE) when this node is
 * elected leader, so the migration rolls FORWARD instead of failing:
 *   recipient -> rdmaRecipientRecover (re-merge held blocks, ask the donor to re-ship)
 *   donor     -> re-dispatch the session's exact slots with a query-first resume. */
void rdmaMgnRecoverCommand(client *c) {
    /* RDMA MGN-RECOVER <role> <sess> [payload]
     * payload is the TXN_START marker: "sess=K slots=lo-hi n=N recipient=host:port". */
    sds role = c->argv[2]->ptr;
    long long sess = -1;
    (void) getLongLongFromObject(c->argv[3], &sess);
    const char *payload = (c->argc >= 5) ? (const char *) c->argv[4]->ptr : "";
    serverLog(LL_NOTICE,
        "AqRaft MGN-RECOVER: role=%s sess=%lld payload=\"%s\" — driving roll-forward resume",
        role ? role : "(nil)", sess, payload);

    /* C7: a session this group closed (RECP_DURABLE committed) shortly before its leader
     * died. Nothing to merge or adopt, but its donor may still be waiting for "done" from
     * the dead leader, and gave up after 30 s: tell it where the leader is now. Its re-ship
     * then asks (MGN-RESUME-STATUS: every slot durable), re-ships nothing and commits DONE.
     * Off the main thread: the donor may be gone too. */
    if (role && strcmp((const char *) role, "recipient-closed") == 0) {
        recipientRecoverJob *job = zcalloc(sizeof(*job));
        const char *sp = strstr(payload, "slots=");
        const char *dp = strstr(payload, "donor=");
        const char *np = strstr(payload, " n=");
        if (sp) sscanf(sp, "slots=%d-%d", &job->lo, &job->hi);
        if (dp) sscanf(dp, "donor=%255[^: ]:%d", job->dhost, &job->dport);
        if (np) sscanf(np, " n=%d", &job->nslots);
        job->sess = 700000000000000000LL + job->lo;
        /* The new leader's next round needs its chain to the followers: connect and
         * register the landing memory now, as rdmaRecipientRecover does for a round in
         * flight. Without it the first round of this term waited 0.25 s for that before
         * replicating (C7 on 10M keys, 2026-10-23). */
        const char *tp = strstr(payload, "term=");
        long long term = tp ? strtoll(tp + 5, NULL, 10) : -1;
        if (server.rdma_chain_warm_on_promote && term >= 0 && term != g_chain_warm_term &&
            job->nslots > 0 && job->nslots <= CLUSTER_SLOTS &&
            server.rdma_chain_followers != NULL && sdslen(server.rdma_chain_followers) > 0) {
            rdmaChainSpawnEstablish(900000000000000001LL + term,
                                    (long long) job->nslots * (long long) RDMAMIG_BLOCK_SIZE_BYTES,
                                    server.rdma_chain_followers, -1, -1);
            g_chain_warm_term = term;
            serverLog(LL_NOTICE, "AqRaft recipient-closed: term=%lld -- chain warm-up started "
                      "(connections to the followers + landing registration, %d slots)", term, job->nslots);
        }
        pthread_t tid;
        if (sp == NULL || pthread_create(&tid, NULL, recipientClosedRehomeWorker, job) != 0) zfree(job);
        else pthread_detach(tid);
        addReply(c, shared.ok);
        return;
    }

    /* B#1 recipient-leader recovery: this node is a surviving sg4 replica that was
     * promoted; execute the merges the dead leader never finalized. */
    if (role && strcmp((const char *) role, "recipient") == 0) {
        rdmaRecipientRecover(sess, payload);
        addReply(c, shared.ok);
        return;
    }

    /* B#2 donor resume: re-dispatch the crashed session's exact slot range
     * (want_slots, from the TXN_START payload) to the recipient. The worker first
     * asks the recipient what already landed (donorResumePlan) and re-ships only
     * the rest; the recipient's don't-clobber merge makes any re-ship idempotent. */
    char rhost[128]; rhost[0] = '\0'; int rport = 0, nslots = 0, slot_lo = -1, slot_hi = -1;
    const char *rp = strstr(payload, "recipient=");
    const char *np = strstr(payload, "n=");
    const char *sp = strstr(payload, "slots=");
    if (rp) sscanf(rp, "recipient=%127[^: ]:%d", rhost, &rport);
    if (np) sscanf(np, "n=%d", &nslots);
    if (sp) sscanf(sp, "slots=%d-%d", &slot_lo, &slot_hi);
    if (rhost[0] && rport > 0 && nslots > 0) {
        const char *err = NULL;
        /* Use a RECOVERY-reserved migration id so the resume's chain session does
         * NOT collide with the original crashed session's still-registered chain
         * (chain state is keyed by mig_id/sess; the recipient batch is keyed by
         * (src_node_id, mig_id) and src_node_id already differs, so a distinct id
         * gives the resume its own batch AND its own chain). Restore the counter
         * afterwards so normal migrations keep their compact ids. */
        long long saved_next = server.rdma_migration_next_id;
        server.rdma_migration_next_id = 800000000000000000LL + (sess > 0 ? sess : 0);
        /* AqRaft S2 fix: re-ship the ORIGINAL session's EXACT slot range (want_slots),
         * not the offset-based next-N. The fresh leader's reshard offset is 0 and
         * offset selection picked only a PARTIAL range (S2 migrated slots 0-682 of
         * 0-1364), so sg1's data never fully reached sg4. startLocalMigration copies
         * want_slots synchronously, so we free it right after. Falls back to offset
         * selection if the payload range/n are inconsistent. */
        int *want = NULL;
        if (slot_lo >= 0 && slot_hi >= slot_lo && (slot_hi - slot_lo + 1) == nslots) {
            want = zmalloc((size_t) nslots * sizeof(int));
            for (int wi = 0; wi < nslots; wi++) want[wi] = slot_lo + wi;
        }
        long long mid = startLocalMigration(rhost, rport, nslots, NULL, 0, 0, &err, want, sess);
        if (want) zfree(want);
        server.rdma_migration_next_id = saved_next;
        if (mid < 0)
            serverLog(LL_WARNING, "AqRaft MGN-RECOVER: sess=%lld resume dispatch FAILED: %s",
                      sess, err ? err : "(unknown)");
        else
            serverLog(LL_NOTICE, "AqRaft MGN-RECOVER: sess=%lld RESUMED — re-dispatched migration "
                      "id=%lld to %s:%d n_slots=%d", sess, mid, rhost, rport, nslots);
    } else {
        serverLog(LL_NOTICE, "AqRaft MGN-RECOVER: sess=%lld — no donor recipient/n in payload "
                  "(recipient-side session, or parse miss); resume not dispatched", sess);
    }
    addReply(c, shared.ok);
}

void rdmaEvictSlotsCommand(client *c) {
    long long lo, hi;
    if (getLongLongFromObject(c->argv[2], &lo) != C_OK ||
        getLongLongFromObject(c->argv[3], &hi) != C_OK ||
        lo < 0 || hi >= CLUSTER_SLOTS || lo > hi) {
        addReplyError(c, "syntax: RDMA EVICT-SLOTS lo hi  (0 <= lo <= hi < 16384)");
        return;
    }
    unsigned long long removed = 0;
    for (int s = (int) lo; s <= (int) hi; s++)
        removed += clusterDelKeysInSlot((unsigned int) s, 1);
    serverLog(LL_NOTICE,
        "RDMA EVICT-SLOTS %lld:%lld — dropped %llu donor keys (offload post-NARROW)",
        lo, hi, removed);
    addReplyStatusFormat(c, "OK evicted slots=%lld:%lld keys=%llu", lo, hi, removed);
}

/* Reserved sentinel session id for the recipient chain pre-warm. Real migration
 * sessions use small positive mig_ids, so this never collides; findLivePeerClient
 * (QP reuse) and g_src_pool_cache (MR reuse) are keyed across sessions, so warming
 * under this id lets the first REAL session reuse both. */
#define RDMA_CHAIN_WARM_SESS  ((long long)900000000000000000LL)

/* RDMA CHAIN-WARM <slots-per-session>
 *
 * Recipient / chain-leader side prepare-ahead. Pre-establishes the RDMA chain
 * QPs to the configured rdma-chain-followers AND pre-registers the leader source
 * pool (the ibv_reg_mr of ~slots*2MiB), both OFF the main thread, under a
 * reserved sentinel session. The first real migration session then reuses the
 * live follower QPs (findLivePeerClient) and the cached src-pool MR
 * (g_src_pool_cache) instead of paying ~0.22s QP-connect + ~0.44s ibv_reg_mr
 * INSIDE the migration window. Mirrors the donor-side RDMA MIGRATE-WARM. Run
 * during the pre-reshard pause. Idempotent (rdmaChainSpawnEstablish no-ops if the
 * sentinel chain is already up). */
void rdmaChainWarmCommand(client *c) {
    if (c->argc != 3) {
        addReplyError(c, "syntax: RDMA CHAIN-WARM slots-per-session");
        return;
    }
    long long slots_ll;
    if (getLongLongFromObject(c->argv[2], &slots_ll) != C_OK ||
        slots_ll <= 0 || slots_ll > CLUSTER_SLOTS) {
        addReplyError(c, "slots-per-session out of range (1..16384)");
        return;
    }
    if (server.rdma_chain_followers == NULL ||
        sdslen(server.rdma_chain_followers) == 0) {
        addReplyError(c, "RDMA CHAIN-WARM: no rdma-chain-followers configured "
                         "(this node is not a chain leader)");
        return;
    }
    long long pool_bytes = slots_ll * (long long) RDMAMIG_BLOCK_SIZE_BYTES;
    rdmaChainSpawnEstablish(RDMA_CHAIN_WARM_SESS, pool_bytes,
                            server.rdma_chain_followers, -1, -1);
    addReplyStatusFormat(c,
        "OK chain-warm dispatched slots=%lld pool_bytes=%lld followers=%s",
        slots_ll, pool_bytes, server.rdma_chain_followers);
}

void rdmaMigrateWarmCommand(client *c) {
    if (c->argc != 5) {
        addReplyError(c, "syntax: RDMA MIGRATE-WARM recipient-host recipient-port slots-per-source");
        return;
    }
    const char *recipient_host = c->argv[2]->ptr;
    long long port_ll, n_slots_ll;
    if (getLongLongFromObject(c->argv[3], &port_ll) != C_OK ||
        port_ll <= 0 || port_ll > 65535) {
        addReplyError(c, "recipient port out of range");
        return;
    }
    if (getLongLongFromObject(c->argv[4], &n_slots_ll) != C_OK ||
        n_slots_ll <= 0 || n_slots_ll > CLUSTER_SLOTS) {
        addReplyError(c, "slots-per-source out of range");
        return;
    }
    int recipient_port = (int) port_ll;
    int n_slots = (int) n_slots_ll;

    /* Pick this donor's first-N owned slots — same selection the in-window
     * worker (startLocalMigration) uses, so we warm exactly the buffers it
     * will reuse. */
    int *chosen = zmalloc((size_t) n_slots * sizeof(int));
    int picked = 0;
    clusterTopoLockRead();
    for (int i = 0; i < CLUSTER_SLOTS && picked < n_slots; i++) {
        if (rdmaMigrationOwnsSlot(i)) chosen[picked++] = i;
    }
    clusterTopoUnlock();
    if (picked < n_slots) {
        zfree(chosen);
        addReplyErrorFormat(c, "self owns only %d slots, asked to warm %d", picked, n_slots);
        return;
    }

    /* 1. Open / reuse the outbound link (state-free transport setup). */
    char canon_host_buf[64];
    recipient_host = rdmaLinkHostCanon(recipient_host, canon_host_buf, sizeof(canon_host_buf));
    sds key = sdscatfmt(sdsempty(), "%s:%i", recipient_host, recipient_port);
    rdmaOutboundLink *L = dictFetchValue(server.rdma_outbound_links, key);
    int newly = 0;
    if (L == NULL) {
        L = rdmaOutboundLinkOpen(recipient_host, recipient_port);
        if (L == NULL) {
            sdsfree(key);
            zfree(chosen);
            addReplyError(c, "MIGRATE-WARM: could not establish outbound RDMA link");
            return;
        }
        dictAdd(server.rdma_outbound_links, key, L);   /* dict owns key */
        newly = 1;
    } else {
        sdsfree(key);
    }

    /* 2. Pre-register this donor's source buffers OFF the main thread.
     *
     * The registration does a ~0.8–3s ibv_reg_mr over the 2.86GB big-MR pool.
     * Running that on the main event-loop thread (this command handler) stalls
     * the loop past raft's check-quorum window (election_timeout*2 = 2000ms),
     * triggering a leader change on this donor's shardgroup — which then breaks
     * the subsequent RAFT.SHARDGROUP WRITE_FLIP with a spurious -MOVED (the
     * 2026-06-01 revert in reshard_cluster_rdma_v2_orchestrated_chunked.yml).
     * Mirror AqRaft Patch 15: hand the ibv_reg_mr to a detached worker thread
     * (rdmaReshardRegisterHelper is already thread-safe — the migration worker
     * calls it off-main-thread too). prepared_slot is flagged when the thread
     * finishes; migrationWorker skips REGISTERING for flagged slots, else falls
     * back to in-window registration. The pre-reshard pause gives it time. */
    warmRegisterArg *wa = zmalloc(sizeof(*wa));
    wa->L = L;
    wa->chosen = chosen;          /* ownership transferred to the thread */
    wa->n_slots = n_slots;
    pthread_t tid;
    if (pthread_create(&tid, NULL, warmRegisterThread, wa) != 0) {
        zfree(wa);
        zfree(chosen);
        addReplyError(c, "MIGRATE-WARM: could not spawn async register thread");
        return;
    }
    pthread_detach(tid);

    serverLog(LL_NOTICE,
        "RDMA MIGRATE-WARM: target=%s:%d n_slots=%d (%s link) — connection up, "
        "source-buffer registration dispatched off-main-thread [AqRaft prepare-ahead]",
        recipient_host, recipient_port, n_slots, newly ? "new" : "cached");
    addReplyStatusFormat(c, "OK warming target=%s:%d n_slots=%d link=%s (async register)",
                         recipient_host, recipient_port, n_slots,
                         newly ? "new" : "cached");
}

/* RDMA MIGRATE-ALL-STATUS <orchestration_id> */
void rdmaMigrateAllStatusCommand(client *c) {
    if (c->argc != 3) {
        addReplyError(c, "syntax: RDMA MIGRATE-ALL-STATUS orchestration_id");
        return;
    }
    long long want_id;
    if (getLongLongFromObject(c->argv[2], &want_id) != C_OK || want_id <= 0) {
        addReplyError(c, "orchestration_id must be a positive integer");
        return;
    }
    sds key = sdsfromlonglong(want_id);
    rdmaOrchestration *orch = dictFetchValue(server.rdma_orchestrations, key);
    sdsfree(key);
    if (orch == NULL) {
        addReplyError(c, "no such orchestration_id");
        return;
    }

    pthread_mutex_lock(&orch->mu);
    long long elapsed = (long long) (
        (orch->t_ended ? orch->t_ended : time(NULL)) - orch->t_started);
    /* Reply: 6-element array:
     *   [0] state         (string)
     *   [1] n_donors      (integer)
     *   [2] n_terminal    (integer; count of donors reported terminal)
     *   [3] n_failed      (integer)
     *   [4] elapsed_s     (integer)
     *   [5] per-donor details (array of bulks "endpoint=... mig_id=... state=... err=...")
     */
    addReplyArrayLen(c, 6);
    addReplyBulkCString(c, orchStateName(orch->state));
    addReplyLongLong(c, orch->n_donors);
    addReplyLongLong(c, orch->n_terminal);
    addReplyLongLong(c, orch->n_failed);
    addReplyLongLong(c, elapsed);
    addReplyArrayLen(c, orch->n_donors);
    for (int i = 0; i < orch->n_donors; i++) {
        rdmaOrchestrationDonor *d = &orch->donors[i];
        const char *st = d->terminal
            ? (d->terminal_state == RDMA_MIG_DONE ? "DONE" : "FAILED")
            : "RUNNING";
        sds detail = sdscatfmt(sdsempty(),
            "endpoint=%s mig_id=%I state=%s err=%s",
            d->endpoint ? d->endpoint : "?",
            d->migration_id,
            st,
            d->err ? d->err : "");
        addReplyBulkSds(c, detail);   /* takes ownership of detail */
    }
    pthread_mutex_unlock(&orch->mu);
}

/* RDMA MIGRATE-COMPLETE <orchestration_id> <donor_node_id> <state-string> <applied>
 *
 * Internal callback fired by a donor's migrationWorker on terminal state.
 * The state-string is "DONE" or "FAILED". */
void rdmaMigrateCompleteCommand(client *c) {
    if (c->argc != 6) {
        addReplyError(c, "syntax: RDMA MIGRATE-COMPLETE orch_id donor_node_id state applied");
        return;
    }
    long long want_id, applied;
    if (getLongLongFromObject(c->argv[2], &want_id) != C_OK || want_id <= 0) {
        addReplyError(c, "orch_id must be a positive integer");
        return;
    }
    const char *donor_id = c->argv[3]->ptr;
    const char *st_str   = c->argv[4]->ptr;
    if (getLongLongFromObject(c->argv[5], &applied) != C_OK) applied = 0;

    /* AqRaft Round 2: CHAIN_DURABLE is a non-terminal early signal - the donor
     * reports that the recipient has merged its data and the chain replicated
     * to a majority, with only MGN_RECP_DURABLE (metadata) still outstanding. It
     * lets the sequencer dispatch the next donor before this donor reaches the
     * full 3-flag DONE. */
    int is_chain_durable = 0;
    rdmaMigrationState st = RDMA_MIG_DONE;
    if (strcasecmp(st_str, "CHAIN_DURABLE") == 0) is_chain_durable = 1;
    else if (strcasecmp(st_str, "DONE") == 0)       st = RDMA_MIG_DONE;
    else if (strcasecmp(st_str, "FAILED") == 0)     st = RDMA_MIG_FAILED;
    else {
        addReplyError(c, "state must be DONE, FAILED or CHAIN_DURABLE");
        return;
    }

    sds key = sdsfromlonglong(want_id);
    rdmaOrchestration *orch = dictFetchValue(server.rdma_orchestrations, key);
    sdsfree(key);
    if (orch == NULL) {
        addReplyError(c, "no such orchestration_id");
        return;
    }

    pthread_mutex_lock(&orch->mu);
    /* Find the donor slot by node_id (set at dispatch for local; for peers
     * we set it on first callback). Match by endpoint if id mismatches. */
    int matched = -1;
    for (int i = 0; i < orch->n_donors; i++) {
        if (orch->donors[i].node_id &&
            strcmp(orch->donors[i].node_id, donor_id) == 0) {
            matched = i; break;
        }
    }
    if (matched < 0) {
        /* First callback from this donor: claim the first slot with
         * NULL node_id (peer slots start unidentified). */
        for (int i = 0; i < orch->n_donors; i++) {
            if (orch->donors[i].node_id == NULL && !orch->donors[i].terminal) {
                orch->donors[i].node_id = sdsnew(donor_id);
                matched = i; break;
            }
        }
    }
    if (matched < 0) {
        pthread_mutex_unlock(&orch->mu);
        serverLog(LL_WARNING,
            "RDMA MIGRATE-COMPLETE: orch_id=%lld donor_id=%s — no slot matched",
            want_id, donor_id);
        addReplyError(c, "no donor slot matched");
        return;
    }
    if (is_chain_durable) {
        /* Non-terminal: just arm the early-dispatch flag the sequencer waits
         * on. Do NOT touch terminal/n_terminal - the full DONE callback (with
         * all 3 durability flags) still arrives later and completes the donor. */
        orch->donors[matched].chain_durable = 1;
        pthread_mutex_unlock(&orch->mu);
        serverLog(LL_NOTICE,
            "RDMA MIGRATE-COMPLETE orch_id=%lld donor=%s CHAIN_DURABLE "
            "(pre-RECP_DURABLE early-dispatch signal)",
            want_id, donor_id);
        addReply(c, shared.ok);
        return;
    }
    if (!orch->donors[matched].terminal) {
        orch->donors[matched].terminal = 1;
        orch->donors[matched].terminal_state = st;
        orch->donors[matched].applied = applied;
        /* A terminal callback also implies chain-durable (DONE) or supersedes
         * it (FAILED) - keep the sequencer's wait satisfied either way. */
        orch->donors[matched].chain_durable = 1;
        orch->n_terminal++;
        if (st == RDMA_MIG_FAILED) orch->n_failed++;
    }
    if (orch->n_terminal == orch->n_donors) {
        orch->state = (orch->n_failed > 0) ? RDMA_ORCH_FAILED : RDMA_ORCH_DONE;
        orch->t_ended = time(NULL);
        serverLog(LL_NOTICE,
            "RDMA MIGRATE-ALL orch_id=%lld %s n_donors=%d n_failed=%d elapsed=%lds",
            orch->id, orchStateName(orch->state), orch->n_donors,
            orch->n_failed, (long) (orch->t_ended - orch->t_started));
    }
    pthread_mutex_unlock(&orch->mu);
    serverLog(LL_NOTICE,
        "RDMA MIGRATE-COMPLETE orch_id=%lld donor=%s state=%s applied=%lld (terminal=%d/%d)",
        want_id, donor_id, st_str, applied,
        orch->n_terminal, orch->n_donors);
    addReply(c, shared.ok);
}

void rdmaOrchestrationFree(dict *d, void *v) {
    (void) d;
    rdmaOrchestration *orch = v;
    if (orch == NULL) return;
    if (orch->donors) {
        for (int i = 0; i < orch->n_donors; i++) {
            if (orch->donors[i].endpoint) sdsfree(orch->donors[i].endpoint);
            if (orch->donors[i].node_id)  sdsfree(orch->donors[i].node_id);
            if (orch->donors[i].err)      sdsfree(orch->donors[i].err);
        }
        zfree(orch->donors);
    }
    pthread_mutex_destroy(&orch->mu);
    zfree(orch);
}
