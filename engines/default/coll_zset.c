/* -*- Mode: C; tab-width: 4; c-basic-offset: 4; indent-tabs-mode: nil -*- */
/*
 * arcus-memcached - Arcus memory cache server
 * Copyright 2010-2014 NAVER Corp.
 * Copyright 2014-2020 JaM2in Co., Ltd.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
#include "config.h"
#include <fcntl.h>
#include <errno.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <time.h>
#include <assert.h>
#include <sched.h>
#include <inttypes.h>
#include <math.h>

/* Dummy PERSISTENCE_ACTION Macros */
#define PERSISTENCE_ACTION_BEGIN(a, b)
#define PERSISTENCE_ACTION_END(a)

#include "default_engine.h"
#include "item_clog.h"
#include "bplus_tree.h"
#include "hash_tree.h"

static struct default_engine *engine=NULL;
static struct engine_config  *config=NULL; // engine config
static EXTENSION_LOGGER_DESCRIPTOR *logger;

/* Cache Lock */
static inline void LOCK_CACHE(void)
{
    pthread_mutex_lock(&engine->cache_lock);
}

static inline void UNLOCK_CACHE(void)
{
    pthread_mutex_unlock(&engine->cache_lock);
}

/* zset delete context for bplus delete_post (see zset_elem_delete_post) */
typedef struct {
    zset_meta_info         *info;
    enum elem_delete_cause  cause;
    bool                    htree_delete; /* delete in hash tree */
} zset_delete_ctx;

/*
 * ZSET collection management
 */
static const void *zset_get_bkey(const bplus_elem_item *elem, uint32_t *nbkey);
static const void *zset_get_eflag(const bplus_elem_item *elem, uint32_t *neflag);
static const void *zset_get_value(const bplus_elem_item *elem, uint32_t *nvalue);
static const void *zset_get_key(const htree_elem_item *elem, uint16_t *nkey);
static void        zset_elem_delete_post(bplus_elem_item *elem, void *arg);

static bplus_ops zset_bplus_ops = {
    .get_bkey    = zset_get_bkey,
    .get_eflag   = zset_get_eflag,
    .get_value   = zset_get_value,
    .delete_post = zset_elem_delete_post
};

static htree_ops zset_htree_ops = {
    .get_key = zset_get_key
};

static const void *zset_get_bkey(const bplus_elem_item *elem, uint32_t *nbkey)
{
    const zset_elem_item *e = (const zset_elem_item *)elem;
    *nbkey = 0;
    return e->data;
}

static const void *zset_get_eflag(const bplus_elem_item *elem, uint32_t *neflag)
{
    const zset_elem_item *e = (const zset_elem_item *)elem;
    *neflag = e->neflag;
    return e->data + sizeof(uint64_t);
}

static const void *zset_get_value(const bplus_elem_item *elem, uint32_t *nvalue)
{
    /* used as the duplicate-bkey tiebreak: two elems with the same score
     * are ordered by member.
     */
    const zset_elem_item *e = (const zset_elem_item *)elem;
    *nvalue = e->nbytes;
    return e->data + sizeof(uint64_t) + e->neflag;
}

static const void *zset_get_key(const htree_elem_item *elem, uint16_t *nkey)
{
    const zset_elem_item *e = (const zset_elem_item *)elem;
    *nkey = e->nbytes;
    return e->data + sizeof(uint64_t) + e->neflag;
}

static inline uint32_t do_zset_elem_ntotal(zset_elem_item *elem)
{
    return sizeof(zset_elem_item) + sizeof(uint64_t)
           + elem->neflag + elem->nbytes;
}

static ENGINE_ERROR_CODE do_zset_item_find(const void *key, const uint32_t nkey,
                                           bool do_update, hash_item **item)
{
    *item = NULL;
    hash_item *it = do_item_get(key, nkey, do_update);
    if (it == NULL) {
        return ENGINE_KEY_ENOENT;
    }
    if (IS_ZSET_ITEM(it)) {
        *item = it;
        return ENGINE_SUCCESS;
    } else {
        do_item_release(it);
        return ENGINE_EBADTYPE;
    }
}

static int32_t do_zset_real_maxcount(int32_t maxcount)
{
    int32_t real_maxcount = maxcount;

    if (maxcount < 0) {
        /* It has the max_zset_size that can be increased in the future */
        real_maxcount = -1;
    } else if (maxcount == 0) {
        real_maxcount = DEFAULT_ZSET_SIZE;
    } else if (maxcount > config->max_zset_size) {
        real_maxcount = config->max_zset_size;
    }
    return real_maxcount;
}

static hash_item *do_zset_item_alloc(const void *key, const uint32_t nkey,
                                     const void *value, const uint32_t nbytes,
                                     item_attr *attrp)
{
    uint32_t real_nbytes = META_OFFSET_IN_ITEM(nkey,nbytes)
                         + sizeof(zset_meta_info) - nkey;

    hash_item *it = do_item_alloc(key, nkey, attrp->flags, attrp->exptime,
                                  real_nbytes);
    if (it != NULL) {
        it->iflag |= ITEM_IFLAG_ZSET;
        it->nbytes = nbytes; /* NOT real_nbytes */
        memcpy(item_get_data(it), value, nbytes);

        /* initialize zset meta information */
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        info->mcnt = do_zset_real_maxcount(attrp->maxcount);
        info->ccnt = 0;
        info->ovflact = OVFL_ERROR;
        info->mflags  = 0;
#ifdef ENABLE_STICKY_ITEM
        if (IS_STICKY_EXPTIME(attrp->exptime)) info->mflags |= COLL_META_FLAG_STICKY;
#endif
        if (attrp->readable == 1)              info->mflags |= COLL_META_FLAG_READABLE;
        info->itdist  = (uint16_t)((size_t*)info-(size_t*)it);
        info->stotal  = 0;
        bplus_init(&info->bplus, &zset_bplus_ops, true);
        htree_init(&info->htree, &zset_htree_ops);
        assert((hash_item*)COLL_GET_HASH_ITEM(info) == it);
    }
    return it;
}

static zset_elem_item *do_zset_elem_alloc(const uint32_t neflag, const uint32_t nbytes)
{
    size_t ntotal = sizeof(zset_elem_item) + sizeof(uint64_t) + neflag + nbytes;

    zset_elem_item *elem = do_item_mem_alloc(ntotal, LRU_CLSID_FOR_SMALL);
    if (elem != NULL) {
        elem->slabs_clsid = slabs_clsid(ntotal);
        assert(elem->slabs_clsid > 0);

        elem->refcount    = 0;
        elem->linked      = 0;
        elem->neflag      = (uint8_t)neflag;
        elem->nbytes      = (uint16_t)nbytes;
    }
    return elem;
}

static void do_zset_elem_free(zset_elem_item *elem)
{
    assert(elem->refcount == 0);
    assert(elem->slabs_clsid != 0);
    size_t ntotal = do_zset_elem_ntotal(elem);
    do_item_mem_free(elem, ntotal);
}

static void do_zset_elem_release(zset_elem_item *elem)
{
    if (elem->refcount != 0) {
        elem->refcount--;
    }
    if (elem->refcount == 0 && elem->linked == 0) {
        do_zset_elem_free(elem);
    }
}

static void do_zset_make_bkey_range(const score_range *srange, bkey_range *bkrange)
{
    uint64_t from_score, to_score;

    from_score = mc_double_to_u64key(srange->from_score);
    to_score = mc_double_to_u64key(srange->to_score);

    memcpy(bkrange->from_bkey, &from_score, sizeof(uint64_t));
    memcpy(bkrange->to_bkey, &to_score, sizeof(uint64_t));
    bkrange->from_nbkey = 0;
    bkrange->to_nbkey = 0;
}

static int do_zset_bkey_range_type(const bkey_range *bkrange)
{
    int comp = BKEY_COMP(bkrange->from_bkey, bkrange->from_nbkey,
                         bkrange->to_bkey,   bkrange->to_nbkey);
    if (comp == 0)      return BKEY_RANGE_TYPE_SIN; /* single score */
    else if (comp < 0)  return BKEY_RANGE_TYPE_ASC; /* ascending */
    else                return BKEY_RANGE_TYPE_DSC; /* descending */
}

static void zset_elem_delete_post(bplus_elem_item *elem, void *arg)
{
    if (arg == NULL) {
        /* the caller handles the elem */
        return;
    }

    zset_elem_item *e = (zset_elem_item *)elem;
    zset_delete_ctx *ctx = (zset_delete_ctx *)arg;
    zset_meta_info *info = ctx->info;
    size_t space_decreased = 0;

    if (ctx->htree_delete) {
        const char *member = (const char *)e->data + sizeof(uint64_t) + e->neflag;
        zset_elem_item *deleted = (zset_elem_item *)htree_elem_delete(&info->htree, e->hval,
                                                                      member, e->nbytes,
                                                                      &space_decreased);
        assert(deleted == e);
    }

    CLOG_ZSET_ELEM_DELETE(info, e, ctx->cause);
    info->ccnt--;
    if (info->stotal > 0) { /* apply memory space */
        size_t stotal = slabs_space_size(do_zset_elem_ntotal(e)) + space_decreased;
        do_coll_space_decr((coll_meta_info *)info, ITEM_TYPE_ZSET, stotal);
    }
    assert(e->linked == 0);
    if (e->refcount == 0) {
        do_zset_elem_free(e);
    }
}

static ENGINE_ERROR_CODE do_zset_elem_replace(zset_meta_info *info, htree_prev_info *pinfo,
                                              zset_elem_item *new_elem)
{
    zset_elem_item *old_elem = (pinfo->prev != NULL) ? (zset_elem_item *)pinfo->prev->next
                                                     : (zset_elem_item *)pinfo->node->htab[pinfo->hidx];
    const void *member = new_elem->data + sizeof(uint64_t) + new_elem->neflag;
    bplus_elem_posi path[BPLUS_MAX_DEPTH];
    zset_elem_item *replaced;
    size_t space_increased = 0;
    size_t space_decreased = 0;

    /* same score and eflag: nothing to replace */
    if (old_elem->neflag == new_elem->neflag &&
        memcmp(old_elem->data, new_elem->data,
               sizeof(uint64_t) + new_elem->neflag) == 0) {
        do_zset_elem_free(new_elem);
        return ENGINE_SUCCESS;
    }

    /* replace in bplus tree */
    if (bplus_elem_find(&info->bplus, new_elem->data, 0,
                        member, new_elem->nbytes, path) != NULL) {
        /* same score: replace in place */
        replaced = (zset_elem_item *)bplus_elem_replace(&path[0], (bplus_elem_item *)new_elem);
        assert(replaced == old_elem);
    } else {
        /* score changed: add at the new position, then remove the old one */
        ENGINE_ERROR_CODE ret = bplus_elem_add(&info->bplus, path, (bplus_elem_item *)new_elem,
                                               &space_increased);
        if (ret != ENGINE_SUCCESS) {
            return ret;
        }
        uint32_t deleted = bplus_elem_delete(&info->bplus, old_elem->data, 0,
                                             member, old_elem->nbytes, NULL,
                                             NULL, NULL, &space_decreased);
        assert(deleted == 1);
    }

    /* replace in hash tree */
    replaced = (zset_elem_item *)htree_elem_replace(pinfo, (htree_elem_item *)new_elem);
    assert(replaced == old_elem);
    assert(old_elem->linked == 0);

    CLOG_ZSET_ELEM_INSERT(info, old_elem, new_elem);

    /* apply memory space */
    size_t old_stotal = slabs_space_size(do_zset_elem_ntotal(old_elem)) + space_decreased;
    size_t new_stotal = slabs_space_size(do_zset_elem_ntotal(new_elem)) + space_increased;

    if (new_stotal != old_stotal) {
        assert(info->stotal > 0);
        if (new_stotal > old_stotal)
            do_coll_space_incr((coll_meta_info *)info, ITEM_TYPE_ZSET, (new_stotal-old_stotal));
        else
            do_coll_space_decr((coll_meta_info *)info, ITEM_TYPE_ZSET, (old_stotal-new_stotal));
    }

    if (old_elem->refcount == 0) {
        do_zset_elem_free(old_elem);
    }
    return ENGINE_SUCCESS;
}

static ENGINE_ERROR_CODE do_zset_elem_add(zset_meta_info *info, htree_prev_info *pinfo,
                                          zset_elem_item *elem)
{
    ENGINE_ERROR_CODE ret;
    bplus_elem_posi path[BPLUS_MAX_DEPTH];
    const void *member = elem->data + sizeof(uint64_t) + elem->neflag;

#ifdef ENABLE_STICKY_ITEM
    /* sticky memory limit check */
    if (IS_STICKY_COLLFLG(info)) {
        if (do_item_sticky_overflowed())
            return ENGINE_ENOMEM;
    }
#endif

    /* overflow check */
    assert(info->ovflact == OVFL_ERROR);
    uint32_t real_mcnt = (info->mcnt > 0 ? info->mcnt : config->max_zset_size);
    if (info->ccnt >= real_mcnt) {
        return ENGINE_EOVERFLOW;
    }

    size_t space_increased = 0;
    ret = htree_elem_add(&info->htree, (htree_elem_item *)elem, pinfo, &space_increased);
    if (ret != ENGINE_SUCCESS) {
        return ret;
    }

    /* insert position (bplus) only; member already unique, so never found */
    bplus_elem_item *find = bplus_elem_find(&info->bplus, elem->data, 0,
                                            member, elem->nbytes, path);
    assert(find == NULL);

    ret = bplus_elem_add(&info->bplus, path, (bplus_elem_item *)elem, &space_increased);
    if (ret != ENGINE_SUCCESS) {
        size_t space_decreased = 0;
        htree_elem_delete(&info->htree, elem->hval, member, elem->nbytes, &space_decreased);
        assert(elem->linked == 0);

        assert(space_increased >= space_decreased);
        if (space_increased > space_decreased) {
            do_coll_space_incr((coll_meta_info *)info, ITEM_TYPE_ZSET,
                               space_increased - space_decreased);
        }

        return ret;
    }

    CLOG_ZSET_ELEM_INSERT(info, NULL, elem);
    info->ccnt++;
    if (1) { /* apply memory space */
        size_t stotal = slabs_space_size(do_zset_elem_ntotal(elem)) + space_increased;
        do_coll_space_incr((coll_meta_info *)info, ITEM_TYPE_ZSET, stotal);
    }

    return ENGINE_SUCCESS;
}

static ENGINE_ERROR_CODE do_zset_elem_insert(hash_item *it, zset_elem_item *elem,
                                             const bool replace_if_exist,
                                             ENGINE_UPDATE_COND cond, bool *replaced)
{
    zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
    ENGINE_ERROR_CODE ret;
    htree_prev_info pinfo;
    zset_elem_item *find;
    const void *member = elem->data + sizeof(uint64_t) + elem->neflag;

    /* check uniqueness + insert position (htree) */
    elem->hval = genhash_string_hash(member, elem->nbytes);
    find = (zset_elem_item *)htree_elem_find(&info->htree, elem->hval,
                                             member, elem->nbytes, &pinfo);

    if (find != NULL) {
        if (!replace_if_exist) {
            return ENGINE_ELEM_EEXISTS;
        }
        /* update condition check: score */
        if ((cond == UPDATE_COND_GT &&
             !UINT64_ISGT((const uint64_t *)elem->data, (const uint64_t *)find->data)) ||
            (cond == UPDATE_COND_LT &&
             !UINT64_ISLT((const uint64_t *)elem->data, (const uint64_t *)find->data))) {
            return ENGINE_NOT_STORED;
        }
#ifdef ENABLE_STICKY_ITEM
        /* Do not check sticky memory limit.
         * Because, only score and eflag can be changed,
         * so the space difference is negligible.
         */
#endif
        ret = do_zset_elem_replace(info, &pinfo, elem);
        if (ret != ENGINE_SUCCESS) {
            return ret;
        }
        if (replaced) *replaced = true;
        return ENGINE_SUCCESS;
    }

    return do_zset_elem_add(info, &pinfo, elem);
}

static ENGINE_ERROR_CODE do_zset_elem_update(zset_meta_info *info,
                                             const char *member, const uint32_t nbytes,
                                             const uint64_t *score,
                                             ENGINE_UPDATE_COND cond, const eflag_update *eupdate)
{
    htree_prev_info pinfo;
    zset_elem_item *elem;
    unsigned char *ptr;
    uint32_t new_neflag;

    int hval = genhash_string_hash(member, nbytes);
    elem = (zset_elem_item *)htree_elem_find(&info->htree, hval, member, nbytes, &pinfo);
    if (elem == NULL) {
        return ENGINE_ELEM_ENOENT;
    }

    /* validation check: eflag update */
    if (eupdate != NULL && eupdate->neflag > 0 && eupdate->bitwop < BITWISE_OP_MAX) {
        if (eupdate->offset >= elem->neflag || eupdate->neflag > (elem->neflag-eupdate->offset)) {
            return ENGINE_EBADEFLAG;
        }
    }

    /* update condition check: score */
    if ((cond == UPDATE_COND_GT && !UINT64_ISGT(score, (const uint64_t *)elem->data)) ||
        (cond == UPDATE_COND_LT && !UINT64_ISLT(score, (const uint64_t *)elem->data))) {
        return ENGINE_NOT_STORED;
    }

    new_neflag = (eupdate == NULL || eupdate->bitwop < BITWISE_OP_MAX ? elem->neflag : eupdate->neflag);

    if (elem->refcount == 0 &&
        (score == NULL || UINT64_ISEQ(score, (const uint64_t *)elem->data)) &&
        elem->neflag == new_neflag) {
        /* same score and eflag size */
        /* do in-place update */
        if (eupdate != NULL) {
            if (eupdate->bitwop < BITWISE_OP_MAX) {
                ptr = elem->data + sizeof(uint64_t) + eupdate->offset;
                (*BINARY_BITWISE_OP[eupdate->bitwop])(ptr, eupdate->eflag, eupdate->neflag, ptr);
            } else {
                if (eupdate->neflag > 0) {
                    memcpy(elem->data + sizeof(uint64_t), eupdate->eflag, eupdate->neflag);
                }
            }
        }
        CLOG_ZSET_ELEM_INSERT(info, elem, elem);
    } else {
        /* different score or eflag size */
#ifdef ENABLE_STICKY_ITEM
        /* Do not check sticky memory limit.
         * Because, only score and eflag can be changed,
         * so the space difference is negligible.
         */
#endif

        zset_elem_item *new_elem = do_zset_elem_alloc(new_neflag, elem->nbytes);
        if (new_elem == NULL) {
            return ENGINE_ENOMEM;
        }

        /* build the new element */
        if (score != NULL) {
            memcpy(new_elem->data, score, sizeof(uint64_t));
        } else {
            memcpy(new_elem->data, elem->data, sizeof(uint64_t));
        }
        ptr = new_elem->data + sizeof(uint64_t);

        if (eupdate == NULL || eupdate->bitwop < BITWISE_OP_MAX) {
            if (elem->neflag > 0) {
                memcpy(ptr, elem->data + sizeof(uint64_t), elem->neflag);
            }
            if (eupdate != NULL) {
                (*BINARY_BITWISE_OP[eupdate->bitwop])(ptr + eupdate->offset, eupdate->eflag,
                                                      eupdate->neflag, ptr + eupdate->offset);
            }
        } else {
            if (eupdate->neflag > 0) {
                memcpy(ptr, eupdate->eflag, eupdate->neflag);
            }
        }

        memcpy(ptr + new_neflag, elem->data + sizeof(uint64_t) + elem->neflag, elem->nbytes);
        new_elem->hval = elem->hval;

        /* replace the element */
        ENGINE_ERROR_CODE ret = do_zset_elem_replace(info, &pinfo, new_elem);
        if (ret != ENGINE_SUCCESS) {
            do_zset_elem_free(new_elem);
            return ret;
        }
    }

    return ENGINE_SUCCESS;
}

static ENGINE_ERROR_CODE do_zset_elem_delete(zset_meta_info *info,
                                             const char *member, const uint32_t nbytes)
{
    bplus_meta *bplus = &info->bplus;
    ENGINE_ERROR_CODE ret = ENGINE_ELEM_ENOENT;
    zset_delete_ctx delete_ctx = {info, ELEM_DELETE_NORMAL, false};
    size_t space_decreased = 0;

    if (bplus->root != NULL) {
        int hval = genhash_string_hash(member, nbytes);
        zset_elem_item *elem = (zset_elem_item *)htree_elem_delete(&info->htree, hval,
                                                                   member, nbytes,
                                                                   &space_decreased);
        if (elem != NULL) {
            uint32_t deleted = bplus_elem_delete(bplus, elem->data, 0, member, nbytes, NULL,
                                                 &delete_ctx, NULL, &space_decreased);
            assert(deleted == 1);
            if (info->stotal > 0 && space_decreased > 0) { /* apply memory space */
                do_coll_space_decr((coll_meta_info *)info, ITEM_TYPE_ZSET, space_decreased);
            }
            ret = ENGINE_SUCCESS;
        }
    }
    return ret;
}

static uint32_t do_zset_elem_delete_by_score(zset_meta_info *info,
                                             const int bkrtype, const bkey_range *bkrange,
                                             const eflag_filter *efilter, const uint32_t count,
                                             uint32_t *opcost)
{
    zset_delete_ctx delete_ctx = {info, ELEM_DELETE_NORMAL, true};
    uint32_t delcnt;
    size_t space_decreased = 0;

    CLOG_ELEM_DELETE_BEGIN((coll_meta_info*)info, count, ELEM_DELETE_NORMAL);
    /* hash tree delete is done in delete_post */
    delcnt = bplus_elem_delete_bulk(&info->bplus, (bkrtype != BKEY_RANGE_TYPE_DSC), bkrange,
                                    efilter, 0, count, &delete_ctx, opcost, &space_decreased);
    if (info->stotal > 0 && space_decreased > 0) { /* apply memory space */
        do_coll_space_decr((coll_meta_info *)info, ITEM_TYPE_ZSET, space_decreased);
    }
    CLOG_ELEM_DELETE_END((coll_meta_info*)info, ELEM_DELETE_NORMAL);
    return delcnt;
}

static int adjust_zset_position_range(zset_meta_info *info, int *from_posi, int *to_posi)
{
    if (info->ccnt <= 0) return -1; /* out of range */

    if (*from_posi < 0) {
        *from_posi += info->ccnt;
    }
    if (*to_posi < 0) {
        *to_posi += info->ccnt;
    }

    if (*from_posi < 0) {
        if (*to_posi < 0) return -1; /* out of range */
        *from_posi = 0;
    } else if (*from_posi >= info->ccnt) {
        if (*to_posi >= info->ccnt) return -1; /* out of range */
        *from_posi = info->ccnt-1;
    }
    if (*to_posi < 0) {
        *to_posi = 0;
    } else if (*to_posi >= info->ccnt) {
        *to_posi = info->ccnt-1;
    }
    return 0;
}

static uint32_t do_zset_elem_delete_by_position(zset_meta_info *info,
                                                const uint32_t index, const uint32_t count)
{
    zset_delete_ctx delete_ctx = {info, ELEM_DELETE_NORMAL, true};
    uint32_t delcnt;
    size_t space_decreased = 0;

    CLOG_ELEM_DELETE_BEGIN((coll_meta_info*)info, count, ELEM_DELETE_NORMAL);
    if (index == 0 && count >= info->ccnt) { /* delete all */
        /* delete all elements in the hash tree at once */
        (void)htree_elem_delete_bulk(&info->htree, 0 /* all */, NULL, &space_decreased);
        delete_ctx.htree_delete = false;
    } /* else, hash tree delete is done in delete_post */
    delcnt = bplus_elem_delete_by_posi(&info->bplus, index, count,
                                       &delete_ctx, &space_decreased);
    if (info->stotal > 0 && space_decreased > 0) { /* apply memory space */
        do_coll_space_decr((coll_meta_info *)info, ITEM_TYPE_ZSET, space_decreased);
    }
    CLOG_ELEM_DELETE_END((coll_meta_info*)info, ELEM_DELETE_NORMAL);
    return delcnt;
}

static ENGINE_ERROR_CODE do_zset_elem_arithmetic(zset_meta_info *info,
                                                 const char *member, const uint32_t nbytes,
                                                 const bool increment, const bool create,
                                                 const double delta, const uint64_t initial,
                                                 const eflag_t *eflagp,
                                                 uint64_t *result)
{
    ENGINE_ERROR_CODE ret;
    htree_prev_info pinfo;
    zset_elem_item *elem;
    uint64_t score;
    double value;

    int hval = genhash_string_hash(member, nbytes);
    elem = (zset_elem_item *)htree_elem_find(&info->htree, hval, member, nbytes, &pinfo);

    if (elem != NULL) {
        memcpy(&score, elem->data, sizeof(uint64_t));
        value = mc_u64key_to_double(score);
        value = (increment ? value + delta : value - delta);
        if (isnan(value)) { /* ex) inf + -inf */
            return ENGINE_EINVAL;
        }
        score = mc_double_to_u64key(value);

#ifdef ENABLE_STICKY_ITEM
        /* Do not check sticky memory limit.
         * Because, only score can be changed,
         * so the space difference is negligible.
         */
#endif
        /* the score decides the position: always replace the element */
        zset_elem_item *new_elem = do_zset_elem_alloc(elem->neflag, elem->nbytes);
        if (new_elem == NULL) {
            return ENGINE_ENOMEM;
        }
        memcpy(new_elem->data, &score, sizeof(uint64_t));
        memcpy(new_elem->data + sizeof(uint64_t), elem->data + sizeof(uint64_t),
               elem->neflag + elem->nbytes);
        new_elem->hval = elem->hval;

        ret = do_zset_elem_replace(info, &pinfo, new_elem);
        if (ret != ENGINE_SUCCESS) {
            do_zset_elem_free(new_elem);
            return ret;
        }
        *result = score;
        return ENGINE_SUCCESS;
    }

    if (!create) return ENGINE_ELEM_ENOENT;

    elem = do_zset_elem_alloc((eflagp == NULL || eflagp->len == EFLAG_NULL ? 0 : eflagp->len),
                              nbytes);
    if (elem == NULL) {
        return ENGINE_ENOMEM;
    }

    memcpy(elem->data, &initial, sizeof(uint64_t));
    if (eflagp == NULL || eflagp->len == EFLAG_NULL) {
        memcpy(elem->data + sizeof(uint64_t), member, nbytes);
    } else {
        memcpy(elem->data + sizeof(uint64_t), eflagp->val, eflagp->len);
        memcpy(elem->data + sizeof(uint64_t) + eflagp->len, member, nbytes);
    }
    elem->hval = hval;

    ret = do_zset_elem_add(info, &pinfo, elem);
    if (ret != ENGINE_SUCCESS) {
        do_zset_elem_free(elem);
        return ret;
    }

    *result = initial;
    return ENGINE_SUCCESS;
}

static ENGINE_ERROR_CODE do_zset_elem_get(zset_meta_info *info,
                                          const char *member, const uint32_t nbytes,
                                          const bool delete, zset_elem_item **elem)
{
    zset_delete_ctx delete_ctx = {info, ELEM_DELETE_NORMAL, false};
    size_t space_decreased = 0;

    int hval = genhash_string_hash(member, nbytes);
    if (!htree_elem_get(&info->htree, hval, member, nbytes,
                        delete, (htree_elem_item **)elem, &space_decreased)) {
        return ENGINE_ELEM_ENOENT;
    }
    if (delete) {
        uint32_t deleted = bplus_elem_delete(&info->bplus, (*elem)->data, 0,
                                             member, nbytes, NULL,
                                             &delete_ctx, NULL, &space_decreased);
        assert(deleted == 1);
        if (info->stotal > 0 && space_decreased > 0) { /* apply memory space */
            do_coll_space_decr((coll_meta_info *)info, ITEM_TYPE_ZSET, space_decreased);
        }
    }
    return ENGINE_SUCCESS;
}

static ENGINE_ERROR_CODE do_zset_elem_position(zset_meta_info *info,
                                               const char *member, const uint32_t nbytes,
                                               ENGINE_BTREE_ORDER order,
                                               int *position, uint64_t *score)
{
    zset_elem_item *elem;

    int hval = genhash_string_hash(member, nbytes);
    elem = (zset_elem_item *)htree_elem_find(&info->htree, hval, member, nbytes, NULL);
    if (elem == NULL) {
        return ENGINE_ELEM_ENOENT;
    }

    int posi = bplus_posi_find(&info->bplus, elem->data, 0, member, nbytes, order);
    assert(posi >= 0);
    *position = posi;
    memcpy(score, elem->data, sizeof(uint64_t));
    return ENGINE_SUCCESS;
}

static uint32_t do_zset_elem_get_by_score(zset_meta_info *info,
                                          const int bkrtype, const bkey_range *bkrange,
                                          const eflag_filter *efilter, ENGINE_BTREE_ORDER order,
                                          const uint32_t offset, const uint32_t count,
                                          const bool delete, zset_elem_item **elem_array,
                                          uint32_t *opcost)
{
    zset_delete_ctx delete_ctx = {info, ELEM_DELETE_NORMAL, true};
    uint32_t tot_found;
    size_t space_decreased = 0;
    /* the order is used only for a single score, which can have duplicate elements */
    bool forward = (bkrtype == BKEY_RANGE_TYPE_SIN ? (order == BTREE_ORDER_ASC)
                                                   : (bkrtype == BKEY_RANGE_TYPE_ASC));

    if (delete) {
        CLOG_ELEM_DELETE_BEGIN((coll_meta_info*)info, count, ELEM_DELETE_NORMAL);
    }
    /* hash tree delete is done in delete_post */
    tot_found = bplus_elem_get_bulk(&info->bplus, forward, bkrange, efilter, offset, count,
                                    delete, &delete_ctx, (bplus_elem_item **)elem_array,
                                    opcost, NULL, &space_decreased);
    if (delete) {
        if (info->stotal > 0 && space_decreased > 0) { /* apply memory space */
            do_coll_space_decr((coll_meta_info *)info, ITEM_TYPE_ZSET, space_decreased);
        }
        CLOG_ELEM_DELETE_END((coll_meta_info*)info, ELEM_DELETE_NORMAL);
    }
    return tot_found;
}

static ENGINE_ERROR_CODE do_zset_elem_get_by_position(zset_meta_info *info,
                                                      const uint32_t index, const uint32_t count,
                                                      const bool forward, const bool delete,
                                                      zset_elem_item **elem_array,
                                                      uint32_t *elem_count)
{
    zset_delete_ctx delete_ctx = {info, ELEM_DELETE_NORMAL, true};
    size_t space_decreased = 0;
    ENGINE_ERROR_CODE ret;

    if (delete) {
        CLOG_ELEM_DELETE_BEGIN((coll_meta_info*)info, count, ELEM_DELETE_NORMAL);
    }
    if (delete && index == (forward ? 0 : info->ccnt - 1) &&
        count >= info->ccnt) { /* delete all */
        /* delete all elements in the hash tree at once */
        (void)htree_elem_delete_bulk(&info->htree, 0 /* all */, NULL, &space_decreased);
        delete_ctx.htree_delete = false;
    } /* else, hash tree delete is done in delete_post */
    ret = bplus_elem_get_by_posi(&info->bplus, index, count, forward,
                                 delete, &delete_ctx,
                                 (bplus_elem_item **)elem_array, elem_count,
                                 &space_decreased);
    if (delete) {
        if (info->stotal > 0 && space_decreased > 0) { /* apply memory space */
            do_coll_space_decr((coll_meta_info *)info, ITEM_TYPE_ZSET, space_decreased);
        }
        CLOG_ELEM_DELETE_END((coll_meta_info*)info, ELEM_DELETE_NORMAL);
    }
    return ret;
}

static uint32_t do_zset_elem_get_rand(zset_meta_info *info,
                                      const uint32_t count, const bool delete,
                                      zset_elem_item **elem_array)
{
    uint32_t fcnt;
    zset_delete_ctx delete_ctx = {info, ELEM_DELETE_NORMAL, false};
    size_t space_decreased = 0;

    if (delete) {
        CLOG_ELEM_DELETE_BEGIN((coll_meta_info*)info, count, ELEM_DELETE_NORMAL);
    }
    if (count >= info->ccnt || count == 0) { /* Return all */
        if (delete) {
            /* delete all elements in the hash tree at once */
            (void)htree_elem_delete_bulk(&info->htree, 0 /* all */, NULL, &space_decreased);
        }
        fcnt = bplus_elem_get_bulk(&info->bplus, true, NULL, NULL, 0, 0 /* all */,
                                   delete, &delete_ctx, (bplus_elem_item **)elem_array,
                                   NULL, NULL, &space_decreased);
    } else { /* Return some */
        fcnt = htree_elem_get_rand(&info->htree, count, delete,
                                   (htree_elem_item **)elem_array, &space_decreased);
        if (delete) {
            for (int ii = 0; ii < fcnt; ii++) {
                zset_elem_item *elem = elem_array[ii];
                const char *member = (const char *)elem->data + sizeof(uint64_t) + elem->neflag;
                uint32_t deleted = bplus_elem_delete(&info->bplus, elem->data, 0,
                                                     member, elem->nbytes, NULL,
                                                     &delete_ctx, NULL, &space_decreased);
                assert(deleted == 1);
            }
        }
    }
    if (delete) {
        if (info->stotal > 0 && space_decreased > 0) { /* apply memory space */
            do_coll_space_decr((coll_meta_info *)info, ITEM_TYPE_ZSET, space_decreased);
        }
        CLOG_ELEM_DELETE_END((coll_meta_info*)info, ELEM_DELETE_NORMAL);
    }
    return fcnt;
}

/*
 * ZSET Interface Functions
 */
ENGINE_ERROR_CODE zset_struct_create(const char *key, const uint32_t nkey,
                                     const void *value, const uint32_t nbytes,
                                     item_attr *attrp, const void *cookie)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    PERSISTENCE_ACTION_BEGIN(cookie, UPD_ZSET_CREATE);

    LOCK_CACHE();
    it = do_item_get(key, nkey, DONT_UPDATE);
    if (it != NULL) {
        do_item_release(it);
        ret = ENGINE_KEY_EEXISTS;
    } else {
        it = do_zset_item_alloc(key, nkey, value, nbytes, attrp);
        if (it == NULL) {
            ret = ENGINE_ENOMEM;
        } else {
            ret = do_item_link(it);
            do_item_release(it);
        }
    }
    UNLOCK_CACHE();

    PERSISTENCE_ACTION_END(ret);
    return ret;
}

zset_elem_item *zset_elem_alloc(const uint32_t neflag, const uint32_t nbytes)
{
    zset_elem_item *elem;
    LOCK_CACHE();
    elem = do_zset_elem_alloc(neflag, nbytes);
    UNLOCK_CACHE();
    return elem;
}

void zset_elem_free(zset_elem_item *elem)
{
    LOCK_CACHE();
    assert(elem->linked == 0);
    do_zset_elem_free(elem);
    UNLOCK_CACHE();
}

void zset_elem_release(zset_elem_item **elem_array, const int elem_count)
{
    int cnt = 0;
    LOCK_CACHE();
    while (cnt < elem_count) {
        do_zset_elem_release(elem_array[cnt++]);
        if ((cnt % 100) == 0 && cnt < elem_count) {
            UNLOCK_CACHE();
            LOCK_CACHE();
        }
    }
    UNLOCK_CACHE();
}

ENGINE_ERROR_CODE zset_elem_insert(const char *key, const uint32_t nkey,
                                   zset_elem_item *elem, const bool replace_if_exist,
                                   ENGINE_UPDATE_COND cond, item_attr *attrp,
                                   bool *replaced, bool *created, const void *cookie)
{
    hash_item *it = NULL;
    ENGINE_ERROR_CODE ret;
    PERSISTENCE_ACTION_BEGIN(cookie, UPD_ZSET_ELEM_INSERT);

    assert(replace_if_exist || cond == UPDATE_COND_NONE);

    *created = false;
    *replaced = false;

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DONT_UPDATE, &it);
    if (ret == ENGINE_KEY_ENOENT && attrp != NULL) {
        it = do_zset_item_alloc(key, nkey, "\r\n", 2, attrp);
        if (it == NULL) {
            ret = ENGINE_ENOMEM;
        } else {
            ret = do_item_link(it);
            if (ret == ENGINE_SUCCESS) {
                *created = true;
            }
        }
    }
    if (ret == ENGINE_SUCCESS) {
        ret = do_zset_elem_insert(it, elem, replace_if_exist, cond, replaced);
        if (ret != ENGINE_SUCCESS && *created) {
            do_item_unlink(it, ITEM_UNLINK_NORMAL);
        }
    }
    if (it) {
        do_item_release(it);
    }
    UNLOCK_CACHE();

    PERSISTENCE_ACTION_END(ret);
    return ret;
}

ENGINE_ERROR_CODE zset_elem_update(const char *key, const uint32_t nkey,
                                   const char *member, const uint32_t nbytes,
                                   const double *score,
                                   ENGINE_UPDATE_COND cond, const eflag_update *eupdate,
                                   const void *cookie)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    uint64_t u64score;
    uint64_t *u64scorep = NULL;
    PERSISTENCE_ACTION_BEGIN(cookie, UPD_ZSET_ELEM_INSERT);

    assert(score != NULL || eupdate != NULL);
    assert(score != NULL || cond == UPDATE_COND_NONE);

    if (score != NULL) {
        u64score = mc_double_to_u64key(*score);
        u64scorep = &u64score;
    }

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DONT_UPDATE, &it);
    if (ret == ENGINE_SUCCESS) {
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        do {
            if (info->ccnt == 0) {
                ret = ENGINE_ELEM_ENOENT; break;
            }
            ret = do_zset_elem_update(info, member, nbytes, u64scorep, cond, eupdate);
        } while(0);
        do_item_release(it);
    }
    UNLOCK_CACHE();

    PERSISTENCE_ACTION_END(ret);
    return ret;
}

ENGINE_ERROR_CODE zset_elem_delete(const char *key, const uint32_t nkey,
                                   const char *member, const uint32_t nbytes,
                                   const bool drop_if_empty, bool *dropped,
                                   const void *cookie)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    PERSISTENCE_ACTION_BEGIN(cookie, (drop_if_empty ? UPD_ZSET_ELEM_DELETE_DROP
                                                    : UPD_ZSET_ELEM_DELETE));

    *dropped = false;

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DONT_UPDATE, &it);
    if (ret == ENGINE_SUCCESS) { /* it != NULL */
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        ret = do_zset_elem_delete(info, member, nbytes);
        if (ret == ENGINE_SUCCESS) {
            if (info->ccnt == 0 && drop_if_empty) {
                assert(info->bplus.root == NULL && info->htree.root == NULL);
                do_item_unlink(it, ITEM_UNLINK_NORMAL);
                *dropped = true;
            }
        }
        do_item_release(it);
    }
    UNLOCK_CACHE();

    PERSISTENCE_ACTION_END(ret);
    return ret;
}

ENGINE_ERROR_CODE zset_elem_delete_by_score(const char *key, const uint32_t nkey,
                                            const score_range *srange, const eflag_filter *efilter,
                                            const uint32_t req_count, const bool drop_if_empty,
                                            uint32_t *del_count, uint32_t *opcost, bool *dropped,
                                            const void *cookie)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    bkey_range bkrange;
    int bkrtype;
    do_zset_make_bkey_range(srange, &bkrange);
    bkrtype = do_zset_bkey_range_type(&bkrange);
    PERSISTENCE_ACTION_BEGIN(cookie, (drop_if_empty ? UPD_ZSET_ELEM_DELETE_DROP
                                                    : UPD_ZSET_ELEM_DELETE));

    *dropped = false;

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DONT_UPDATE, &it);
    if (ret == ENGINE_SUCCESS) { /* it != NULL */
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        do {
            if (info->ccnt == 0) {
                ret = ENGINE_ELEM_ENOENT; break;
            }
            *del_count = do_zset_elem_delete_by_score(info, bkrtype, &bkrange, efilter,
                                                      req_count, opcost);
            if (*del_count > 0) {
                if (info->ccnt == 0 && drop_if_empty) {
                    assert(info->bplus.root == NULL && info->htree.root == NULL);
                    do_item_unlink(it, ITEM_UNLINK_NORMAL);
                    *dropped = true;
                }
            } else {
                ret = ENGINE_ELEM_ENOENT;
            }
        } while(0);
        do_item_release(it);
    }
    UNLOCK_CACHE();

    PERSISTENCE_ACTION_END(ret);
    return ret;
}

ENGINE_ERROR_CODE zset_elem_delete_by_position(const char *key, const uint32_t nkey,
                                               int from_posi, int to_posi,
                                               const bool drop_if_empty,
                                               uint32_t *del_count, bool *dropped,
                                               const void *cookie)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    PERSISTENCE_ACTION_BEGIN(cookie, (drop_if_empty ? UPD_ZSET_ELEM_DELETE_DROP
                                                    : UPD_ZSET_ELEM_DELETE));

    *dropped = false;

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DONT_UPDATE, &it);
    if (ret == ENGINE_SUCCESS) { /* it != NULL */
        int      index;
        uint32_t count;
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        do {
            if (adjust_zset_position_range(info, &from_posi, &to_posi) != 0) {
                ret = ENGINE_ELEM_ENOENT; break;
            }
            if (from_posi <= to_posi) {
                index = from_posi;
                count = to_posi - from_posi + 1;
            } else {
                index = to_posi;
                count = from_posi - to_posi + 1;
            }

            *del_count = do_zset_elem_delete_by_position(info, index, count);
            assert(*del_count == count);
            if (info->ccnt == 0 && drop_if_empty) {
                assert(info->bplus.root == NULL && info->htree.root == NULL);
                do_item_unlink(it, ITEM_UNLINK_NORMAL);
                *dropped = true;
            }
        } while(0);
        do_item_release(it);
    }
    UNLOCK_CACHE();

    PERSISTENCE_ACTION_END(ret);
    return ret;
}

ENGINE_ERROR_CODE zset_elem_arithmetic(const char *key, const uint32_t nkey,
                                       const char *member, const uint32_t nbytes,
                                       const bool increment, const bool create,
                                       const double delta, const double initial,
                                       const eflag_t *eflagp,
                                       double *result, const void *cookie)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    uint64_t u64result;
    PERSISTENCE_ACTION_BEGIN(cookie, UPD_ZSET_ELEM_INSERT);

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DONT_UPDATE, &it);
    if (ret == ENGINE_SUCCESS) {
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        ret = do_zset_elem_arithmetic(info, member, nbytes, increment, create,
                                      delta, mc_double_to_u64key(initial), eflagp,
                                      &u64result);
        if (ret == ENGINE_SUCCESS) {
            *result = mc_u64key_to_double(u64result);
        }
        do_item_release(it);
    }
    UNLOCK_CACHE();

    PERSISTENCE_ACTION_END(ret);
    return ret;
}

ENGINE_ERROR_CODE zset_elem_get(const char *key, const uint32_t nkey,
                                const char *member, const uint32_t nbytes,
                                const bool delete, const bool drop_if_empty,
                                zset_elem_item **elem, uint32_t *flags, bool *dropped,
                                const void *cookie)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    if (delete) {
        PERSISTENCE_ACTION_BEGIN(cookie, (drop_if_empty ? UPD_ZSET_ELEM_DELETE_DROP
                                                        : UPD_ZSET_ELEM_DELETE));
    }

    *dropped = false;

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DO_UPDATE, &it);
    if (ret == ENGINE_SUCCESS) {
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        do {
            if ((info->mflags & COLL_META_FLAG_READABLE) == 0) {
                ret = ENGINE_UNREADABLE; break;
            }
            if (info->ccnt == 0) {
                ret = ENGINE_ELEM_ENOENT; break;
            }
            ret = do_zset_elem_get(info, member, nbytes, delete, elem);
            if (ret == ENGINE_SUCCESS) {
                if (info->ccnt == 0 && drop_if_empty) {
                    assert(delete == true);
                    assert(info->bplus.root == NULL && info->htree.root == NULL);
                    do_item_unlink(it, ITEM_UNLINK_NORMAL);
                    *dropped = true;
                }
                *flags = it->flags;
            }
        } while (0);
        do_item_release(it);
    }
    UNLOCK_CACHE();

    if (delete) {
        PERSISTENCE_ACTION_END(ret);
    }
    return ret;
}

ENGINE_ERROR_CODE zset_elem_position(const char *key, const uint32_t nkey,
                                     const char *member, const uint32_t nbytes,
                                     ENGINE_BTREE_ORDER order,
                                     int *position, double *score)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    uint64_t u64score;

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DO_UPDATE, &it);
    if (ret == ENGINE_SUCCESS) {
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        do {
            if ((info->mflags & COLL_META_FLAG_READABLE) == 0) {
                ret = ENGINE_UNREADABLE; break;
            }
            if (info->ccnt == 0) {
                ret = ENGINE_ELEM_ENOENT; break;
            }
            ret = do_zset_elem_position(info, member, nbytes, order, position, &u64score);
            if (ret == ENGINE_SUCCESS) {
                *score = mc_u64key_to_double(u64score);
            }
        } while (0);
        do_item_release(it);
    }
    UNLOCK_CACHE();
    return ret;
}

ENGINE_ERROR_CODE zset_elem_count(const char *key, const uint32_t nkey,
                                  const score_range *srange, const eflag_filter *efilter,
                                  uint32_t *elem_count, uint32_t *opcost)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    bkey_range bkrange;
    int bkrtype;
    do_zset_make_bkey_range(srange, &bkrange);
    bkrtype = do_zset_bkey_range_type(&bkrange);

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DO_UPDATE, &it);
    if (ret == ENGINE_SUCCESS) {
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        do {
            if ((info->mflags & COLL_META_FLAG_READABLE) == 0) {
                ret = ENGINE_UNREADABLE; break;
            }
            *elem_count = bplus_elem_count(&info->bplus, bkrtype, &bkrange, efilter, opcost);
        } while (0);
        do_item_release(it);
    }
    UNLOCK_CACHE();
    return ret;
}

ENGINE_ERROR_CODE zset_elem_get_by_score(const char *key, const uint32_t nkey,
                                         const score_range *srange, const eflag_filter *efilter,
                                         ENGINE_BTREE_ORDER order,
                                         const uint32_t offset, const uint32_t req_count,
                                         const bool delete, const bool drop_if_empty,
                                         struct elems_result *eresult,
                                         const void *cookie)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    bkey_range bkrange;
    int bkrtype;
    do_zset_make_bkey_range(srange, &bkrange);
    bkrtype = do_zset_bkey_range_type(&bkrange);
    if (delete) {
        PERSISTENCE_ACTION_BEGIN(cookie, (drop_if_empty ? UPD_ZSET_ELEM_DELETE_DROP
                                                        : UPD_ZSET_ELEM_DELETE));
    }

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DO_UPDATE, &it);
    if (ret == ENGINE_SUCCESS) {
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        do {
            if ((info->mflags & COLL_META_FLAG_READABLE) == 0) {
                ret = ENGINE_UNREADABLE; break;
            }
            if (info->ccnt == 0 || offset >= info->ccnt) {
                ret = ENGINE_ELEM_ENOENT; break;
            }
            if (req_count == 0 || info->ccnt < req_count) {
                eresult->elem_array = (eitem **)malloc(info->ccnt * sizeof(eitem*));
            } else {
                eresult->elem_array = (eitem **)malloc(req_count * sizeof(eitem*));
            }
            if (eresult->elem_array == NULL) {
                ret = ENGINE_ENOMEM; break;
            }
            eresult->elem_count = do_zset_elem_get_by_score(info, bkrtype, &bkrange, efilter, order,
                                                            offset, req_count, delete,
                                                            (zset_elem_item **)eresult->elem_array,
                                                            &eresult->opcost_or_eindex);
            if (eresult->elem_count > 0) {
                if (info->ccnt == 0 && drop_if_empty) {
                    assert(delete == true);
                    assert(info->bplus.root == NULL && info->htree.root == NULL);
                    do_item_unlink(it, ITEM_UNLINK_NORMAL);
                    eresult->dropped = true;
                } else {
                    eresult->dropped = false;
                }
                eresult->flags = it->flags;
            } else {
                ret = ENGINE_ELEM_ENOENT;
                free(eresult->elem_array);
                eresult->elem_array = NULL;
            }
        } while (0);
        do_item_release(it);
    }
    UNLOCK_CACHE();

    if (delete) {
        PERSISTENCE_ACTION_END(ret);
    }
    return ret;
}

ENGINE_ERROR_CODE zset_elem_get_by_position(const char *key, const uint32_t nkey,
                                            int from_posi, int to_posi,
                                            const bool delete, const bool drop_if_empty,
                                            struct elems_result *eresult,
                                            const void *cookie)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    if (delete) {
        PERSISTENCE_ACTION_BEGIN(cookie, (drop_if_empty ? UPD_ZSET_ELEM_DELETE_DROP
                                                        : UPD_ZSET_ELEM_DELETE));
    }

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DO_UPDATE, &it);
    if (ret == ENGINE_SUCCESS) {
        int      index;
        uint32_t count;
        bool     forward;
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        do {
            if ((info->mflags & COLL_META_FLAG_READABLE) == 0) {
                ret = ENGINE_UNREADABLE; break;
            }
            if (adjust_zset_position_range(info, &from_posi, &to_posi) != 0) {
                ret = ENGINE_ELEM_ENOENT; break;
            }
            index = from_posi;
            if (from_posi <= to_posi) {
                count = to_posi - from_posi + 1;
                forward = true;
            } else {
                count = from_posi - to_posi + 1;
                forward = false;
            }
            if ((eresult->elem_array = (eitem **)malloc(count * sizeof(eitem*))) == NULL) {
                ret = ENGINE_ENOMEM; break;
            }
            ret = do_zset_elem_get_by_position(info, index, count, forward, delete,
                                               (zset_elem_item **)eresult->elem_array,
                                               &eresult->elem_count);
            if (ret == ENGINE_SUCCESS) {
                if (info->ccnt == 0 && drop_if_empty) {
                    assert(delete == true);
                    assert(info->bplus.root == NULL && info->htree.root == NULL);
                    do_item_unlink(it, ITEM_UNLINK_NORMAL);
                    eresult->dropped = true;
                } else {
                    eresult->dropped = false;
                }
                eresult->flags = it->flags;
            } else {
                /* ret == ENGINE_ELEM_ENOENT */
                free(eresult->elem_array);
                eresult->elem_array = NULL;
            }
        } while (0);
        do_item_release(it);
    }
    UNLOCK_CACHE();

    if (delete) {
        PERSISTENCE_ACTION_END(ret);
    }
    return ret;
}

ENGINE_ERROR_CODE zset_elem_get_rand(const char *key, const uint32_t nkey,
                                     const uint32_t count,
                                     const bool delete, const bool drop_if_empty,
                                     struct elems_result *eresult,
                                     const void *cookie)
{
    hash_item *it;
    ENGINE_ERROR_CODE ret;
    if (delete) {
        PERSISTENCE_ACTION_BEGIN(cookie, (drop_if_empty ? UPD_ZSET_ELEM_DELETE_DROP
                                                        : UPD_ZSET_ELEM_DELETE));
    }

    LOCK_CACHE();
    ret = do_zset_item_find(key, nkey, DO_UPDATE, &it);
    if (ret == ENGINE_SUCCESS) {
        zset_meta_info *info = (zset_meta_info *)item_get_meta(it);
        do {
            if ((info->mflags & COLL_META_FLAG_READABLE) == 0) {
                ret = ENGINE_UNREADABLE; break;
            }
            if (info->ccnt == 0) {
                ret = ENGINE_ELEM_ENOENT; break;
            }
            if (count == 0 || info->ccnt < count) {
                eresult->elem_array = (eitem **)malloc(info->ccnt * sizeof(eitem*));
            } else {
                eresult->elem_array = (eitem **)malloc(count * sizeof(eitem*));
            }
            if (eresult->elem_array == NULL) {
                ret = ENGINE_ENOMEM; break;
            }
            eresult->elem_count = do_zset_elem_get_rand(info, count, delete,
                                                        (zset_elem_item **)eresult->elem_array);
            if (eresult->elem_count == 0) {
                free(eresult->elem_array);
                eresult->elem_array = NULL;
                ret = ENGINE_ENOMEM;
                break;
            }
            assert(eresult->elem_count > 0);
            if (info->ccnt == 0 && drop_if_empty) {
                assert(delete == true);
                assert(info->bplus.root == NULL && info->htree.root == NULL);
                do_item_unlink(it, ITEM_UNLINK_NORMAL);
                eresult->dropped = true;
            } else {
                eresult->dropped = false;
            }
            eresult->flags = it->flags;
        } while (0);
        do_item_release(it);
    }
    UNLOCK_CACHE();

    if (delete) {
        PERSISTENCE_ACTION_END(ret);
    }
    return ret;
}

uint32_t zset_elem_ntotal(zset_elem_item *elem)
{
    return do_zset_elem_ntotal(elem);
}

void zset_traverse_init(coll_meta_info *info, void *posi)
{
    bplus_traverse_init(&((zset_meta_info *)info)->bplus, posi);
}

uint32_t zset_traverse_next(void *posi, void **elem_array, uint32_t count)
{
    return bplus_traverse_next(posi, elem_array, count);
}

uint32_t zset_elem_delete_with_count(zset_meta_info *info, const uint32_t count)
{
    bplus_meta *bplus = &info->bplus;
    uint32_t delcnt = 0;
    size_t space_decreased = 0;

    // cache_lock is held by caller.
    if (bplus->root != NULL) {
        zset_delete_ctx delete_ctx = {info, ELEM_DELETE_COLL, true};
        if (count == 0 || count >= info->ccnt) { /* delete all */
            /* delete all elements in the hash tree at once */
            (void)htree_elem_delete_bulk(&info->htree, 0 /* all */, NULL, &space_decreased);
            delete_ctx.htree_delete = false;
        } /* else, hash tree delete is done in delete_post */
        delcnt = bplus_elem_delete_bulk(bplus, true, NULL, NULL, 0, count,
                                        &delete_ctx, NULL, &space_decreased);
        if (info->stotal > 0 && space_decreased > 0) { /* apply memory space */
            do_coll_space_decr((coll_meta_info *)info, ITEM_TYPE_ZSET, space_decreased);
        }
    }
    return delcnt;
}

/* Scan the whole zset with the cache lock acquired.
 * We only build the table of the current elements.
 */
void zset_elem_get_all(zset_meta_info *info, elems_result_t *eresult)
{
    assert(eresult->elem_arrsz >= info->ccnt && eresult->elem_count == 0);
    bplus_elem_posi posi;

    bplus_traverse_init(&info->bplus, &posi);
    eresult->elem_count = bplus_traverse_next(&posi, eresult->elem_array, info->ccnt);
    assert(eresult->elem_count == info->ccnt);
}

ENGINE_ERROR_CODE zset_coll_getattr(hash_item *it, item_attr *attrp,
                                    ENGINE_ITEM_ATTR *attr_ids, const uint32_t attr_cnt)
{
    zset_meta_info *info = (zset_meta_info *)item_get_meta(it);

    /* check attribute validation */
    for (int i = 0; i < attr_cnt; i++) {
        if (attr_ids[i] == ATTR_MAXBKEYRANGE || attr_ids[i] == ATTR_TRIMMED ||
            attr_ids[i] == ATTR_MINBKEY || attr_ids[i] == ATTR_MAXBKEY) {
            return ENGINE_EBADATTR;
        }
    }

    /* get collection attributes */
    attrp->count = info->ccnt;
    attrp->maxcount = (info->mcnt > 0) ? info->mcnt : (int32_t)config->max_zset_size;
    attrp->ovflaction = info->ovflact;
    attrp->readable = ((info->mflags & COLL_META_FLAG_READABLE) != 0) ? 1 : 0;
    return ENGINE_SUCCESS;
}

ENGINE_ERROR_CODE zset_coll_setattr(hash_item *it, item_attr *attrp,
                                    ENGINE_ITEM_ATTR *attr_ids, const uint32_t attr_cnt)
{
    zset_meta_info *info = (zset_meta_info *)item_get_meta(it);

    /* check the validity of given attributs */
    for (int i = 0; i < attr_cnt; i++) {
        if (attr_ids[i] == ATTR_MAXCOUNT) {
            attrp->maxcount = do_zset_real_maxcount(attrp->maxcount);
            if (attrp->maxcount > 0 && attrp->maxcount < info->ccnt) {
                return ENGINE_EBADVALUE;
            }
        } else if (attr_ids[i] == ATTR_OVFLACTION) {
            if (attrp->ovflaction != OVFL_ERROR) {
                return ENGINE_EBADVALUE;
            }
        } else if (attr_ids[i] == ATTR_READABLE) {
            if (attrp->readable != 1) {
                return ENGINE_EBADVALUE;
            }
        }
    }

    /* set the attributes */
    for (int i = 0; i < attr_cnt; i++) {
        if (attr_ids[i] == ATTR_MAXCOUNT) {
            info->mcnt = attrp->maxcount;
        } else if (attr_ids[i] == ATTR_OVFLACTION) {
            info->ovflact = attrp->ovflaction;
        } else if (attr_ids[i] == ATTR_READABLE) {
            info->mflags |= COLL_META_FLAG_READABLE;
        }
    }
    return ENGINE_SUCCESS;
}

ENGINE_ERROR_CODE zset_apply_item_link(void *engine, const char *key, const uint32_t nkey,
                                       const void *value, const uint32_t nbytes, item_attr *attrp)
{
    hash_item *old_it;
    hash_item *new_it;
    ENGINE_ERROR_CODE ret;

    logger->log(ITEM_APPLY_LOG_LEVEL, NULL, "zset_apply_item_link. key=%.*s nkey=%u\n",
                PRINT_NKEY(nkey), key, nkey);

    LOCK_CACHE();
    old_it = do_item_get(key, nkey, DONT_UPDATE);
    if (old_it) {
        /* Remove the old item first. */
        do_item_unlink(old_it, ITEM_UNLINK_NORMAL);
        do_item_release(old_it);
    }
    new_it = do_zset_item_alloc(key, nkey, value, nbytes, attrp);
    if (new_it) {
        /* Link the new item into the hash table */
        ret = do_item_link(new_it);
        do_item_release(new_it);
    } else {
        ret = ENGINE_ENOMEM;
    }
    UNLOCK_CACHE();

    if (ret == ENGINE_SUCCESS) {
        /* The caller wants to know if the old item has been replaced.
         * This code still indicates success.
         */
        if (old_it != NULL) ret = ENGINE_KEY_EEXISTS;
    } else {
        logger->log(EXTENSION_LOG_WARNING, NULL,
                    "zset_apply_item_link failed. key=%.*s nkey=%u code=%d\n",
                    PRINT_NKEY(nkey), key, nkey, ret);
    }
    return ret;
}

ENGINE_ERROR_CODE zset_apply_elem_insert(void *engine, hash_item *it,
                                         const char *score, const uint32_t neflag,
                                         const uint32_t nbytes)
{
    const char *key = item_get_key(it);
    zset_elem_item *elem;
    ENGINE_ERROR_CODE ret;

    logger->log(ITEM_APPLY_LOG_LEVEL, NULL, "zset_apply_elem_insert. key=%.*s nkey=%u\n",
                PRINT_NKEY(it->nkey), key, it->nkey);

    LOCK_CACHE();
    do {
        if (!item_is_valid(it)) {
            logger->log(EXTENSION_LOG_WARNING, NULL, "zset_apply_elem_insert failed."
                        " invalid item.\n");
            ret = ENGINE_KEY_ENOENT; break;
        }

        elem = do_zset_elem_alloc(neflag, nbytes);
        if (elem == NULL) {
            logger->log(EXTENSION_LOG_WARNING, NULL, "zset_apply_elem_insert failed."
                        " element alloc failed. neflag=%d nbytes=%d\n", neflag, nbytes);
            ret = ENGINE_ENOMEM; break;
        }
        memcpy(elem->data, score, sizeof(uint64_t) + neflag + nbytes);

        ret = do_zset_elem_insert(it, elem, true /* replace_if_exist */,
                                  UPDATE_COND_NONE, NULL);
        if (ret != ENGINE_SUCCESS) {
            do_zset_elem_free(elem);
            logger->log(EXTENSION_LOG_WARNING, NULL, "zset_apply_elem_insert failed."
                        " key=%.*s nkey=%u code=%d\n",
                        PRINT_NKEY(it->nkey), key, it->nkey, ret);
        }
    } while(0);

    if (ret != ENGINE_SUCCESS) { /* Remove inconsistent hash_item */
        do_item_unlink(it, ITEM_UNLINK_NORMAL);
    }
    UNLOCK_CACHE();

    return ret;
}

ENGINE_ERROR_CODE zset_apply_elem_delete(void *engine, hash_item *it,
                                         const char *member, const uint32_t nbytes,
                                         const bool drop_if_empty)
{
    const char *key = item_get_key(it);
    zset_meta_info *info;
    ENGINE_ERROR_CODE ret = ENGINE_SUCCESS;

    logger->log(ITEM_APPLY_LOG_LEVEL, NULL,
                "zset_apply_elem_delete. key=%.*s nkey=%u member=%.*s nbytes=%u\n",
                PRINT_NKEY(it->nkey), key, it->nkey, nbytes, member, nbytes);

    LOCK_CACHE();
    do {
        if (!item_is_valid(it)) {
            logger->log(EXTENSION_LOG_WARNING, NULL, "zset_apply_elem_delete failed."
                        " invalid item.\n");
            ret = ENGINE_KEY_ENOENT; break;
        }

        info = (zset_meta_info *)item_get_meta(it);
        if (info->ccnt == 0) {
            logger->log(EXTENSION_LOG_INFO, NULL, "zset_apply_elem_delete failed."
                        " no element.\n");
            ret = ENGINE_ELEM_ENOENT; break;
        }

        ret = do_zset_elem_delete(info, member, nbytes);
        if (ret == ENGINE_ELEM_ENOENT) {
            logger->log(EXTENSION_LOG_INFO, NULL, "zset_apply_elem_delete failed."
                        " no element deleted. key=%.*s nkey=%u member=%.*s nbytes=%u\n",
                        PRINT_NKEY(it->nkey), key, it->nkey, nbytes, member, nbytes);
            break;
        }
    } while(0);

    if (ret == ENGINE_SUCCESS || ret == ENGINE_ELEM_ENOENT) {
        if (drop_if_empty && info->ccnt == 0) {
            do_item_unlink(it, ITEM_UNLINK_NORMAL);
        }
    } else {
        /* Remove inconsistent hash_item */
        do_item_unlink(it, ITEM_UNLINK_NORMAL);
    }
    UNLOCK_CACHE();

    return ret;
}

/*
 * External Functions
 */
ENGINE_ERROR_CODE item_zset_coll_init(void *engine_ptr)
{
    /* initialize global variables */
    engine = engine_ptr;
    config = &engine->config;
    logger = engine->server.log->get_logger();

    logger->log(EXTENSION_LOG_INFO, NULL, "ITEM zset module initialized.\n");
    return ENGINE_SUCCESS;
}

void item_zset_coll_final(void *engine_ptr)
{
    logger->log(EXTENSION_LOG_INFO, NULL, "ITEM zset module destroyed.\n");
}
