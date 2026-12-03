/*
 * This file is part of Betaflight.
 *
 * Betaflight is free software. You can redistribute this software
 * and/or modify this software under the terms of the GNU General
 * Public License as published by the Free Software Foundation,
 * either version 3 of the License, or (at your option) any later
 * version.
 *
 * Betaflight is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.
 *
 * See the GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public
 * License along with this software.
 *
 * If not, see <http://www.gnu.org/licenses/>.
 */

#include "platform.h"
#include <stdio.h>
#include <stdlib.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>
#include <errno.h>
#include <dirent.h>
#include <unistd.h>
#include <fcntl.h>
#include <pthread.h>
#include <sys/uio.h>
#include <sys/types.h>
#include <common/maths.h>

#define LOGFILE_PREFIX "LOG"
#define LOGFILE_SUFFIX "BFL"
#define NAME_BUFFER_LENGTH 13   /* LOG00001.BFL = 12 chars + NUL */

/* --- Tuning --- */
#define NUM_BUFFERS  4
#define BUFFER_SIZE  (64 * 1024)

/* Number of iovecs we can hand to writev() in one shot.
 * Must be <= IOV_MAX (usually 1024) and <= NUM_BUFFERS. */
#define WRITEV_MAX   NUM_BUFFERS

typedef struct {
    uint8_t  data[BUFFER_SIZE];
    uint32_t length;
    off_t    offset;
} WriteBuffer;

/* ============================================================
 * Shared state
 *
 * Buffers form an implicit FIFO ring:
 *
 *   [ writeTail, writeHead )   -> full buffers queued for writer
 *   writeHead                  -> current buffer being filled by producer
 *   everything else            -> free (reused after writer advances tail)
 *
 * Invariants (always under mtx):
 *   queueCount = (writeHead - writeTail + NUM_BUFFERS) % NUM_BUFFERS
 *   queueCount <= NUM_BUFFERS - 1
 * ============================================================ */

static WriteBuffer buffers[NUM_BUFFERS];

static int  writeHead  = 0;   /* producer: index of current buffer     */
static int  writeTail  = 0;   /* writer:   index of next buffer to write */
static int  queueCount = 0;   /* number of full buffers in [tail, head) */

/* Two condvars for targeted wakeups (signal instead of broadcast). */
static pthread_mutex_t mtx        = PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t  spaceCond  = PTHREAD_COND_INITIALIZER; /* producer waits here when queue full */
static pthread_cond_t  dataCond   = PTHREAD_COND_INITIALIZER; /* writer waits here when queue empty  */

/* Persistent writer thread — created once in open(), lives forever. */
static pthread_t writerThread;
static bool      writerRunning = false;
static bool      writerStop    = false;   /* set in close(), wakes writer to exit */

/* File state */
static int     logFd           = -1;
static off_t   nextFileOffset  = 0;
static int32_t largestLogFileNumber = 0;

/*
 * Write the first @count iovecs (captured from the ring) to @fd at @offset.
 * Handles short writes and EINTR by advancing through the iovec array.
 *
 * Returns:
 *   >= 0  — total bytes written (may be < total requested on fatal error)
 *   -1    — first pwritev() failed with an unrecoverable error
 *
 * On ENOSPC / EDQUOT we still return the partial byte count so the caller
 * can decide to mark the log as truncated — but we don't retry those, since
 * retrying without freeing space just loops forever.
 */
static ssize_t writeAllAt(int fd, struct iovec *iov, int count, off_t offset)
{
    ssize_t total = 0;

    while (count > 0) {
        ssize_t n = pwritev(fd, iov, count, offset + total);

        if (n < 0) {
            if (errno == EINTR) {
                continue;                   /* retry transparently */
            }
            /* ENOSPC, EDQUOT, EIO, EBADF — no point retrying in a loop. */
            return total > 0 ? total : -1;
        }
        if (n == 0) {
            /* Should not happen for regular files, but avoid infinite loop. */
            break;
        }

        total += n;

        /* Advance through iovecs by n bytes. */
        while (count > 0 && (size_t)n >= iov->iov_len) {
            n -= (ssize_t)iov->iov_len;
            iov++;
            count--;
        }
        if (count > 0 && n > 0) {
            iov->iov_base = (uint8_t *)iov->iov_base + n;
            iov->iov_len -= (size_t)n;
        }
    }

    return total;
}

/* ============================================================
 * Writer thread
 *
 * Loop:
 *   1. Wait until queueCount > 0 (or writerStop).
 *   2. Grab up to WRITEV_MAX contiguous-in-ring buffers.
 *   3. writev() them all in one syscall — batched I/O.
 *   4. Advance writeTail by however many buffers we wrote.
 *   5. Signal spaceCond so producer can refill.
 *
 * The producer's fast path never touches this thread; the writer
 * only wakes when a buffer becomes ready (every ~64 KB of log).
 * ============================================================ */

static void *writerMain(void *arg)
{
    (void)arg;

    for (;;) {
        /* --- Step 1: wait for work --- */
        pthread_mutex_lock(&mtx);
        while (queueCount == 0 && !writerStop) {
            pthread_cond_wait(&dataCond, &mtx);
        }
        if (queueCount == 0 && writerStop) {
            pthread_mutex_unlock(&mtx);
            break;                        /* clean shutdown */
        }

        /* --- Step 2: snapshot up to WRITEV_MAX buffers --- */
        struct iovec iov[WRITEV_MAX];
        int n = 0;
        int idx = writeTail;
        off_t baseOffset = buffers[idx].offset;

        while (n < queueCount && n < WRITEV_MAX) {
            iov[n].iov_base = buffers[idx].data;
            iov[n].iov_len  = buffers[idx].length;
            n++;
            idx = (idx + 1) % NUM_BUFFERS;
        }
        int written = n;                  /* remember how many to release */
        int fd = logFd;                   /* capture — may change under us? */
        pthread_mutex_unlock(&mtx);

        /* --- Step 3: one syscall for up to N*64 KB --- */
        if (fd >= 0) {
            ssize_t wrote = writeAllAt(fd, iov, n, baseOffset);

            /* Track actual bytes written — useful for diagnostics.
             * We still release ALL written buffers from the ring; if the
             * write was short, the missing tail is lost (log truncated). */
            if (wrote < 0) {
                /* First pwritev() failed entirely — nothing written for
                 * this batch. Log a warning and drop the batch to avoid
                 * the writer getting stuck. */
                /* fprintf(stderr, "blackbox: pwritev failed: %s\n", strerror(errno)); */
            } else {
                /* Optional: accumulate stats, detect truncation. */
                /* totalBytesWritten += (size_t)wrote; */
            }
        }

        /* --- Step 4: release written buffers --- */
        pthread_mutex_lock(&mtx);
        writeTail = (writeTail + written) % NUM_BUFFERS;
        queueCount -= written;
        pthread_cond_signal(&spaceCond);  /* wake producer if it was waiting */
        pthread_mutex_unlock(&mtx);
    }
    return NULL;
}

/* ============================================================
 * Producer-side helpers
 * ============================================================ */

/*
 * Hand the current buffer to the writer, then advance to the next one.
 * Blocks ONLY when all NUM_BUFFERS-1 slots are queued and writer hasn't
 * drained any yet — a rare, transient case (writer finishes 64 KB in
 * microseconds while producer fills the next 64 KB in ~seconds).
 */
static void flushCurrentBuffer(void)
{
    if (logFd < 0 || buffers[writeHead].length == 0) return;

    pthread_mutex_lock(&mtx);
    while (queueCount >= NUM_BUFFERS - 1) {
        pthread_cond_wait(&spaceCond, &mtx);
    }
    WriteBuffer *b = &buffers[writeHead];
    b->offset = nextFileOffset;
    nextFileOffset += b->length;

    writeHead = (writeHead + 1) % NUM_BUFFERS;
    queueCount++;

    pthread_cond_signal(&dataCond);   /* wake writer */
    pthread_mutex_unlock(&mtx);

    /* Safe outside lock: new writeHead only this thread reads/writes. */
    buffers[writeHead].length = 0;
}

/*
 * Wait for writer to finish ALL queued buffers.
 * Used by EndLog() before close(fd).
 */
static void drainAll(void)
{
    flushCurrentBuffer();
    pthread_mutex_lock(&mtx);
    while (queueCount > 0) {
        pthread_cond_wait(&spaceCond, &mtx);
    }
    pthread_mutex_unlock(&mtx);
}

/* ============================================================
 * Public API
 * ============================================================ */

bool blackboxVirtualOpen(void)
{
    /* --- scan directory for highest existing log number --- */
    DIR *dir = opendir(".");
    if (!dir) return false;

    struct dirent *entry;
    while ((entry = readdir(dir)) != NULL) {
        if (strlen(entry->d_name) == NAME_BUFFER_LENGTH - 1
            && strncmp(entry->d_name, LOGFILE_PREFIX, strlen(LOGFILE_PREFIX)) == 0
            && strncmp(entry->d_name + 9, LOGFILE_SUFFIX, strlen(LOGFILE_SUFFIX)) == 0) {
            char seq[6];
            memcpy(seq, entry->d_name + 3, 5);
            seq[5] = '\0';
            largestLogFileNumber = MAX((int32_t)atoi(seq), largestLogFileNumber);
        }
    }
    closedir(dir);

    /* --- start persistent writer thread (one per process lifetime) --- */
    if (!writerRunning) {
        writerStop = false;
        if (pthread_create(&writerThread, NULL, writerMain, NULL) != 0) {
            return false;
        }
        writerRunning = true;
    }
    return true;
}

void blackboxVirtualPutChar(uint8_t value)
{
    /* Fast path: single conditional + array store, no function calls. */
    if (logFd < 0) return;
    WriteBuffer *b = &buffers[writeHead];
    if (b->length >= BUFFER_SIZE) {
        flushCurrentBuffer();
        b = &buffers[writeHead];
    }
    b->data[b->length++] = value;
}

void blackboxVirtualWrite(const uint8_t *buf, uint32_t len)
{
    if (logFd < 0) return;

    while (len > 0) {
        WriteBuffer *b = &buffers[writeHead];
        uint32_t space = BUFFER_SIZE - b->length;
        if (space == 0) {
            flushCurrentBuffer();
            continue;
        }
        uint32_t n = len < space ? len : space;
        memcpy(b->data + b->length, buf, n);
        b->length += n;
        buf += n;
        len -= n;
    }
}

bool blackboxVirtualFlush(void)
{
    if (logFd < 0) return false;
    flushCurrentBuffer();
    return true;
}

bool blackboxVirtualBeginLog(void)
{
    if (logFd >= 0) return false;

    /* Build next filename: LOG00001.BFL .. LOG99999.BFL, wraps at 100000. */
    char filename[NAME_BUFFER_LENGTH];
    snprintf(filename, NAME_BUFFER_LENGTH, "%s%05u.%s",
             LOGFILE_PREFIX,
             (largestLogFileNumber + 1) % 100000,
             LOGFILE_SUFFIX);

    /* O_CLOEXEC: never leak this fd into child processes.
     * O_WRONLY|O_CREAT|O_TRUNC matches the original fopen("w"). */
    logFd = open(filename, O_WRONLY | O_CREAT | O_TRUNC | O_CLOEXEC, 0666);
    if (logFd < 0) return false;

    /* Hint kernel: we access this file sequentially — improves readahead
     * and lets writeback merge adjacent pages more eagerly. Linux-only,
     * but defined as no-op on other platforms. */
#ifdef POSIX_FADV_SEQUENTIAL
    posix_fadvise(logFd, 0, 0, POSIX_FADV_SEQUENTIAL);
#endif

    largestLogFileNumber++;
    nextFileOffset = 0;

    /* Reset ring under lock so writer sees a consistent state. */
    pthread_mutex_lock(&mtx);
    writeHead  = 0;
    writeTail  = 0;
    queueCount = 0;
    for (int i = 0; i < NUM_BUFFERS; i++) {
        buffers[i].length = 0;
        buffers[i].offset = 0;
    }
    pthread_mutex_unlock(&mtx);

    return true;
}

bool blackboxVirtualEndLog(void)
{
    if (logFd < 0) return true;

    /* 1. Push last partial buffer and wait for writer to finish all. */
    drainAll();

    /* 2. Close fd — after this, writer's pwritev() on old fd is a no-op
     *    (fd captured under lock, but it's gone after close; writer will
     *    see fd == -1 if it wakes again before next BeginLog). */
    int fd = logFd;
    logFd = -1;
    close(fd);

    return true;
}

void blackboxVirtualClose(void)
{
    blackboxVirtualEndLog();

    /* Stop and join persistent writer thread. */
    if (writerRunning) {
        pthread_mutex_lock(&mtx);
        writerStop = true;
        pthread_cond_signal(&dataCond);
        pthread_mutex_unlock(&mtx);
        pthread_join(writerThread, NULL);
        writerRunning = false;
    }
}

int32_t blackboxVirtualLogFileNumber(void)
{
    return largestLogFileNumber;
}
