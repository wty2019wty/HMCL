// SPDX-FileCopyrightText: Copyright (C) 2026 The HMCL Authors
// SPDX-License-Identifier: GPL-3.0-or-later WITH AdditionRef-HMCL
package org.jackhuang.hmcl.task;

import org.glavo.url.WebURL;
import org.jackhuang.hmcl.task.SegmentPlanner.Assignment;
import org.jackhuang.hmcl.task.SegmentPlanner.Claim;
import org.jackhuang.hmcl.util.MathUtils;
import org.jackhuang.hmcl.util.StringUtils;
import org.jackhuang.hmcl.util.io.IOUtils;
import org.jackhuang.hmcl.util.io.NetworkUtils;
import org.jackhuang.hmcl.util.io.ResponseCodeException;
import org.jetbrains.annotations.NotNullByDefault;
import org.jetbrains.annotations.Nullable;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.HttpURLConnection;
import java.net.SocketTimeoutException;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.jackhuang.hmcl.util.logging.Logger.LOG;

/// 一次下载、多个连接：借鉴 misterdownloadmanager 的引擎（engine）。
///
/// <p>[SegmentPlanner] 集中所有“聪明”的决策；这个类是搬运工：每个连接写之前
/// 向规划器 claim 字节、写完 commit；拆分从 claimed 位置起算，所以拆分永远
/// 不会切进正在写的字节 —— 并发正确性不是靠锁出来的，是靠协议设计的。
///
/// <p>把磁盘延迟藏到网络后面的三招：位置写入（[FileChannel.write] 到指定位置）、
/// 预先定长的文件（NTFS 上 truncate 出来的洞不占磁盘，即稀疏文件）、内存缓冲
/// 预算（[HOLD_BUDGET]）—— 都是为了让 socket 永远有数据可读。磁盘取一个连接
/// 的写入时，它 meanwhile 收到的字节在内存里等着，超了预算才为磁盘站着不动
/// （[SegmentPlanner.diskWait] 使那段等待不算它的静默）。
///
/// <p>探测服务器能力而不是假设：Range 支持、文件是否变化（If-Range）都从响应
/// 里学。卡死判定用“相对静默”：拿连接自己历史最长停顿做基准（longestGap × 4，
/// 见 [SegmentPlanner]），而不是固定超时 —— 慢而稳的连接不会被误杀。
///
/// <p>连接复用：一个下载一个连接池 —— [HttpURLConnection] 的 keep-alive 缓存
/// 在段之间复用 socket 和 TLS 会话（见静态初始化块里的 [HttpURLConnection] 配置）。
@NotNullByDefault
final class SegmentedDownloader {

    /// 每个连接在 claim 并写入它们之前攒在内存里的批大小。每批是恰好这个容量的
    /// 一个缓冲区，填满且从不增长：一个连接在内存里持有的是它的批。
    static final int BATCH = 256 * 1024;
    /// 一个连接的一次写入最多携带这么多（[SegmentWriter.send]）：在内存里等过的
    /// 字节按这么小的步长交给定速度的磁盘，使等待保持短而均匀。
    static final long WRITE_MAX = 4 << 20;
    /// 收到的字节至少这么频繁地写盘，慢连接也显示进度、一次停顿保住的字节不丢。
    static final long FLUSH_NANOS = 1_000_000_000L;
    /// 下载的各个连接在磁盘取它们的写入时可在内存里持有的总量（[HOLD_BUDGET]）：
    /// 每个连接正在写的那次和正在填充的下一次，网络和磁盘都继续。
    static final long HOLD_BUDGET = 32 << 20;
    /// 一个下载最多 offered 的连接数（IDM 的上限也是 8）。
    static final int MAX_CONNECTIONS = 8;
    /// 一个下载按每这个字节数一个连接起步（至多 [MAX_CONNECTIONS]）。
    static final long INITIAL_PIECE = 64 * 1024;
    /// 拆分可以留下的最小一半（IDM 把片拆到 ≤ 12.6 KB）。
    static final long MIN_SPLIT = 12 * 1024;
    /// 值得分段的最小文件：少于两个连接的初始份数时，单连接流式下载即可。
    static final long MIN_SIZE = 2 * INITIAL_PIECE;
    /// 空闲连接没有活可接时等多久再找一次：别人还在跑时，其中一个可能停摆
    /// 或失败而留下活。
    static final long IDLE_LOOK_MILLIS = 200;
    /// 读缓冲。
    static final int READ_BUFFER = 64 * 1024;
    /// 连接从它的 socket 上抬头的频率（读超时）：静默由此被注意到。
    static final int READ_TIMEOUT_MILLIS = 2000;
    /// 一条连接静默这个时长（且远长于它惯常的停顿）而其它连接仍在接收时停摆。
    static final long STALL_AFTER_NANOS = 2_000_000_000L;
    /// 一条连接等待首字节多久后，空闲连接才接管它的段（约两次首字节时间）。
    static final long PREEMPT_AFTER_NANOS = 250_000_000L;
    /// 重试的间隔：第一次立即（如 IDM）；之后这个延迟翻倍，封顶 30 秒。
    static final long RETRY_DELAY_MILLIS = 1000;

    /// 服务器对 Range 的答案显示出的能力。
    static final int RANGES_UNKNOWN = 0;
    static final int RANGES_YES = 1;
    static final int RANGES_NO = 2;

    /// 匹配 206 响应的 `bytes start-end/total`。
    private static final Pattern CONTENT_RANGE_PATTERN = Pattern.compile("bytes ([0-9]+)-([0-9]+)/([0-9]+)");

    /// 调试开关：环境变量或系统属性。
    private static final boolean DEBUG = System.getProperty("hmcl.segment.debug") != null
            || System.getenv("HMCL_SEGMENT_DEBUG") != null;

    /// 返回 `size` 字节的文件起步用多少条连接。
    static int connectionsFor(long size) {
        return (int) MathUtils.clamp(size / INITIAL_PIECE, 1, MAX_CONNECTIONS);
    }

    /// 服务器无视 Range：整份文件只能由从 0 开始流的那条连接携带。
    private static final class NoRangesException extends IOException {
    }

    private final TaskExecutionContext execution;
    private final TaskProgress progress;
    /// 多个 worker 线程共享 [progress]，串行化它的更新。
    private final Object progressLock = new Object();
    private final SegmentPlanner planner;
    private final FileChannel channel;
    private final long size;
    private final WebURL url;
    /// 探测响应里的校验器（强 ETag 或 Last-Modified）：If-Range 告诉服务器文件变了就发整份。
    private final @Nullable String ifRange;
    private final int connectTimeoutMillis;
    private final int maxRetries;
    private final int connections;
    /// 已提交（写到磁盘）的字节，失败预算用。
    private final AtomicLong received = new AtomicLong();
    /// 从响应里学出的 Range 能力。
    private final AtomicInteger ranges = new AtomicInteger(RANGES_UNKNOWN);
    /// 写盘任务与 worker 共用的 I/O 执行器。
    private final ExecutorService writers = Schedulers.io();

    /// 创建一个分段下载器。
    ///
    /// @param execution            任务执行上下文（取消与进度）
    /// @param progress             任务线程上取得的进度报告器，由 worker 共享
    /// @param planner              规划器（已 [SegmentPlanner.spread] 过）
    /// @param channel              目标文件的通道（已预先定长）
    /// @param size                 文件总字节数
    /// @param url                  重定向后的最终地址
    /// @param ifRange              If-Range 头的值，或 null
    /// @param connectTimeoutMillis 连接超时
    /// @param maxRetries           每条连接连续失败后放弃的次数
    /// @param connections          并发连接数
    SegmentedDownloader(TaskExecutionContext execution, TaskProgress progress, SegmentPlanner planner,
                        FileChannel channel, long size, WebURL url, @Nullable String ifRange,
                        int connectTimeoutMillis, int maxRetries, int connections) {
        this.execution = execution;
        this.progress = progress;
        this.planner = planner;
        this.channel = channel;
        this.size = size;
        this.url = url;
        this.ifRange = ifRange;
        this.connectTimeoutMillis = connectTimeoutMillis;
        this.maxRetries = maxRetries;
        this.connections = connections;
    }

    /// 跑完整个分段下载：`connections` 条连接并发收字节，直到全部完成或第一个
    /// 致命失败。
    ///
    /// @param probeBody 探测连接的响应流（从 0 开始的整份文件），或 null
    /// @throws Exception 第一个失败，或取消
    void run(@Nullable InputStream probeBody) throws Exception {
        List<Future<?>> futures = new ArrayList<>(connections);
        for (int id = 0; id < connections; id++) {
            final int workerId = id;
            @Nullable InputStream body = id == 0 ? probeBody : null;
            futures.add(writers.submit(() -> {
                workerLoop(workerId, body);
                return null;
            }));
        }

        @Nullable Exception failure = null;
        for (Future<?> future : futures) {
            try {
                future.get();
            } catch (InterruptedException e) {
                throw e;
            } catch (ExecutionException e) {
                if (failure == null)
                    failure = unwrap(e);
            }
        }

        if (failure != null)
            throw failure;
        if (!planner.isComplete())
            throw new IOException("Segmented download incomplete: " + planner.downloaded() + "/" + size);
    }

    /// 解包 worker 的失败。
    private static Exception unwrap(ExecutionException e) throws Exception {
        @Nullable Throwable cause = e.getCause();
        if (cause instanceof Exception exception)
            return exception;
        if (cause instanceof Error error)
            throw error;
        return new IOException(cause);
    }

    /// 连接 `id` 的主循环：向规划器要活、收字节、写盘、失败重试。
    /// 移植自 MDM 的 worker。
    private void workerLoop(int id, @Nullable InputStream probeBody) throws Exception {
        @Nullable Long after = null;
        @Nullable InputStream body = probeBody;
        int failures = 0;
        long receivedAtLastFailure = received.get();
        try {
            while (true) {
                if (execution.isCancelled())
                    throw new InterruptedException();

                // 全部完成：任何连接都可以收工（早于下面的 ranges 检查，
                // 否则携带整份文件的探测连接完成后会被误判为无 Range 可用）。
                if (planner.isComplete())
                    return;

                // 服务器无视 Range：只有携带 0 号字节的连接能带数据。
                if (body == null && ranges.get() == RANGES_NO) {
                    planner.release(id);
                    if (planner.holds(0))
                        return; // 退休：0 号连接在携带整份文件
                    throw new NoRangesException();
                }

                Assignment assignment = planner.assign(id, after);
                if (assignment == null) {
                    if (planner.isComplete())
                        return;
                    assignment = planner.takeStalled(id);
                    if (assignment == null) {
                        // 别人还在干活：留在这里随时接手停摆或失败的那条，
                        // 而不是把结尾丢给它 alone。
                        Thread.sleep(IDLE_LOOK_MILLIS);
                        continue;
                    }
                }
                after = null;

                @Nullable Long end;
                if (DEBUG)
                    System.out.printf("ASSIGN id=%d from=%d to=%d written=%d%n", id, assignment.from(), assignment.to(), assignment.written());
                try {
                    end = receiveSegment(id, assignment, body);
                } catch (NoRangesException e) {
                    planner.release(id);
                    if (planner.makeSingle(0) || planner.holds(0))
                        return; // 退休：0 号连接能把文件拿回去
                    throw e;
                } catch (IOException | RuntimeException e) {
                    planner.release(id);
                    if (execution.isCancelled())
                        throw new InterruptedException();
                    // 有进展就算重试过：失败预算按进展重置。
                    if (received.get() > receivedAtLastFailure) {
                        failures = 0;
                    }
                    receivedAtLastFailure = Math.max(receivedAtLastFailure, received.get());
                    failures++;
                    if (failures > maxRetries) {
                        if (planner.activeWorkers() > 0)
                            return; // 退休，别人接着干
                        throw e;
                    }
                    LOG.warning("Failed to download a segment of " + url + ", repeat times: " + failures, e);
                    long delay = retryWaitMillis(failures);
                    if (delay > 0)
                        Thread.sleep(delay);
                    continue;
                } finally {
                    IOUtils.closeQuietly(body);
                    body = null;
                }

                if (end != null) {
                    failures = 0;
                    after = end;
                } else {
                    // 被夺走或停摆：这段归别人了，重新要活。
                    planner.release(id);
                }
            }
        } finally {
            IOUtils.closeQuietly(body);
        }
    }

    /// 第 `failures` 次失败后等多久再试（毫秒）：第一次立即（如 IDM，实测
    /// ~12 ms 内重连），之后 [RETRY_DELAY_MILLIS] 翻倍，封顶 30 秒。
    private static long retryWaitMillis(int failures) {
        if (failures <= 1)
            return 0;
        long delay = RETRY_DELAY_MILLIS * (1L << Math.min(failures - 2, 5));
        return Math.min(delay, 30_000L);
    }

    /// 收一个段：探测流（worker 0 且从 0 开始的赋值），或一个 Range 请求。
    /// 返回段完成时的 end；null 表示段被夺走或连接停摆（调用方 release 后
    /// 重新要活）。服务器无视 Range 时抛 [NoRangesException]。
    private @Nullable Long receiveSegment(int id, Assignment assignment, @Nullable InputStream probeBody)
            throws IOException, InterruptedException {
        long from = assignment.from();
        long to = assignment.to();

        @Nullable InputStream in = null;
        @Nullable HttpURLConnection conn = null;
        boolean consumed = false;
        if (probeBody != null && id == 0 && from == 0) {
            // 探测连接的普通 GET 从 0 开始流：直接用它的流。
            in = probeBody;
        } else {
            conn = openConnection(from, to);
            int code = conn.getResponseCode();
            if (code == HttpURLConnection.HTTP_OK) {
                // 服务器无视 Range：只有从 0 开始的流能带数据。
                ranges.set(RANGES_NO);
                if (from != 0) {
                    closeConnection(conn);
                    throw new NoRangesException();
                }
                in = conn.getInputStream();
            } else if (code == HttpURLConnection.HTTP_PARTIAL) {
                ranges.set(RANGES_YES);
                checkContentRange(conn, from, to);
                @Nullable String encoding = conn.getContentEncoding();
                if (encoding != null && !encoding.isEmpty() && !"identity".equalsIgnoreCase(encoding)) {
                    // 压缩的 range 无法按位置写：把文件交还给 0 号连接。
                    closeConnection(conn);
                    throw new NoRangesException();
                }
                in = conn.getInputStream();
            } else if (code == 416) {
                // 段已经空了（别人写完了）：重新要活。
                closeConnection(conn);
                return null;
            } else {
                closeConnection(conn);
                throw new ResponseCodeException(url, code);
            }
        }

        SegmentWriter writer = new SegmentWriter(id, from);
        byte[] buffer = new byte[READ_BUFFER];
        try {
            while (true) {
                if (execution.isCancelled()) {
                    writer.finish();
                    throw new InterruptedException();
                }

                int len;
                try {
                    len = in.read(buffer);
                } catch (SocketTimeoutException e) {
                    // 相对静默检查：等磁盘的时间不算静默（diskWait 已排除）。
                    if (writer.pending() > 0) {
                        @Nullable Long end = writer.step();
                        if (end != null)
                            return end;
                    }
                    if (planner.stalled(id)) {
                        // 这条连接太慢了：重连（不是失败）。
                        return writer.finish();
                    }
                    continue;
                }

                if (len < 0) {
                    consumed = true;
                    // 流结束：段没写完就重试。
                    @Nullable Long end = writer.finish();
                    if (end != null)
                        return end;
                    throw new IOException("Connection closed before the segment was complete");
                }

                long want = len;
                long at = writer.next();
                Claim claim = planner.claim(id, at, want);
                if (DEBUG)
                    System.out.printf("CLAIM id=%d at=%d want=%d %s%n", id, at, want, claim);
                if (claim instanceof Claim.Lost) {
                    // 段被别的连接夺走了。
                    writer.finish();
                    return null;
                }
                long n = ((Claim.Granted) claim).count();

                // Range 能力未知时，携带 0 号字节的连接一路读到文件尾，逐个
                // 吞并还没人认领的拆分段（服务器可能无视它们的 Range 请求）。
                boolean keepReading = id == 0 && ranges.get() != RANGES_YES;
                while (keepReading && n < want && planner.absorbNext(id)) {
                    Claim more = planner.claim(id, at + n, want - n);
                    if (DEBUG)
                        System.out.printf("ABSORB id=%d at=%d more=%s%n", id, at + n, more);
                    if (more instanceof Claim.Granted granted)
                        n += granted.count();
                    else
                        break;
                }
                @Nullable Long room = planner.room(id, at + n);
                boolean full = room != null && room == 0 && !(keepReading && planner.absorbNext(id));

                writer.push(buffer, 0, (int) n);

                if (full) {
                    // 到了段边界：持有的全部写盘，段完成。
                    @Nullable Long end = writer.finish();
                    if (end != null)
                        return end;
                    continue;
                }

                @Nullable Long end = writer.step();
                if (end != null)
                    return end;
            }
        } finally {
            IOUtils.closeQuietly(in);
            if (conn != null && !consumed)
                closeConnection(conn);
            // consumed 时流已读完：连接回到 keep-alive 缓存，段之间复用 socket
            // 和 TLS 会话。
        }
    }

    /// 打开一个 Range 连接，跟随重定向：复用探测请求的头（User-Agent 等），
    /// 外加 Range 与 If-Range。
    private HttpURLConnection openConnection(long from, long to) throws IOException {
        WebURL current = url;
        for (int redirects = 0; ; ) {
            HttpURLConnection conn = NetworkUtils.createHttpConnection(current);
            conn.setConnectTimeout(connectTimeoutMillis);
            conn.setReadTimeout(READ_TIMEOUT_MILLIS);
            // Range 的位置指文件本身的字节：不让服务器压缩这个 range。
            conn.setRequestProperty("accept-encoding", "identity");
            if (ifRange != null)
                conn.setRequestProperty("if-range", ifRange);
            conn.setRequestProperty("range", "bytes=" + from + "-" + (to - 1));
            int code = conn.getResponseCode();
            if (code >= 300 && code <= 308 && code != 306 && code != 304) {
                if (redirects >= 20) {
                    conn.disconnect();
                    throw new IOException("Too much redirects");
                }
                @Nullable String location = conn.getHeaderField("Location");
                if (StringUtils.isBlank(location)) {
                    conn.disconnect();
                    throw new IOException("Redirected to an empty location");
                }
                WebURL target = current.resolve(location);
                if (!NetworkUtils.isHttpUri(target)) {
                    conn.disconnect();
                    throw new IOException("Redirected to non-HTTP URL: " + target);
                }
                conn.disconnect();
                current = target;
                redirects++;
                continue;
            }
            return conn;
        }
    }

    /// 校验 206 响应恰好是请求的那段、且是同一个文件。
    private void checkContentRange(HttpURLConnection conn, long from, long to) throws IOException {
        @Nullable String contentRange = conn.getHeaderField("Content-Range");
        if (contentRange == null)
            throw new IOException("Missing Content-Range for " + url);
        Matcher matcher = CONTENT_RANGE_PATTERN.matcher(contentRange);
        if (!matcher.matches())
            throw new IOException("Invalid Content-Range: " + contentRange);
        try {
            long start = Long.parseLong(matcher.group(1));
            long end = Long.parseLong(matcher.group(2));
            long total = Long.parseLong(matcher.group(3));
            if (start != from || total != size || end < start || end - start + 1 != to - from)
                throw new IOException("Unexpected range: " + contentRange + " for " + url);
        } catch (NumberFormatException e) {
            throw new IOException("Invalid Content-Range: " + contentRange, e);
        }
    }

    /// 关闭一份不会被消费完的响应体的连接。
    private static void closeConnection(HttpURLConnection conn) {
        IOUtils.closeQuietly(conn.getErrorStream());
        conn.disconnect();
    }

    /// 一个连接已收到、在去磁盘途中的字节（移植自 MDM 的 Writer）：已写入并提交
    /// 到 [pos]，然后是磁盘正在写的那次（一次一个，按顺序），然后是排在内存里
    /// 的批（[queue]），最后是 [buf]，正在填充的批。
    ///
    /// <p>磁盘取一个连接的写入时，它 meanwhile 收到的字节在内存里等着，最多到
    /// 这个连接在 [HOLD_BUDGET] 里的份额（[holdCap]），超了才为磁盘站着不动 ——
    /// 那段等待告诉规划器（[SegmentPlanner.diskWait]），不算这条连接的静默。
    private final class SegmentWriter {
        /// 这个写入器属于哪个 worker。
        private final int id;
        /// 已写到磁盘的字节（提交流位）。
        private long pos;
        /// 排在内存里等待的批。
        private final ArrayDeque<byte[]> queue = new ArrayDeque<>();
        /// [queue] 里等待的字节数。
        private long queuedBytes;
        /// 正在填充的批。
        private byte[] buf = new byte[BATCH];
        /// [buf] 填了多少。
        private int bufLen;
        /// [buf] 上次封批的时刻：收到的字节至少 [FLUSH_NANOS] 老就送盘。
        private long closedAt;
        /// 磁盘正在取的那次写，或 null。
        private @Nullable Future<?> writing;
        /// 正在写的那次携带的字节数。
        private long writingBytes;

        SegmentWriter(int id, long from) {
            this.id = id;
            this.pos = from;
            this.closedAt = planner.clock.getAsLong();
        }

        /// claim 过而还没写的字节。
        long pending() {
            return writingBytes + queuedBytes + bufLen;
        }

        /// 下一个要 claim 的字节。
        long next() {
            return pos + pending();
        }

        /// 还没写的字节占的内存。
        private long inMemory() {
            return (queue.size() + (writing != null ? 1 : 0)) * (long) BATCH + bufLen;
        }

        /// 一个连接在磁盘取它的写入时可填的内存：预算按它的连接数均分，至少两批。
        private long holdCap() {
            return Math.max(2L * BATCH, HOLD_BUDGET / Math.max(1, connections));
        }

        /// 把 [data] 填进批：[buf] 填满到 [BATCH] 就封上。
        void push(byte[] data, int off, int len) {
            while (len > 0) {
                int n = Math.min(BATCH - bufLen, len);
                System.arraycopy(data, off, buf, bufLen, n);
                bufLen += n;
                off += n;
                len -= n;
                if (bufLen == BATCH)
                    closeBatch();
            }
        }

        /// 封上 [buf] 交给队列。
        private void closeBatch() {
            closedAt = planner.clock.getAsLong();
            if (bufLen > 0) {
                // 恰好 bufLen 字节：数组可能是 BATCH 的容量，尾部是旧数据 ——
                // 直接入队会把没用过的尾部也写进磁盘（零或重复的字节）。
                queue.add(bufLen == buf.length ? buf : Arrays.copyOf(buf, bufLen));
                queuedBytes += bufLen;
                bufLen = 0;
                buf = new byte[BATCH];
            }
        }

        /// 每收到一块数据后调用：[buf] 已成批（[push] 会封）或老过 [FLUSH_NANOS]
        /// 就送盘，否则在磁盘还取着早先的写入时在内存里等。超过 [holdCap] 时
        /// 连接为磁盘站着。段完成时返回 end，否则 null。
        @Nullable Long step() throws IOException, InterruptedException {
            if (writing != null && writing.isDone())
                return awaitWriting();
            if (bufLen == BATCH || (bufLen > 0 && planner.clock.getAsLong() - closedAt >= FLUSH_NANOS))
                closeBatch();
            if (writing != null && inMemory() >= holdCap()) {
                // 磁盘定速：等它，且不算这条连接的静默。
                planner.diskWait(id, true);
                try {
                    return awaitWriting();
                } finally {
                    planner.diskWait(id, false);
                }
            }
            if (writing == null && !queue.isEmpty())
                send();
            return null;
        }

        /// 把攒着的全部送进磁盘并等它写完（算作等磁盘的等待）。段完成时返回 end。
        @Nullable Long finish() throws IOException, InterruptedException {
            closeBatch();
            planner.diskWait(id, true);
            try {
                @Nullable Long end = null;
                while (!queue.isEmpty() || writing != null) {
                    if (writing != null) {
                        @Nullable Long e = awaitWriting();
                        if (e != null)
                            end = e;
                    }
                    if (!queue.isEmpty())
                        send();
                }
                return end;
            } finally {
                planner.diskWait(id, false);
            }
        }

        /// 把队列头部的批交给磁盘，至多 [WRITE_MAX] 且不超过持有上限的一半
        /// （没有别的在写时）：另一半收 meanwhile 到达的。小写入使定速磁盘的
        /// 等待保持短而均匀。
        private void send() {
            long most = Math.min(WRITE_MAX, holdCap() / 2);
            long n = 0;
            List<byte[]> sending = new ArrayList<>();
            while (!queue.isEmpty() && (sending.isEmpty() || n + queue.peek().length <= most)) {
                byte[] batch = queue.poll();
                n += batch.length;
                sending.add(batch);
            }
            if (sending.isEmpty())
                return;
            queuedBytes -= n;
            writingBytes = n;
            long at = pos;
            if (DEBUG)
                System.out.printf("SEND id=%d at=%d n=%d batches=%d pos0=%d%n", id, at, n, sending.size(), pos);
            writing = writers.submit(() -> {
                try {
                    long p = at;
                    for (byte[] batch : sending) {
                        ByteBuffer byteBuffer = ByteBuffer.wrap(batch);
                        while (byteBuffer.hasRemaining()) {
                            // 部分写入时推进位置：否则剩下的字节会覆盖已写的。
                            p += channel.write(byteBuffer, p);
                        }
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        }

        /// 等正在进行的写并提交它。段完成时返回 end，否则 null。
        private @Nullable Long awaitWriting() throws IOException, InterruptedException {
            @Nullable Future<?> w = writing;
            writing = null;
            long n = writingBytes;
            writingBytes = 0;
            if (w != null) {
                try {
                    w.get();
                } catch (ExecutionException e) {
                    @Nullable Throwable cause = e.getCause();
                    if (cause instanceof IOException ioException)
                        throw ioException;
                    if (cause instanceof RuntimeException runtimeException)
                        throw runtimeException;
                    throw new IOException(cause);
                }
            }
            pos += n;
            received.addAndGet(n);
            FetchTask.updateDownloadSpeed(n);
            @Nullable Long end = planner.commit(id, pos);
            if (DEBUG)
                System.out.printf("COMMIT id=%d pos=%d end=%s%n", id, pos, end);
            synchronized (progressLock) {
                progress.update(planner.downloaded(), size);
            }
            return end;
        }
    }
}
