// SPDX-FileCopyrightText: Copyright (C) 2026 The HMCL Authors
// SPDX-License-Identifier: GPL-3.0-or-later WITH AdditionRef-HMCL
package org.jackhuang.hmcl.task;

import org.jetbrains.annotations.NotNullByDefault;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.Unmodifiable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.LongSupplier;

/// 动态分段规划器 —— 纯逻辑状态机，不做任何 I/O。
///
/// <p>移植自 misterdownloadmanager 的 planner.rs（IDM 的规则）。连接空闲时，[#assign] 依次：
/// <ol>
/// <li>领取一个未分配且未完的段（例如故障交接之后）；</li>
/// <li>否则接管它刚写完的那段之后的段 —— 当那个段的连接还没开始接收、
///     且已等待至少 [preemptAfter]（再早请求就会发两次）—— 接管该连接；</li>
/// <li>否则拆分“最后完成”的段（剩余时间最长），让两个连接同时结束：
///     快的拿大的份额，且拿上半段。速度未知时按最大份额对半拆。
///     任何一半都不小于 [minSplit]，这就是“值不值得拆”的门槛。</li>
/// </ol>
///
/// <p>新下载先经 [#spread] 均分给它的头几个连接，让它们的第一个请求
/// 不超过自己会保持的份额。
///
/// <p>Worker 写之前必须 [#claim] 字节、写完后 [#commit]。拆分从已 claim 的
/// 位置起算，所以拆分永远不会切进正在写的字节 —— 并发正确性不是靠锁，
/// 是靠协议。所有公开方法都是 [synchronized] 的，其余状态由协议保护；
/// 本类可脱离网络做单元测试甚至随机模拟测试。
///
/// <p>与 MDM 不同，这里没有断点续传的状态持久化（HMCL 下载到临时文件后整体移动），
/// 也没有顺序模式（Preview）。
@NotNullByDefault
public final class SegmentPlanner {

    /// 拆分点可能时对齐到这个边界（向下取整）。
    static final long ALIGN = 4096;

    /// 一条连接静默达到它自己最长停顿的这个倍数时算停摆：慢而稳的连接不会被误杀。
    static final int STALL_GAPS = 4;

    /// 一个赋值在超过这个时长收到这么多字节后，才显示出它连接的速度。
    static final long SHOWN = 64 * 1024;
    static final long SHOWN_NANOS = 250_000_000L;

    /// 完成的赋值至少跑这么久、拿到 [SHOWN] 字节，才算出它连接的速度（[#commit]）。
    static final long MIN_SPEED_WINDOW_NANOS = 50_000_000L;

    /// 不持有任何段的 worker 编号。
    static final int NO_WORKER = -1;

    /// 文件总字节数。
    long size;
    /// 拆分可以留下的最小一半（[#assign] 与 [#spread] 的门槛）。
    long minSplit;
    /// 一条连接等待首字节多久后，空闲连接才接管它的段。
    long preemptAfter;
    /// 使一条连接停摆的最短静默（[#quiet]）；默认永不停摆。
    long stallAfter;
    /// 任何连接最后一次 claim 字节的时刻。
    @Nullable Long lastClaim;
    /// 一条连接最后一次因停摆而重连的时刻。
    @Nullable Long reconnectedAt;
    /// 这个下载的一条连接保持的速度（字节/秒）：已完成赋值的滑动平均。
    /// 还没显示出自己速度的段按它判断。
    @Nullable Double pace;
    /// 每条连接在最后一个完成的赋值上的速度（字节/秒）：它拆分时的份额。
    final Map<Integer, Double> speeds = new HashMap<>();
    /// 按 start 排序、连续、覆盖 `[0, size)` 的段。
    List<Segment> segs;
    /// 纳秒时钟，注入以便测试。
    final LongSupplier clock;

    /// 创建 `size` 字节的新下载。[minSplit]（≥ 1）是拆分可以留下的最小一半。
    ///
    /// @param clock 纳秒时钟（[System#nanoTime()]），测试可注入可控时钟
    public SegmentPlanner(long size, long minSplit, LongSupplier clock) {
        this.size = size;
        this.minSplit = Math.max(minSplit, 1);
        this.clock = clock;
        this.preemptAfter = 0;
        this.stallAfter = Long.MAX_VALUE;
        this.segs = size == 0
                ? new ArrayList<>()
                : new ArrayList<>(List.of(fresh(0, size, NO_WORKER)));
    }

    /// 一条连接静默这个时长（且远长于它惯常的停顿）而其它连接仍在接收时算停摆：
    /// 它的活由 [#takeStalled] 在末尾接管，它自己重连。
    public void setStallAfter(long nanos) {
        this.stallAfter = nanos;
    }

    /// 一个待定连接要等这么久（约两次服务器首字节时间）才被接管；更早的话，
    /// 它的请求通常已经在路上了。
    public void setPreemptAfter(long nanos) {
        this.preemptAfter = nanos;
    }

    /// 一段连续的字节。位置是字节偏移；区间左闭右开。
    static final class Segment {
        /// 段从哪里开始（进度条上的起点标记）。
        long start;
        /// `[start, cursor)` 已写到磁盘。
        long cursor;
        /// `[cursor, reserved)` 被 worker claim 并正在写。
        long reserved;
        /// 排他的结束；段被拆分时下移。
        long end;
        /// 持有它的 worker，或 [NO_WORKER]。
        int worker;
        /// worker 为这次赋值收到过数据（不再可被抢占）。
        boolean receiving;
        /// 当前 worker 什么时候拿到的它。
        @Nullable Long givenAt;
        /// 它的 worker 最后一次 claim（或拿到它）的时刻：它连接上的最后一个字节。
        @Nullable Long heardAt;
        /// 它的 worker 从什么时候起在等字节：它最后一次 claim，或从等磁盘回来
        /// （[#diskWait]）；等磁盘期间为 null。连接静默多久（[quiet]）：为磁盘
        /// 站着的连接没在读它的 socket，那时间是磁盘的，不是它的路径的。
        @Nullable Long listeningSince;
        /// 这次赋值两次 claim 之间最长的静默，等磁盘的除外：它节奏的正常值。
        long longestGap;
        /// 这次赋值的第一批字节被 claim 的时刻，以及此后 claim 了多少：
        /// 它连接的速度。
        @Nullable Long since;
        /// 这次赋值 claim 过的字节数。
        long got;
    }

    /// Worker 要取的字节 `[from, to)`。[to] 之后可能缩小（见 [#claim]）。
    ///
    /// @param from      区间起点（含）
    /// @param to        区间终点（不含）
    /// @param written   这个段中 directly before `from` 且已在磁盘上的字节
    ///                  （续接或接管的段；新拆分为 0）
    /// @param preempted 还没开始接收就被接管的段的 worker；它的下一次 claim 是 [Claim.Lost]
    public record Assignment(long from, long to, long written, @Nullable Integer preempted) {
    }

    /// [#claim] 的结果。
    public sealed interface Claim {
        /// 写这么多字节（可能少于请求的：段被拆分了）。
        record Granted(long count) implements Claim {
        }

        /// worker 不再拥有那个位置上的段；它应该去要一个新的。
        record Lost() implements Claim {
        }
    }

    /// 文件总字节数。
    public long size() {
        return size;
    }

    /// 当前所有段，按 start 排序。
    public @Unmodifiable List<Segment> segments() {
        return Collections.unmodifiableList(segs);
    }

    /// 已写到磁盘的字节数。
    public synchronized long downloaded() {
        long total = 0;
        for (Segment s : segs)
            total += s.cursor - s.start;
        return total;
    }

    /// 是否每个字节都已提交。
    public synchronized boolean isComplete() {
        return segs.stream().allMatch(s -> s.cursor == s.end);
    }

    /// 持有段的 worker 数。
    public synchronized int activeWorkers() {
        return (int) segs.stream().filter(s -> s.worker != NO_WORKER).count();
    }

    /// 为当前赋值收到过数据的 worker 数（不只是在连接）。
    public synchronized int receivingWorkers() {
        return (int) segs.stream().filter(s -> s.worker != NO_WORKER && s.receiving).count();
    }

    /// worker `w` 是否持有段（它正在取一个段）。
    public synchronized boolean holds(int w) {
        return segs.stream().anyMatch(s -> s.worker == w);
    }

    /// 空闲 worker `w` 的下一份活。`after` 是它刚写完的段的结束（如果有）。
    /// `null` 表示没有值得拆的了：worker 应该停下。
    public synchronized @Nullable Assignment assign(int w, @Nullable Long after) {
        release(w);

        // 1. 未分配且未完的段 —— 优先接续 w 刚停下的位置。
        int pick = -1;
        if (after != null) {
            for (int i = 0; i < segs.size(); i++) {
                Segment s = segs.get(i);
                if (isOpen(s) && s.start == after) {
                    pick = i;
                    break;
                }
            }
        }
        if (pick < 0) {
            for (int i = 0; i < segs.size(); i++) {
                if (isOpen(segs.get(i))) {
                    pick = i;
                    break;
                }
            }
        }
        if (pick >= 0)
            return give(pick, w, null);

        // 2. IDM 的再分配规则：after 之后的段，它的连接还没开始接收。
        if (after != null) {
            for (int i = 0; i < segs.size(); i++) {
                Segment s = segs.get(i);
                if (s.start == after && s.worker != NO_WORKER && !s.receiving && unclaimed(s) > 0
                        && (s.givenAt == null || clock.getAsLong() - s.givenAt >= preemptAfter)) {
                    return give(i, w, s.worker);
                }
            }
        }

        // 3. 拆分“最后完成”的段，除非它的连接在新请求帮上忙之前就会写完它。
        //    未知的速度按通常的速度算。
        long now = clock.getAsLong();
        @Nullable Double usual = pace;
        if (usual == null) {
            // 还没有完成的：到目前为止显示出速度的平均值。
            List<Double> shown = new ArrayList<>();
            for (Segment s : segs) {
                @Nullable Double v = shownSpeed(s, now);
                if (v != null)
                    shown.add(v);
            }
            if (!shown.isEmpty()) {
                double sum = 0;
                for (double v : shown)
                    sum += v;
                usual = sum / shown.size();
            }
        }

        int best = -1;
        double bestLeft = 0;
        for (int i = 0; i < segs.size(); i++) {
            Segment s = segs.get(i);
            if (unclaimed(s) / 2 < minSplit || !worthSplitting(s, now))
                continue;
            double timeLeft = unclaimed(s) / (speedOf(s, now, usual) != null ? speedOf(s, now, usual) : 1.0);
            // 与 max_by(time_left, then(index)) 一致：并列时取编号更大的。
            if (best < 0 || timeLeft > bestLeft || (timeLeft == bestLeft && i > best)) {
                best = i;
                bestLeft = timeLeft;
            }
        }
        if (best < 0)
            return null;

        Segment seg = segs.get(best);
        long left = unclaimed(seg);
        @Nullable Double theirs = speedOf(seg, now, usual);
        @Nullable Double mine = speeds.get(w);
        if (mine == null)
            mine = pace;
        long keep;
        if (theirs != null && mine != null) {
            // 两个同时完成。
            keep = (long) (left * theirs / (theirs + mine));
        } else {
            keep = left / 2;
        }
        keep = Math.max(minSplit, Math.min(keep, left - minSplit));
        long mid = seg.reserved + keep;
        long aligned = mid - mid % ALIGN;
        if (aligned >= seg.reserved + minSplit)
            mid = aligned;
        return splitAt(best, mid, w);
    }

    /// 段 `i` 在 `mid` 处结束；`w` 取剩下的。
    private Assignment splitAt(int i, long mid, int w) {
        Segment s = segs.get(i);
        long end = s.end;
        s.end = mid;
        segs.add(i + 1, fresh(mid, end, w));
        return new Assignment(mid, end, 0, null);
    }

    /// 拆 `s` 能不能让它更早结束：它的连接按已显示的速度，还需要至少两个
    /// 待定请求的宽限（约四次首字节时间）才拆才有意义。刚拆出来的段还没
    /// 显示速度：照拆（否则它们会被反复再拆）。
    private boolean worthSplitting(Segment s, long now) {
        @Nullable Double speed = shownSpeed(s, now);
        if (speed == null)
            speed = pace;
        if (speed == null || speed <= 0)
            return true;
        double leftNanos = unclaimed(s) / (double) speed * 1_000_000_000L;
        return leftNanos >= preemptAfter * 2.0;
    }

    /// `s` 的连接在它上显示出的速度（字节/秒），在收到足够多能作数的字节之前为 null。
    private static @Nullable Double shownSpeed(Segment s, long now) {
        if (s.worker == NO_WORKER || s.got < SHOWN || s.since == null)
            return null;
        long took = now - s.since;
        if (took < SHOWN_NANOS)
            return null;
        return s.got / (took / 1_000_000_000.0);
    }

    /// `s` 的速度：它自己显示的，否则这个下载保持的（usual）；都不大于 0 时为 null。
    private static @Nullable Double speedOf(Segment s, long now, @Nullable Double usual) {
        @Nullable Double v = shownSpeed(s, now);
        if (v == null)
            v = usual;
        return v != null && v > 0 ? v : null;
    }

    /// 把还没人 claim 的字节在 `n` 个连接之间均分，在它们要之前：新下载
    /// （一个段，探测还在工作）或恢复的下载。逐个连接来对半拆最大段的话，
    /// 每个早到的请求都要的远超它会保持的（CDN/代理会替它向源站多要）。
    ///
    /// 每个开放部分按剩余比例得到份数，使份数大致相等。一个部分保留它的
    /// 起点、磁盘上的字节、它的 worker（探测）和它已 claim 的，以及它的第一份。
    /// 超过一个连接在工作时、或开放部分已经和连接一样多时，什么都不做。
    public synchronized void spread(int n) {
        if (activeWorkers() > 1)
            return;
        int[] pieces = new int[segs.size()];
        long given = 0;
        for (int i = 0; i < segs.size(); i++) {
            pieces[i] = unclaimed(segs.get(i)) > 0 ? 1 : 0;
            given += pieces[i];
        }
        if (given >= n)
            return;
        while (given < n) {
            // 再拆一刀后份数最大的部分；并列取编号最小的。
            int best = -1;
            long bestPiece = -1;
            for (int i = 0; i < segs.size(); i++) {
                if (pieces[i] == 0)
                    continue;
                long piece = unclaimed(segs.get(i)) / (pieces[i] + 1);
                if (piece > bestPiece) {
                    bestPiece = piece;
                    best = i;
                }
            }
            if (best < 0 || bestPiece < minSplit)
                break;
            pieces[best]++;
            given++;
        }

        List<Segment> rebuilt = new ArrayList<>((int) given);
        for (int i = 0; i < segs.size(); i++) {
            Segment s = segs.get(i);
            int k = pieces[i];
            if (k < 2) {
                rebuilt.add(s);
                continue;
            }
            long[] cuts = cuts(s.reserved, s.end, k);
            if (cuts.length == 0) {
                rebuilt.add(s);
                continue;
            }
            // 第一段保留原段的身份（worker、已 claim 的字节），只是缩短。
            Segment head = new Segment();
            copy(s, head);
            head.end = cuts[0];
            rebuilt.add(head);
            for (int j = 0; j < cuts.length; j++) {
                long start = cuts[j];
                long end = j + 1 < cuts.length ? cuts[j + 1] : s.end;
                rebuilt.add(fresh(start, end, NO_WORKER));
            }
        }
        segs = rebuilt;
    }

    /// 把 `[from, end)` 切成 `k` 份大致相等的切割点（`k` 小于 2 时没有），
    /// 在保持每份不比前一份小的前提下对齐到 ALIGN 边界。
    private static long[] cuts(long from, long end, int k) {
        if (k < 2)
            return new long[0];
        long piece = (end - from) / k;
        List<Long> cuts = new ArrayList<>(k - 1);
        for (int i = 1; i < k; i++) {
            long at = from + i * piece;
            long aligned = at - at % ALIGN;
            cuts.add(aligned > from + (long) (i - 1) * piece ? aligned : at);
        }
        // 去掉相邻重复。
        List<Long> deduplicated = new ArrayList<>(cuts.size());
        for (int i = 0; i < cuts.size(); i++) {
            Long cut = cuts.get(i);
            if (i == 0 || !cut.equals(cuts.get(i - 1)))
                deduplicated.add(cut);
        }
        long[] result = new long[deduplicated.size()];
        for (int i = 0; i < result.length; i++)
            result[i] = deduplicated.get(i);
        return result;
    }

    /// worker `w` 的段当前的结束（段被拆分时它下移）。worker 不持有时为 null。
    public synchronized @Nullable Long endOf(int w) {
        for (Segment s : segs) {
            if (s.worker == w)
                return s.end;
        }
        return null;
    }

    /// worker `w` 从 `at` 起还能从它的段取多少字节（段被拆分时结束下移）。
    /// worker 不再持有时为 null。
    public synchronized @Nullable Long room(int w, long at) {
        for (Segment s : segs) {
            if (s.worker == w)
                return Math.max(0, s.end - at);
        }
        return null;
    }

    /// worker `w` 想在 `pos`（它下一个未写的位置）写 `len` 字节。
    public synchronized Claim claim(int w, long pos, long len) {
        Segment s = find(w);
        if (s == null || pos != s.reserved)
            return new Claim.Lost();
        long n = Math.min(len, unclaimed(s));
        s.reserved += n;
        if (n > 0) {
            long now = clock.getAsLong();
            // 字节之间的停顿，不是等首字节，也不是等磁盘。
            if (s.receiving && s.listeningSince != null)
                s.longestGap = Math.max(s.longestGap, now - s.listeningSince);
            if (s.since == null)
                s.since = now;
            s.got += n;
            s.heardAt = now;
            s.listeningSince = now;
            s.receiving = true;
            lastClaim = now;
        }
        return new Claim.Granted(n);
    }

    /// worker `w` 的连接现在该不该重连：它静默（[quiet]）而另一条连接在它
    /// 静默之后收得很好，所以链路是通的、只是这条路径不行。全都静默（线路
    /// 断了）时谁也不重连；而且每半个停摆时长只重连一条：在会慢下来的线路
    /// （整形器）后面，很多连接会同时静默。
    public synchronized boolean stalled(int w) {
        long now = clock.getAsLong();
        int i = indexOf(w);
        if (i < 0)
            return false;
        @Nullable long[] q = quiet(i, now);
        if (q == null)
            return false;
        long heard = q[0];
        long limit = q[1];
        long later = heard + limit / 4;
        boolean othersReceived = lastClaim != null && lastClaim >= later;
        boolean turn = reconnectedAt == null || now - reconnectedAt >= limit / 2;
        if (othersReceived && turn)
            reconnectedAt = now;
        return othersReceived && turn;
    }

    /// worker `w` 的连接为磁盘站着不动（`waiting`），或者从磁盘回来重新等字节。
    /// 等待和它因此没读的字节都不算它的静默：为磁盘站着的连接没在读它的
    /// socket。等磁盘期间也不被接管：新连接会等同一块磁盘。
    public synchronized void diskWait(int w, boolean waiting) {
        Segment s = find(w);
        if (s != null)
            s.listeningSince = waiting ? null : clock.getAsLong();
    }

    /// 段 `i` 的连接静默了 [stallAfter]、且达到它最长停顿的 [STALL_GAPS] 倍，
    /// 并且它的段还需要它：从什么时候起在 vain 地听着，以及使它停摆的静默。
    /// 等磁盘时永远不算。返回 `{heardAt, limit}`，否则 null。
    private @Nullable long[] quiet(int i, long now) {
        Segment s = segs.get(i);
        if (s.worker == NO_WORKER || s.cursor >= s.end || s.listeningSince == null)
            return null;
        long heard = s.listeningSince;
        // 不早于一个待定请求的两个宽限（约四次首字节时间）：还在路上的请求不算停摆。
        long normal = Math.max(s.longestGap * STALL_GAPS, preemptAfter * 2);
        long limit = Math.max(stallAfter, normal);
        return now - heard >= limit ? new long[] { heard, limit } : null;
    }

    /// 空闲 worker `w` 在没什么可拆时，接管安静连接还没收到的（多条时取最多的）：
    /// 什么都没到过的就接管它整个段（那个 worker 被抢占），否则认领它 claim 过
    /// 位置之后的所有。没有它，下载的结尾就在等停摆的连接醒来或超时。
    public synchronized @Nullable Assignment takeStalled(int w) {
        release(w);
        long now = clock.getAsLong();
        int best = -1;
        for (int i = 0; i < segs.size(); i++) {
            if (unclaimed(segs.get(i)) > 0 && quiet(i, now) != null) {
                if (best < 0 || unclaimed(segs.get(i)) > unclaimed(segs.get(best)))
                    best = i;
            }
        }
        if (best < 0)
            return null;
        Segment s = segs.get(best);
        if (s.worker == NO_WORKER)
            return give(best, w, null);
        if (!s.receiving)
            return give(best, w, s.worker);
        long reserved = s.reserved;
        long end = s.end;
        segs.get(best).end = reserved;
        segs.add(best + 1, fresh(reserved, end, w));
        return new Assignment(reserved, end, 0, null);
    }

    /// worker `w` 已经写到 `upto`。它的段现在完成时返回 `Some(end)`（worker 被
    /// 释放，应该以 `after = Some(end)` 调用 [#assign]）。
    public synchronized @Nullable Long commit(int w, long upto) {
        Segment s = find(w);
        if (s == null)
            return null;
        s.cursor = Math.max(s.cursor, Math.min(upto, s.reserved));
        if (s.cursor < s.end)
            return null;
        // 它连接的速度，从它的第一批字节到最后：在几分之一秒内完成的一部分
        // 仍然说得清（不像 shownSpeed，它要等一个更稳的数字）。
        @Nullable Double speed = null;
        if (s.since != null && s.heardAt != null && s.got >= SHOWN) {
            long took = s.heardAt - s.since;
            if (took >= MIN_SPEED_WINDOW_NANOS)
                speed = s.got / (took / 1_000_000_000.0);
        }
        s.worker = NO_WORKER;
        s.receiving = false;
        long end = s.end;
        if (speed != null) {
            pace = pace == null ? speed : pace * 0.7 + speed * 0.3;
            speeds.put(w, speed);
        }
        return end;
    }

    /// worker `w` 失败或停下：它的段变成未分配，未提交的 claim 被丢掉
    /// （那些字节会被再取一次）。
    public synchronized void release(int w) {
        Segment s = find(w);
        if (s != null) {
            s.worker = NO_WORKER;
            s.reserved = s.cursor;
            s.receiving = false;
        }
    }

    /// worker `w`，在它段的末尾，如果下一个段什么都没到就来接管它：一个
    /// 答案跑到文件尾的连接（探测的普通 GET）继续读，而不是把那些字节留给
    /// 服务器可能无视的 Range 请求。下一个段的 worker（如果有）丢掉它
    /// （它的 claim 回来 [Claim.Lost]）。
    public synchronized boolean absorbNext(int w) {
        int i = indexOf(w);
        if (i < 0 || i + 1 >= segs.size())
            return false;
        Segment mine = segs.get(i);
        Segment next = segs.get(i + 1);
        if (next.start != mine.end || next.reserved > next.start)
            return false;
        mine.end = next.end;
        segs.remove(i + 1);
        return true;
    }

    /// 服务器原来不支持 Range：把整个文件还给 `w`（从 0 开始流的那条连接），
    /// 并且不再拆分。`w` 不持有 0 号段、或另一个段已有数据时失败 —— 那时
    /// 下载必须重来。
    public synchronized boolean makeSingle(int w) {
        if (segs.isEmpty())
            return false;
        Segment first = segs.get(0);
        if (first.worker != w)
            return false;
        for (int i = 1; i < segs.size(); i++) {
            if (segs.get(i).cursor > segs.get(i).start)
                return false;
        }
        first.end = size;
        segs = new ArrayList<>(List.of(first));
        minSplit = Long.MAX_VALUE;
        return true;
    }

    /// 深拷贝，供测试使用（MDM 的 planner 也派生 Clone）。
    @Override
    public SegmentPlanner clone() {
        SegmentPlanner copy = new SegmentPlanner(size, minSplit, clock);
        copy.preemptAfter = preemptAfter;
        copy.stallAfter = stallAfter;
        copy.lastClaim = lastClaim;
        copy.reconnectedAt = reconnectedAt;
        copy.pace = pace;
        copy.speeds.putAll(speeds);
        copy.segs = new ArrayList<>(segs.size());
        for (Segment s : segs) {
            Segment t = new Segment();
            copy(s, t);
            copy.segs.add(t);
        }
        return copy;
    }

    private Assignment give(int i, int w, @Nullable Integer preempted) {
        Segment s = segs.get(i);
        long now = clock.getAsLong();
        s.worker = w;
        s.receiving = false;
        s.givenAt = now;
        s.heardAt = now;
        s.listeningSince = now;
        s.longestGap = 0;
        s.since = null;
        s.got = 0;
        s.reserved = s.cursor;
        return new Assignment(s.cursor, s.end, s.cursor - s.start, preempted);
    }

    private Segment fresh(long start, long end, int worker) {
        Segment s = new Segment();
        s.start = start;
        s.cursor = start;
        s.reserved = start;
        s.end = end;
        s.worker = worker;
        if (worker != NO_WORKER) {
            long now = clock.getAsLong();
            s.givenAt = now;
            s.heardAt = now;
            s.listeningSince = now;
        }
        return s;
    }

    private static void copy(Segment from, Segment to) {
        to.start = from.start;
        to.cursor = from.cursor;
        to.reserved = from.reserved;
        to.end = from.end;
        to.worker = from.worker;
        to.receiving = from.receiving;
        to.givenAt = from.givenAt;
        to.heardAt = from.heardAt;
        to.listeningSince = from.listeningSince;
        to.longestGap = from.longestGap;
        to.since = from.since;
        to.got = from.got;
    }

    private static boolean isOpen(Segment s) {
        return s.worker == NO_WORKER && unclaimed(s) > 0;
    }

    private static long unclaimed(Segment s) {
        return s.end - s.reserved;
    }

    private @Nullable Segment find(int w) {
        for (Segment s : segs) {
            if (s.worker == w)
                return s;
        }
        return null;
    }

    private int indexOf(int w) {
        for (int i = 0; i < segs.size(); i++) {
            if (segs.get(i).worker == w)
                return i;
        }
        return -1;
    }
}
