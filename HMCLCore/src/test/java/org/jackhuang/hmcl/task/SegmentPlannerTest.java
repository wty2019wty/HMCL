// SPDX-FileCopyrightText: Copyright (C) 2026 The HMCL Authors
// SPDX-License-Identifier: GPL-3.0-or-later WITH AdditionRef-HMCL
package org.jackhuang.hmcl.task;

import org.jackhuang.hmcl.task.SegmentPlanner.Assignment;
import org.jackhuang.hmcl.task.SegmentPlanner.Claim;
import org.jetbrains.annotations.NotNullByDefault;
import org.jetbrains.annotations.Nullable;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Random;
import java.util.Set;
import java.util.concurrent.atomic.AtomicLong;

import static org.junit.jupiter.api.Assertions.*;

/// 测试分段规划器的纯逻辑：claim/commit 协议、按速度比例拆分、预分配、
/// 停摆判定与吞并。移植自 MDM 的 planner/tests.rs —— 脱离网络运行。
@NotNullByDefault
class SegmentPlannerTest {
    private static final long MB = 1 << 20;

    /// 测试可控的时钟：停摆与速度逻辑不必 sleep 就能测试。
    private static final class FakeClock {
        private final AtomicLong nanos = new AtomicLong();

        /// 用这个时钟创建规划器。
        SegmentPlanner planner(long size, long minSplit) {
            return new SegmentPlanner(size, minSplit, nanos::get);
        }

        /// 当前的假时刻。
        long now() {
            return nanos.get();
        }

        /// 把时钟拨快这么多毫秒。
        void advance(long millis) {
            nanos.addAndGet(millis * 1_000_000);
        }
    }

    /// 检查规划器的不变量：段连续有序、覆盖 `[0, size)`、`start ≤ cursor ≤
    /// reserved ≤ end`、每个 worker 至多持有一段。
    private static void checkInvariants(SegmentPlanner p) {
        long expect = 0;
        Set<Integer> workers = new HashSet<>();
        for (SegmentPlanner.Segment s : p.segments()) {
            assertEquals(expect, s.start, "segments contiguous");
            assertTrue(s.start <= s.cursor && s.cursor <= s.reserved && s.reserved <= s.end,
                    "cursor within segment: " + s.start + ".." + s.end);
            assertTrue(s.start < s.end, "no empty segments");
            if (s.worker != SegmentPlanner.NO_WORKER)
                assertTrue(workers.add(s.worker), "worker " + s.worker + " holds two segments");
            expect = s.end;
        }
        assertEquals(p.size(), expect, "segments cover the file");
    }

    /// n 条连接在 n 个 MiB 的等分段上，全部在接收，停摆时间 [stallMillis] 毫秒。
    private static SegmentPlanner receiving(FakeClock clock, int n, long stallMillis) {
        SegmentPlanner p = clock.planner((long) n * MB, 1024);
        p.setStallAfter(stallMillis * 1_000_000);
        p.assign(0, null);
        p.spread(n);
        for (int w = 1; w < n; w++)
            p.assign(w, null);
        for (int w = 0; w < n; w++) {
            long from = (long) w * MB;
            assertEquals(1024, ((Claim.Granted) p.claim(w, from, 1024)).count());
        }
        return p;
    }

    /// 第一个连接拿整个文件，第二个对半拆。
    @Test
    void firstWorkerGetsWholeFileSecondSplitsInHalf() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(100 * MB, MB);
        Assignment a0 = p.assign(0, null);
        assertNotNull(a0);
        assertEquals(0, a0.from());
        assertEquals(100 * MB, a0.to());
        Assignment a1 = p.assign(1, null);
        assertNotNull(a1);
        assertEquals(50 * MB, a1.from());
        assertEquals(100 * MB, a1.to());
        assertEquals(50 * MB, p.segments().get(0).end);
        checkInvariants(p);
    }

    /// 再分配的段报告它前面已写好的字节。
    @Test
    void reassignedSegmentReportsTheBytesAlreadyWritten() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(10 * MB, MB);
        p.assign(0, null);
        assertEquals(3 * MB, ((Claim.Granted) p.claim(0, 0, 3 * MB)).count());
        assertNull(p.commit(0, 3 * MB));
        p.release(0); // the connection failed
        Assignment a = p.assign(0, null);
        assertNotNull(a);
        assertEquals(3 * MB, a.from(), "resume point and data before it");
        assertEquals(3 * MB, a.written());
        checkInvariants(p);
    }

    /// 写完的 worker 接管还没开始接收的下一段。
    @Test
    void finishedWorkerTakesOverNextSegmentNotYetReceiving() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(10 * MB, MB);
        p.assign(0, null); // [0, 10)
        Assignment a1 = p.assign(1, null); // [5, 10), worker 1 still connecting
        assertNotNull(a1);
        assertEquals(5 * MB, ((Claim.Granted) p.claim(0, 0, 5 * MB)).count());
        long end = p.commit(0, 5 * MB);
        assertEquals(5 * MB, end, "worker 0 reached the start marker");
        Assignment a = p.assign(0, 5 * MB);
        assertNotNull(a);
        assertEquals(a1.from(), a.from());
        assertEquals(a1.to(), a.to());
        assertEquals(Integer.valueOf(1), a.preempted());
        assertEquals(new Claim.Lost(), p.claim(1, a1.from(), 1), "preempted worker must re-ask");
        checkInvariants(p);
    }

    /// 还在路上的请求不被接管：有宽限时，待定的连接保住它的段直到等够这么久；
    /// 空闲的那个改为拆分。
    @Test
    void aRequestStillOnItsWayIsNotTakenOver() {
        long grace = 60_000_000; // 60 ms
        // Within the grace: the free one splits instead.
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(10 * MB, MB);
        p.setPreemptAfter(grace);
        p.assign(0, null);
        p.assign(1, null);
        p.claim(0, 0, 5 * MB);
        p.commit(0, 5 * MB);
        Assignment a = p.assign(0, 5 * MB);
        assertNotNull(a);
        assertNull(a.preempted(), "worker 1 only just got its segment");
        checkInvariants(p);
        // Once it has waited past the grace, IDM's rule applies.
        SegmentPlanner q = clock.planner(10 * MB, MB);
        q.setPreemptAfter(grace);
        q.assign(0, null);
        q.assign(1, null);
        q.claim(0, 0, 5 * MB);
        q.commit(0, 5 * MB);
        clock.advance(70);
        Assignment a2 = q.assign(0, 5 * MB);
        assertNotNull(a2);
        assertEquals(Integer.valueOf(1), a2.preempted(), "past the grace, worker 1 is preempted");
        checkInvariants(q);
    }

    /// 下一段已在接收时，写完的 worker 拆分最大的剩余。
    @Test
    void finishedWorkerSplitsLargestWhenNextAlreadyReceiving() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(10 * MB, MB);
        p.assign(0, null);
        p.assign(1, null); // [5, 10)
        p.claim(1, 5 * MB, 1024); // worker 1 is receiving
        p.claim(0, 0, 5 * MB);
        p.commit(0, 5 * MB);
        Assignment a = p.assign(0, 5 * MB);
        assertNotNull(a);
        assertNull(a.preempted());
        assertTrue(a.from() > 5 * MB + 1024, "split worker 1's remainder: " + a.from());
        assertEquals(10 * MB, a.to());
        checkInvariants(p);
    }

    /// 小于 min_split 的不拆。
    @Test
    void noSplitBelowMinSplit() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(MB, MB);
        assertNotNull(p.assign(0, null));
        assertNull(p.assign(1, null), "halves would be < min_split");
    }

    /// 拆分缩短段的主人，它随后提前完成。
    @Test
    void splitShortensTheOwnerWhoThenFinishesEarly() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(8 * MB, MB);
        p.assign(0, null);
        assertEquals(MB, ((Claim.Granted) p.claim(0, 0, MB)).count()); // reserved = 1 MB
        Assignment a = p.assign(1, null);
        assertNotNull(a);
        long expected = MB + 7 * MB / 2 - (MB + 7 * MB / 2) % SegmentPlanner.ALIGN;
        assertEquals(expected, a.from(), "half of the unclaimed part");
        p.commit(0, MB);
        // Worker 0 asks for more than is left before the new boundary.
        assertEquals(a.from() - MB, ((Claim.Granted) p.claim(0, MB, 100 * MB)).count());
        long end = p.commit(0, a.from());
        assertEquals(a.from(), end);
        checkInvariants(p);
    }

    /// release 丢掉未提交的 claim。
    @Test
    void releaseDropsUncommittedClaims() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(4 * MB, MB);
        p.assign(0, null);
        p.claim(0, 0, 3000);
        p.commit(0, 1000);
        p.release(0);
        assertEquals(1000, p.segments().get(0).reserved);
        Assignment a = p.assign(7, null);
        assertNotNull(a);
        assertEquals(1000, a.from(), "resumes from the committed cursor");
    }

    /// make_single 把文件还给第一个连接。
    @Test
    void makeSingleReturnsTheFileToTheFirstConnection() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(8 * MB, MB);
        p.assign(0, null);
        p.assign(1, null); // [4, 8) — its range request will come back 200
        p.claim(0, 0, MB);
        assertTrue(p.makeSingle(0));
        assertEquals(1, p.segments().size());
        assertEquals(8 * MB, p.segments().get(0).end);
        assertEquals(new Claim.Lost(), p.claim(1, 4 * MB, 1));
        assertNull(p.assign(2, null), "no more splitting");
        assertEquals(7 * MB, ((Claim.Granted) p.claim(0, MB, 7 * MB)).count());
        checkInvariants(p);
    }

    /// 别的段已有数据时 make_single 拒绝。
    @Test
    void makeSingleRefusesWhenOthersHaveData() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(8 * MB, MB);
        p.assign(0, null);
        p.assign(1, null);
        p.claim(1, 4 * MB, 10);
        p.commit(1, 4 * MB + 10);
        assertFalse(p.makeSingle(0));
        assertFalse(p.makeSingle(1), "worker 1 doesn't own byte 0");
    }

    /// 探测连接吞并还没人认领的拆分段。
    @Test
    void theProbeTakesOverTheSplitOffSegmentsNothingArrivedFor() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(8 * MB, MB);
        p.assign(0, null); // [0, 8)
        p.assign(1, null); // [4, 8)
        p.assign(2, null); // [2, 4) or [6, 8)
        p.release(1);
        p.release(2);
        assertTrue(p.holds(0) && !p.holds(1));
        long end0 = p.segments().get(0).end;
        assertEquals(end0, ((Claim.Granted) p.claim(0, 0, end0)).count());
        long room = p.room(0, end0);
        assertEquals(0, room);
        while (p.absorbNext(0))
            checkInvariants(p);
        assertEquals(1, p.segments().size());
        room = p.room(0, end0);
        assertEquals(8 * MB - end0, room);
        assertEquals(8 * MB - end0, ((Claim.Granted) p.claim(0, end0, 8 * MB)).count());
        long end = p.commit(0, 8 * MB);
        assertEquals(8 * MB, end);
        assertTrue(p.isComplete());
    }

    /// 拆分时 room 缩小。
    @Test
    void roomShrinksWhenSplit() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(8 * MB, MB);
        p.assign(0, null);
        long room = p.room(0, MB);
        assertEquals(7 * MB, room);
        Assignment a = p.assign(1, null);
        assertNotNull(a);
        room = p.room(0, MB);
        assertEquals(a.from() - MB, room);
        room = p.room(0, a.from() + 5);
        assertEquals(0, room);
        assertNull(p.room(9, 0));
    }

    /// 空文件即完成。
    @Test
    void emptyFileIsComplete() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(0, 1);
        assertTrue(p.isComplete());
        assertNull(p.assign(0, null));
    }

    /// spread 给每个先到的连接它自己的一份。
    @Test
    void spreadGivesEachFirstConnectionItsOwnShare() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(32 * MB, 12 * 1024);
        p.assign(0, null); // the probe
        p.spread(32);
        checkInvariants(p);
        assertEquals(32, p.segments().size());
        for (SegmentPlanner.Segment s : p.segments())
            assertEquals(MB, s.end - s.start);
        assertEquals(0, p.segments().get(0).worker, "the probe keeps byte 0");
        // The others take the open segments as they are: nothing left to split off.
        for (int w = 1; w < 32; w++) {
            Assignment a = p.assign(w, null);
            assertNotNull(a);
            assertEquals(MB, a.to() - a.from());
            assertEquals(0, a.written());
        }
        checkInvariants(p);
        for (SegmentPlanner.Segment s : p.segments())
            assertEquals(MB, s.end - s.start);
    }

    /// spread 分享探测连接还没收到的部分：它 claim 过的保留，其余照样均分。
    @Test
    void spreadSharesWhatTheProbeHasNotReceived() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(64 * MB + 4096, 12 * 1024);
        p.assign(0, null);
        assertEquals(4096, ((Claim.Granted) p.claim(0, 0, 4096)).count());
        p.spread(8);
        checkInvariants(p);
        long[] sizes = new long[p.segments().size()];
        for (int i = 0; i < sizes.length; i++)
            sizes[i] = p.segments().get(i).end - p.segments().get(i).start;
        assertArrayEquals(new long[] { 8 * MB + 4096, 8 * MB, 8 * MB, 8 * MB, 8 * MB, 8 * MB, 8 * MB, 8 * MB }, sizes);
        assertEquals(0, p.segments().get(0).worker);
        assertEquals(4096, p.segments().get(0).reserved, "what it claimed stays its own");
        // Once in segments, it stays as it is.
        p.spread(4);
        assertEquals(8, p.segments().size());
    }

    /// spread 放过已拆分的或小下载。
    @Test
    void spreadLeavesASplitOrSmallDownloadAlone() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(10 * MB, MB);
        p.assign(0, null);
        p.assign(1, null);
        p.spread(8);
        assertEquals(2, p.segments().size(), "connections already at work");

        p = clock.planner(4 * MB, MB);
        p.spread(8);
        checkInvariants(p);
        assertEquals(4, p.segments().size(), "no piece under min_split");

        p = clock.planner(MB, MB);
        p.spread(8);
        assertEquals(1, p.segments().size(), "too small to cut");

        p = clock.planner(10 * MB + 7, 1);
        p.spread(3);
        checkInvariants(p);
        assertEquals(3, p.segments().size());
        for (SegmentPlanner.Segment s : p.segments())
            assertEquals(0, s.start % SegmentPlanner.ALIGN);
    }

    /// 静默的连接只在别人仍在接收时才算停摆。
    @Test
    void aSilentConnectionIsStalledOnlyWhileOthersReceive() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = receiving(clock, 3, 40);
        assertFalse(p.stalled(0), "just heard from");
        clock.advance(50);
        assertFalse(p.stalled(0), "all quiet: the line, not this connection");
        p.claim(1, MB + 1024, 1024);
        assertTrue(p.stalled(0), "silent while another receives");
        assertFalse(p.stalled(1));
        assertFalse(p.stalled(9), "no such worker");
        // Worker 2 is as silent as worker 0 was, but connections reconnect one at a time.
        assertFalse(p.stalled(2), "worker 0 has just reconnected");
        clock.advance(20);
        p.claim(1, MB + 2048, 1024);
        assertTrue(p.stalled(2), "its turn");
    }

    /// 停摆的连接按它自己的停顿判断：惯常长停顿的连接不会因多停一会儿被误杀。
    @Test
    void aStalledConnectionIsJudgedByItsOwnPauses() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = receiving(clock, 2, 20);
        clock.advance(60);
        p.claim(0, 1024, 1024); // a 60 ms pause
        clock.advance(70);
        p.claim(1, MB + 1024, 1024);
        assertFalse(p.stalled(0), "70 ms is not 4x its 60 ms pause");
    }

    /// 等磁盘不算静默：为磁盘站着的连接不被判停摆、也不被接管。
    @Test
    void aWaitForTheDiskIsNotSilence() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = receiving(clock, 2, 30);
        p.diskWait(0, true);
        clock.advance(40);
        p.claim(1, MB + 1024, 1024);
        assertFalse(p.stalled(0), "it waits for the disk");
        SegmentPlanner free = p.clone();
        free.release(1);
        assertNull(free.takeStalled(1), "a new connection would wait too");
        p.diskWait(0, false);
        assertFalse(p.stalled(0), "just back from the disk");
        // Its next bytes come at once: the wait isn't one of its pauses either.
        p.claim(0, 1024, 1024);
        long gap = -1;
        for (SegmentPlanner.Segment s : p.segments()) {
            if (s.worker == 0)
                gap = s.longestGap;
        }
        assertTrue(gap >= 0 && gap < 30_000_000, "the wait for the disk counted as a pause: " + gap);
        // Silent once it listens again, it is stalled as any other.
        clock.advance(40);
        p.claim(1, MB + 2048, 1024);
        assertTrue(p.stalled(0), "silent while another receives");
    }

    /// 空闲连接接管停摆连接还没收到的部分。
    @Test
    void aFreeConnectionTakesOverWhatAStalledOneHasNotReceived() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = receiving(clock, 3, 30);
        // Workers 1 and 2 finish; worker 0 has 1 KiB of its 1 MiB and goes quiet.
        for (int w = 1; w < 3; w++) {
            long from = (long) w * MB;
            assertEquals(MB - 1024, ((Claim.Granted) p.claim(w, from + 1024, MB)).count());
            long end = p.commit(w, from + MB);
            assertEquals(from + MB, end);
        }
        Assignment a = p.assign(1, 2 * MB);
        assertNotNull(a);
        assertEquals(MB / 2, a.from(), "splits while it can");
        // The split-off half is taken by worker 1, which receives; worker 0 stays silent.
        p.claim(1, MB / 2, 1024);
        assertNull(p.takeStalled(2), "worker 0 isn't silent long enough");
        clock.advance(40);
        p.claim(1, MB / 2 + 1024, 1024);
        assertTrue(p.stalled(0), "silent while worker 1 receives: it reconnects");
        Assignment taken = p.takeStalled(2);
        assertNotNull(taken);
        assertEquals(1024, taken.from());
        assertEquals(MB / 2, taken.to());
        assertNull(taken.preempted());
        checkInvariants(p);
        // Worker 0 keeps the bytes it claimed: once written, its segment is done.
        long end = p.commit(0, 1024);
        assertEquals(1024, end);
        assertEquals(new Claim.Lost(), p.claim(0, 1024, 1));
        checkInvariants(p);
    }

    /// 一个 worker 0 显示出约 3.5 MiB/s 的场景：两次 claim 之间过 300 ms。
    private static SegmentPlanner shown(FakeClock clock, long rest) {
        SegmentPlanner p = clock.planner(MB + rest, 1024);
        p.setPreemptAfter(50_000_000);
        p.assign(0, null);
        p.claim(0, 0, MB / 2);
        clock.advance(300);
        p.claim(0, MB / 2, MB / 2);
        return p;
    }

    /// 它的连接就要写完的一块不再拆：按已显示的速度，拆了也省不下两个宽限。
    @Test
    void aPieceItsConnectionIsAboutToFinishIsNotSplit() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = shown(clock, 64 * 1024);
        assertNull(p.assign(1, null), "64 KiB left: done in ~20 ms");
        checkInvariants(p);

        p = shown(clock, 8 * MB);
        Assignment a = p.assign(1, null);
        assertNotNull(a, "8 MiB left: worth a second connection");
        assertEquals(MB + 4 * MB, a.from());
        assertEquals(MB + 8 * MB, a.to());
        checkInvariants(p);
        // A piece that hasn't shown its own speed is judged by the pace the finished ones
        // kept (worker 0: 5 MiB in ~0.3 s).
        assertEquals(4 * MB, ((Claim.Granted) p.claim(0, MB, 4 * MB)).count());
        long end = p.commit(0, 5 * MB);
        assertEquals(5 * MB, end);
        a = p.assign(0, 5 * MB);
        assertNotNull(a, "4 MiB at the pace: ~0.25 s");
        assertEquals(7 * MB, a.from());
        assertEquals(9 * MB, a.to());
        long most = 2 * MB - 64 * 1024;
        p.claim(1, MB + 4 * MB, most);
        p.claim(0, MB + 6 * MB, 2 * MB);
        end = p.commit(0, MB + 8 * MB);
        assertEquals(MB + 8 * MB, end);
        assertNull(p.assign(0, MB + 8 * MB), "64 KiB at the pace: done in ~4 ms");
        checkInvariants(p);
    }

    /// 还没显示速度的部分不被当成最慢的：按大家保持的速度判断。
    @Test
    void aPartWithNoSpeedYetIsNotTakenForTheSlowest() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(80 * MB, 16 * 1024);
        p.assign(0, null);
        p.assign(1, null);
        // Worker 0 brought 10 MB over the last second (30 left); worker 1's part is new.
        p.claim(0, 0, 10 * MB);
        p.segments().get(0).since = clock.now() - 1_000_000_000;
        p.segments().get(1).end = 50 * MB;
        p.size = 50 * MB;
        Assignment a = p.assign(2, null);
        assertNotNull(a);
        assertEquals(25 * MB, a.from(), "half of the 30 MB left");
        assertEquals(40 * MB, a.to());
        checkInvariants(p);
    }

    /// 空闲连接按速度帮最慢的那部分：快的拿大的份额。
    @Test
    void aFreeConnectionHelpsTheSlowestPartByItsSpeed() {
        FakeClock clock = new FakeClock();
        SegmentPlanner p = clock.planner(80 * MB, 16 * 1024);
        p.assign(0, null);
        p.assign(1, null);
        // Over the last second: worker 0 brought 10 MB (30 left, 3 s), worker 1 1 MB (39 left,
        // then 19 once shortened to 60 MB, 19 s).
        p.claim(0, 0, 10 * MB);
        p.claim(1, 40 * MB, MB);
        long ago = clock.now() - 1_000_000_000;
        p.segments().get(0).since = ago;
        p.segments().get(1).since = ago;
        p.segments().get(1).end = 60 * MB;
        p.size = 60 * MB;
        p.speeds.put(2, 9.0 * MB);
        Assignment a = p.assign(2, null);
        assertNotNull(a);
        assertEquals(60 * MB, a.to(), "the slow one's part, though worker 0 has more left");
        double share = (a.to() - a.from()) / (double) (19 * MB);
        assertTrue(share > 0.85 && share < 0.95, "nine times as fast: " + share);
        checkInvariants(p);
    }

    // ---- Randomized simulation ----------------------------------------------------------------

    /// 一个模拟 worker 的状态：它在哪、claim 了什么、准备提交到哪。
    private static final class Sim {
        @Nullable Long pos;
        @Nullable Pending pending;
        @Nullable Long after;
    }

    /// 一对已 claim 未提交的字节。
    private record Pending(long pos, long n) {
    }

    /// 提交一个 worker 挂起的写入。
    private static void commit(Sim s, SegmentPlanner p, int w) {
        Pending pending = s.pending;
        if (pending != null) {
            s.pending = null;
            s.pos = pending.pos() + pending.n();
            Long end = p.commit(w, pending.pos() + pending.n());
            if (end != null) {
                s.after = end;
                s.pos = null;
            }
        }
    }

    /// 给 worker `w` 要一份活。
    private static void assign(Sim s, SegmentPlanner p, int w) {
        commit(s, p, w);
        Long after = s.after;
        s.after = null;
        Assignment a = p.assign(w, after);
        s.pos = a != null ? a.from() : null;
    }

    /// claim 并记下挂起的写入。
    private static void claimAndRecord(boolean[] written, Sim s, SegmentPlanner p, int w, long n) {
        if (s.pos == null || s.pending != null)
            return;
        Claim claim = p.claim(w, s.pos, n);
        if (claim instanceof Claim.Granted granted) {
            write(written, s.pos, granted.count());
            s.pending = new Pending(s.pos, granted.count());
        } else {
            s.pos = null;
        }
    }

    /// 写 `n` 字节并检查没有字节被写两次。
    private static void write(boolean[] written, long from, long n) {
        for (long b = from; b < from + n; b++) {
            assertFalse(written[(int) b], "byte " + b + " written twice");
            written[(int) b] = true;
        }
    }

    /// 应用一个随机操作。
    private static void apply(boolean[] written, Sim[] workers, SegmentPlanner p, Random random) {
        int w = random.nextInt(workers.length);
        switch (random.nextInt(4)) {
            case 0 -> assign(workers[w], p, w);
            case 1 -> claimAndRecord(written, workers[w], p, w, 1 + random.nextInt(5000));
            case 2 -> commit(workers[w], p, w);
            default -> {
                // Release: a failed write — the claimed bytes never reached disk.
                Pending pending = workers[w].pending;
                if (pending != null) {
                    workers[w].pending = null;
                    for (long b = pending.pos(); b < pending.pos() + pending.n(); b++)
                        written[(int) b] = false;
                }
                p.release(w);
                workers[w] = new Sim();
            }
        }
    }

    /// 反复提交与再分配，直到完成。
    private static void finish(boolean[] written, Sim[] workers, SegmentPlanner p) {
        for (int i = 0; i < 100_000; i++) {
            if (p.isComplete())
                break;
            for (int w = 0; w < workers.length; w++) {
                Sim s = workers[w];
                commit(s, p, w);
                if (s.pos == null)
                    assign(s, p, w);
                claimAndRecord(written, s, p, w, 4096);
                commit(s, p, w);
            }
        }
    }

    /// 随机模拟：任意交错的操作下，每个字节恰好被写一次，且最终全部完成。
    /// 移植自 MDM 的 proptest。
    @Test
    void randomWorkersWriteEveryByteExactlyOnce() {
        Random random = new Random(20261226L);
        for (int trial = 0; trial < 200; trial++) {
            long size = 1 + random.nextInt(60_000);
            long minSplit = 1 + random.nextInt(3_000);
            SegmentPlanner p = new SegmentPlanner(size, minSplit, System::nanoTime);
            boolean[] written = new boolean[(int) size];
            Sim[] workers = new Sim[8];
            for (int i = 0; i < workers.length; i++)
                workers[i] = new Sim();

            int ops = random.nextInt(300);
            for (int i = 0; i < ops; i++) {
                apply(written, workers, p, random);
                checkInvariants(p);
            }
            finish(written, workers, p);
            assertTrue(p.isComplete(), "stuck");
            for (boolean b : written)
                assertTrue(b, "every byte written");
            assertEquals(size, p.downloaded());
        }
    }
}
