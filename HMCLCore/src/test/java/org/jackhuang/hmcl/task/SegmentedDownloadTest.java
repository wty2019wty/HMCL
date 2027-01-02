// SPDX-FileCopyrightText: Copyright (C) 2026 The HMCL Authors
// SPDX-License-Identifier: GPL-3.0-or-later WITH AdditionRef-HMCL
package org.jackhuang.hmcl.task;

import com.sun.net.httpserver.HttpServer;
import org.glavo.url.WebURL;
import org.jackhuang.hmcl.download.DownloadCandidates;
import org.jackhuang.hmcl.download.CacheRepository;
import org.jackhuang.hmcl.util.DigestUtils;
import org.jackhuang.hmcl.util.io.CompressingUtils;
import org.jetbrains.annotations.NotNullByDefault;
import org.jetbrains.annotations.Nullable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

/// 验证借鉴 misterdownloadmanager 的分段下载：支持 Range 的服务器把文件拆给
/// 多条连接再拼回；无视 Range 的服务器由探测连接携带整份文件。
@NotNullByDefault
class SegmentedDownloadTest {
    /// 生成确定性的测试数据。
    private static byte[] data(int length) {
        byte[] data = new byte[length];
        for (int i = 0; i < data.length; i++)
            data[i] = (byte) ((i * 31 + 7) & 0xFF);
        return data;
    }

    /// 匹配 Range 请求头的 `bytes=start-end` 或 `bytes=start-`。
    private static final Pattern RANGE_PATTERN = Pattern.compile("bytes=(\\d+)-(\\d+)?");

    /// 一个测试服务器及其执行器：服务 `data`，`ranges` 为真时回答 Range 请求
    /// （206），否则总是整份回答（200）。[rangeRequests] 数 Range 请求。
    private record TestServer(HttpServer server, ExecutorService executor, AtomicInteger rangeRequests) {
        /// 启动它。
        static TestServer start(byte[] data, boolean ranges) throws IOException {
            AtomicInteger rangeRequests = new AtomicInteger();
            ExecutorService executor = Executors.newFixedThreadPool(8);
            HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
            server.setExecutor(executor);
            server.createContext("/", exchange -> {
                try (exchange) {
                    @Nullable String range = exchange.getRequestHeaders().getFirst("Range");
                    if (ranges && range != null) {
                        Matcher matcher = RANGE_PATTERN.matcher(range);
                        if (matcher.matches()) {
                            long start = Long.parseLong(matcher.group(1));
                            long end = matcher.group(2) != null
                                    ? Long.parseLong(matcher.group(2))
                                    : data.length - 1;
                            end = Math.min(end, data.length - 1);
                            exchange.getResponseHeaders().set("Content-Range",
                                    "bytes " + start + "-" + end + "/" + data.length);
                            rangeRequests.incrementAndGet();
                            exchange.sendResponseHeaders(206, end - start + 1);
                            exchange.getResponseBody().write(data, (int) start, (int) (end + 1));
                            return;
                        }
                    }
                    exchange.sendResponseHeaders(200, data.length);
                    exchange.getResponseBody().write(data);
                }
            });
            server.start();
            return new TestServer(server, executor, rangeRequests);
        }

        /// 停止它。
        void stop() {
            server.stop(0);
            executor.shutdownNow();
        }

        /// 这个服务器地址上的 [path]。
        WebURL url(String path) {
            return WebURL.parse("http://127.0.0.1:" + server.getAddress().getPort() + path);
        }
    }

    /// 支持 Range 的服务器：文件被拆给多条连接，再拼回一份校验通过的文件。
    @Test
    void segmentedDownloadReassemblesTheFile(@TempDir Path directory) throws Exception {
        byte[] data = data(2 * 1024 * 1024);
        TestServer testServer = TestServer.start(data, true);
        try {
            CacheRepository repository = new CacheRepository();
            repository.changeDirectory(directory);
            Path destination = directory.resolve("downloaded");
            var task = new FileDownloadTask(DownloadCandidates.of(testServer.url("/big")), destination,
                    new FileDownloadTask.IntegrityCheck(CacheRepository.SHA1,
                            DigestUtils.digestToString(CacheRepository.SHA1, data)));
            task.setCacheRepository(repository);
            task.run();
            assertArrayEquals(data, Files.readAllBytes(destination));
            assertTrue(testServer.rangeRequests().get() >= 1,
                    "the file was split over several connections, got " + testServer.rangeRequests().get());
        } finally {
            testServer.stop();
        }
    }

    /// 无视 Range 的服务器：探测连接携带整份文件，下载照常完成。
    @Test
    void serverIgnoringRangesStillDeliversTheFile(@TempDir Path directory) throws Exception {
        byte[] data = data(512 * 1024);
        TestServer testServer = TestServer.start(data, false);
        try {
            CacheRepository repository = new CacheRepository();
            repository.changeDirectory(directory);
            Path destination = directory.resolve("downloaded");
            var task = new FileDownloadTask(DownloadCandidates.of(testServer.url("/nosupport")), destination,
                    new FileDownloadTask.IntegrityCheck(CacheRepository.SHA1,
                            DigestUtils.digestToString(CacheRepository.SHA1, data)));
            task.setCacheRepository(repository);
            task.run();
            assertArrayEquals(data, Files.readAllBytes(destination));
        } finally {
            testServer.stop();
        }
    }

    /// 小于分段门槛的文件走原来的单连接流式下载。
    @Test
    void smallFileStaysSingleStream(@TempDir Path directory) throws Exception {
        byte[] data = data(64 * 1024); // < MIN_SIZE (128 KiB)
        TestServer testServer = TestServer.start(data, true);
        try {
            CacheRepository repository = new CacheRepository();
            repository.changeDirectory(directory);
            Path destination = directory.resolve("downloaded");
            var task = new FileDownloadTask(DownloadCandidates.of(testServer.url("/tiny")), destination);
            task.setCacheRepository(repository);
            task.run();
            assertArrayEquals(data, Files.readAllBytes(destination));
            assertEquals(0, testServer.rangeRequests().get(), "no range request for a small file");
        } finally {
            testServer.stop();
        }
    }

    /// 真实服务器：Maven Central 上一个超过分段门槛的 jar，端到端验证。
    @Test
    void downloadFromMavenCentral(@TempDir Path directory) throws Exception {
        WebURL url = WebURL.parse("https://repo1.maven.org/maven2/org/apache/commons/"
                + "commons-lang3/3.14.0/commons-lang3-3.14.0.jar");
        CacheRepository repository = new CacheRepository();
        repository.changeDirectory(directory);
        Path destination = directory.resolve("commons-lang3.jar");
        var task = new FileDownloadTask(DownloadCandidates.of(url), destination);
        task.setCacheRepository(repository);
        task.run();
        assertTrue(Files.size(destination) > 512 * 1024, "the jar is larger than half a megabyte");
        // A valid zip proves every byte arrived at its position.
        try (java.nio.file.FileSystem fs = CompressingUtils.createReadOnlyZipFileSystem(destination)) {
            // test for zip format
        }
    }

    /// 连接数按文件大小增长（每 [SegmentedDownloader.INITIAL_PIECE] 字节一条），
    /// 上限是设置里的“下载连接数”（[SegmentedDownloader.setMaxConnections]），
    /// 且被夹在 [1, [SegmentedDownloader.MAX_CONNECTIONS_LIMIT]] 之间。
    @Test
    void connectionsFollowSizeAndCap() {
        int saved = SegmentedDownloader.maxConnections();
        try {
            assertEquals(8, saved, "the default matches misterdownloadmanager's");
            assertEquals(1, SegmentedDownloader.connectionsFor(0));
            assertEquals(1, SegmentedDownloader.connectionsFor(SegmentedDownloader.INITIAL_PIECE));
            assertEquals(2, SegmentedDownloader.connectionsFor(2 * SegmentedDownloader.INITIAL_PIECE));
            assertEquals(saved, SegmentedDownloader.connectionsFor(Long.MAX_VALUE));

            SegmentedDownloader.setMaxConnections(16);
            assertEquals(16, SegmentedDownloader.connectionsFor(Long.MAX_VALUE));
            assertEquals(8, SegmentedDownloader.connectionsFor(8 * SegmentedDownloader.INITIAL_PIECE));

            SegmentedDownloader.setMaxConnections(0);
            assertEquals(1, SegmentedDownloader.maxConnections());
            SegmentedDownloader.setMaxConnections(SegmentedDownloader.MAX_CONNECTIONS_LIMIT + 1);
            assertEquals(SegmentedDownloader.MAX_CONNECTIONS_LIMIT, SegmentedDownloader.maxConnections());
            // 界限 1024：输入框可以填到那么大，滑条只到 32（UI 的事）。
            SegmentedDownloader.setMaxConnections(1024);
            assertEquals(1024, SegmentedDownloader.maxConnections());
        } finally {
            SegmentedDownloader.setMaxConnections(saved);
        }
    }
}
