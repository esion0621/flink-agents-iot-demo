package com.example.web.service;

import com.example.web.websocket.DiagnosisWebSocketHandler;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.nio.file.*;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

/**
 * 轮询式文件扫描服务 —— 每 2 秒扫描 diagnosis_out 目录树，发现新行通过 WebSocket 推送。
 * 注意：Flink FileSink 会把文件写到日期子目录中（如 diagnosis_out/2026-07-07--17/part-0-0），
 * 所以必须递归扫描，不能用单层 WatchService。
 */
@Service
public class FileWatchService {

    private static final Logger LOG = LoggerFactory.getLogger(FileWatchService.class);

    // 共享数据目录 — 如果项目放在其他目录，修改为实际路径
    private static final Path OUTPUT_DIR = Paths.get("/home/flink/flink-agents-demo/iot-agent-data/diagnosis_out");

    private final DiagnosisWebSocketHandler webSocketHandler;
    private final Set<String> seenLines = new HashSet<>();

    public FileWatchService(DiagnosisWebSocketHandler webSocketHandler) {
        this.webSocketHandler = webSocketHandler;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void startWatching() {
        try {
            Files.createDirectories(OUTPUT_DIR);
        } catch (IOException e) {
            LOG.error("Cannot create output directory: {}", OUTPUT_DIR, e);
            return;
        }

        LOG.info("FileWatchService started (polling mode), watching: {}", OUTPUT_DIR);

        Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "file-watch-poll");
            t.setDaemon(true);
            return t;
        }).scheduleWithFixedDelay(this::scanDirectoryTree, 2, 2, TimeUnit.SECONDS);
    }

    /** 递归扫描 diagnosis_out 下所有文件，读取新行并推送 */
    private void scanDirectoryTree() {
        try (Stream<Path> files = Files.walk(OUTPUT_DIR)) {
            files.filter(Files::isRegularFile)
                 .filter(p -> {
                     String name = p.getFileName().toString();
                     // 跳过隐藏文件、临时文件（Flink 写入过程中的中间文件）
                     return !name.startsWith(".") && !name.endsWith(".tmp")
                            && !name.endsWith(".inprogress") && !name.startsWith("_");
                 })
                 .forEach(this::readNewLines);
        } catch (IOException e) {
            LOG.warn("Directory scan failed: {}", e.getMessage());
        }
    }

    /** 读取文件中的新行并推送 */
    private void readNewLines(Path file) {
        try {
            if (Files.size(file) == 0) return;

            Files.lines(file).forEach(line -> {
                line = line.trim();
                if (line.isEmpty()) return;

                // 用 hash 去重，避免重复推送
                String hash = String.valueOf(line.hashCode());
                if (!seenLines.contains(hash)) {
                    seenLines.add(hash);
                    LOG.info("New diagnosis pushed: first 100 chars = {}",
                            line.length() > 100 ? line.substring(0, 100) + "..." : line);
                    webSocketHandler.broadcast(line);
                }
            });
        } catch (IOException e) {
            LOG.warn("Failed to read file: {}", file, e);
        }
    }
}

