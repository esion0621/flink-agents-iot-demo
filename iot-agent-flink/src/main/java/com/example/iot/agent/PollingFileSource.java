package com.example.iot.agent;

import org.apache.flink.streaming.api.functions.source.RichSourceFunction;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.RandomAccessFile;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.HashSet;
import java.util.Set;

/**
 * 轮询式文件数据源。
 * <p>
 * 替代 Flink FileSource 的 monitorContinuously（对空文件启动后追加检测不可靠），
 * 每 2 秒轮询目标文件，读取新增行并 emit。使用 hash 去重，避免重复处理。
 */
public class PollingFileSource extends RichSourceFunction<String> {

    private static final Logger LOG = LoggerFactory.getLogger(PollingFileSource.class);
    private static final long serialVersionUID = 1L;

    private final String filePath;
    private final long pollIntervalMs;
    private volatile boolean running = true;
    private transient long lastPosition;
    private transient Set<Integer> seenHashes;

    public PollingFileSource(String filePath) {
        this(filePath, 2000);
    }

    public PollingFileSource(String filePath, long pollIntervalMs) {
        this.filePath = filePath;
        this.pollIntervalMs = pollIntervalMs;
    }

    @Override
    public void open(org.apache.flink.configuration.Configuration parameters) throws Exception {
        super.open(parameters);
        // 确保文件存在
        java.nio.file.Path path = Paths.get(filePath);
        if (Files.notExists(path)) {
            Files.createDirectories(path.getParent());
            Files.createFile(path);
        }
        this.lastPosition = 0;
        this.seenHashes = new HashSet<>();
        LOG.info("PollingFileSource started, watching: {}", filePath);
    }

    @Override
    public void run(SourceContext<String> ctx) throws Exception {
        while (running) {
            try {
                readNewLines(ctx);
            } catch (Exception e) {
                LOG.warn("Polling read error: {}", e.getMessage());
            }
            Thread.sleep(pollIntervalMs);
        }
    }

    @Override
    public void cancel() {
        running = false;
    }

    /** 从上次位置读取新增行 */
    private void readNewLines(SourceContext<String> ctx) throws Exception {
        java.nio.file.Path path = Paths.get(filePath);
        if (Files.notExists(path) || Files.size(path) == 0) return;

        try (RandomAccessFile raf = new RandomAccessFile(path.toFile(), "r")) {
            long fileLen = raf.length();
            if (fileLen <= lastPosition) {
                // 文件被截断（被清空了），从头开始
                if (fileLen == 0) {
                    lastPosition = 0;
                    seenHashes.clear();
                    return;
                }
                return; // 没有新数据
            }

            raf.seek(lastPosition);
            String line;
            while ((line = raf.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;

                // hash 去重
                int hash = line.hashCode();
                if (seenHashes.add(hash)) {
                    synchronized (ctx.getCheckpointLock()) {
                        ctx.collect(line);
                    }
                    LOG.debug("PollingFileSource emitted line: {}",
                            line.length() > 50 ? line.substring(0, 50) + "..." : line);
                }
            }
            lastPosition = raf.getFilePointer();
        }
    }
}

