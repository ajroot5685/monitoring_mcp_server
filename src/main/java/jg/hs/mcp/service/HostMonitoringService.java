package jg.hs.mcp.service;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import jg.hs.mcp.client.PrometheusClient;
import jg.hs.mcp.model.DiagnosticModels;
import jg.hs.mcp.model.PrometheusModels;
import jg.hs.mcp.util.TimeUtils;
import org.springframework.stereotype.Service;
import org.springframework.util.StringUtils;
import reactor.core.publisher.Mono;

@Service
public class HostMonitoringService {

    private static final double BYTES_PER_GB = 1024.0 * 1024.0 * 1024.0;
    private static final String VIRTUAL_FS_REGEX = "tmpfs|fuse.*|squashfs|vfat|overlay|nsfs|ramfs|proc|sysfs|cgroup.*";

    private final PrometheusClient prometheusClient;

    public HostMonitoringService(PrometheusClient prometheusClient) {
        this.prometheusClient = prometheusClient;
    }

    public Mono<DiagnosticModels.HostOverviewResult> getHostOverview(String instance, String window) {
        String w;
        try {
            w = TimeUtils.sanitizePromQlWindow(window, "5m");
        } catch (IllegalArgumentException e) {
            return Mono.just(new DiagnosticModels.HostOverviewResult(window, List.of(), List.of(e.getMessage())));
        }

        String instFilter = StringUtils.hasText(instance)
                ? "instance=~\".*" + TimeUtils.escapePromQlRegexLiteral(instance.trim()) + ".*\""
                : "";
        String selector = instFilter.isEmpty() ? "" : "{" + instFilter + "}";
        String extraComma = instFilter.isEmpty() ? "" : "," + instFilter;

        Mono<PrometheusModels.InstantQueryResult> cpuMono = prometheusClient.query(
                "100 - (avg by (instance) (rate(node_cpu_seconds_total{mode=\"idle\"" + extraComma + "}[" + w
                        + "])) * 100)",
                null);
        Mono<PrometheusModels.InstantQueryResult> load1Mono = prometheusClient.query(
                "node_load1" + selector, null);
        Mono<PrometheusModels.InstantQueryResult> load5Mono = prometheusClient.query(
                "node_load5" + selector, null);
        Mono<PrometheusModels.InstantQueryResult> load15Mono = prometheusClient.query(
                "node_load15" + selector, null);
        Mono<PrometheusModels.InstantQueryResult> memTotalMono = prometheusClient.query(
                "node_memory_MemTotal_bytes" + selector, null);
        Mono<PrometheusModels.InstantQueryResult> memAvailMono = prometheusClient.query(
                "node_memory_MemAvailable_bytes" + selector, null);
        Mono<PrometheusModels.InstantQueryResult> uptimeMono = prometheusClient.query(
                "time() - node_boot_time_seconds" + selector, null);
        Mono<PrometheusModels.InstantQueryResult> netRxMono = prometheusClient.query(
                "sum by (instance) (rate(node_network_receive_bytes_total{device!=\"lo\"" + extraComma + "}[" + w
                        + "]))",
                null);
        Mono<PrometheusModels.InstantQueryResult> netTxMono = prometheusClient.query(
                "sum by (instance) (rate(node_network_transmit_bytes_total{device!=\"lo\"" + extraComma + "}[" + w
                        + "]))",
                null);
        Mono<PrometheusModels.InstantQueryResult> diskIoMono = prometheusClient.query(
                "max by (instance) (rate(node_disk_io_time_seconds_total" + selector + "[" + w + "])) * 100",
                null);
        Mono<PrometheusModels.InstantQueryResult> fsSizeMono = prometheusClient.query(
                "node_filesystem_size_bytes{fstype!~\"" + VIRTUAL_FS_REGEX + "\"" + extraComma + "}", null);
        Mono<PrometheusModels.InstantQueryResult> fsAvailMono = prometheusClient.query(
                "node_filesystem_avail_bytes{fstype!~\"" + VIRTUAL_FS_REGEX + "\"" + extraComma + "}", null);

        return Mono.zip(
                List.of(cpuMono, load1Mono, load5Mono, load15Mono, memTotalMono, memAvailMono,
                        uptimeMono, netRxMono, netTxMono, diskIoMono, fsSizeMono, fsAvailMono),
                results -> buildResult(w, results));
    }

    private DiagnosticModels.HostOverviewResult buildResult(String window, Object[] raw) {
        PrometheusModels.InstantQueryResult cpu = (PrometheusModels.InstantQueryResult) raw[0];
        PrometheusModels.InstantQueryResult load1 = (PrometheusModels.InstantQueryResult) raw[1];
        PrometheusModels.InstantQueryResult load5 = (PrometheusModels.InstantQueryResult) raw[2];
        PrometheusModels.InstantQueryResult load15 = (PrometheusModels.InstantQueryResult) raw[3];
        PrometheusModels.InstantQueryResult memTotal = (PrometheusModels.InstantQueryResult) raw[4];
        PrometheusModels.InstantQueryResult memAvail = (PrometheusModels.InstantQueryResult) raw[5];
        PrometheusModels.InstantQueryResult uptime = (PrometheusModels.InstantQueryResult) raw[6];
        PrometheusModels.InstantQueryResult netRx = (PrometheusModels.InstantQueryResult) raw[7];
        PrometheusModels.InstantQueryResult netTx = (PrometheusModels.InstantQueryResult) raw[8];
        PrometheusModels.InstantQueryResult diskIo = (PrometheusModels.InstantQueryResult) raw[9];
        PrometheusModels.InstantQueryResult fsSize = (PrometheusModels.InstantQueryResult) raw[10];
        PrometheusModels.InstantQueryResult fsAvail = (PrometheusModels.InstantQueryResult) raw[11];

        List<String> warnings = new ArrayList<>();
        collectErrors(warnings, cpu, load1, load5, load15, memTotal, memAvail,
                uptime, netRx, netTx, diskIo, fsSize, fsAvail);

        Map<String, Double> cpuMap = byInstance(cpu);
        Map<String, Double> load1Map = byInstance(load1);
        Map<String, Double> load5Map = byInstance(load5);
        Map<String, Double> load15Map = byInstance(load15);
        Map<String, Double> memTotalMap = byInstance(memTotal);
        Map<String, Double> memAvailMap = byInstance(memAvail);
        Map<String, Double> uptimeMap = byInstance(uptime);
        Map<String, Double> netRxMap = byInstance(netRx);
        Map<String, Double> netTxMap = byInstance(netTx);
        Map<String, Double> diskIoMap = byInstance(diskIo);

        Set<String> instances = new TreeSet<>();
        instances.addAll(cpuMap.keySet());
        instances.addAll(load1Map.keySet());
        instances.addAll(memTotalMap.keySet());
        instances.addAll(uptimeMap.keySet());

        Map<String, Map<String, FsMetric>> fsByInstance = buildFilesystems(fsSize, fsAvail);
        instances.addAll(fsByInstance.keySet());

        List<DiagnosticModels.HostSnapshot> snapshots = new ArrayList<>();
        for (String inst : instances) {
            Double totalBytes = memTotalMap.get(inst);
            Double availBytes = memAvailMap.get(inst);
            Double totalGb = totalBytes != null ? round2(totalBytes / BYTES_PER_GB) : null;
            Double availGb = availBytes != null ? round2(availBytes / BYTES_PER_GB) : null;
            Double usedGb = (totalBytes != null && availBytes != null)
                    ? round2((totalBytes - availBytes) / BYTES_PER_GB)
                    : null;
            Double memPct = (totalBytes != null && availBytes != null && totalBytes > 0)
                    ? round2(((totalBytes - availBytes) / totalBytes) * 100.0)
                    : null;
            Double uptimeSec = uptimeMap.get(inst);

            List<DiagnosticModels.FilesystemUsage> fsList = fsByInstance.getOrDefault(inst, Map.of()).values().stream()
                    .map(this::toFilesystemUsage)
                    .sorted(Comparator.comparing(DiagnosticModels.FilesystemUsage::mountpoint))
                    .toList();

            snapshots.add(new DiagnosticModels.HostSnapshot(
                    inst,
                    roundOrNull(cpuMap.get(inst)),
                    roundOrNull(load1Map.get(inst)),
                    roundOrNull(load5Map.get(inst)),
                    roundOrNull(load15Map.get(inst)),
                    totalGb,
                    usedGb,
                    memPct,
                    availGb,
                    uptimeSec != null ? round2(uptimeSec / 3600.0) : null,
                    roundOrNull(netRxMap.get(inst)),
                    roundOrNull(netTxMap.get(inst)),
                    roundOrNull(diskIoMap.get(inst)),
                    fsList));
        }

        if (snapshots.isEmpty() && warnings.isEmpty()) {
            warnings.add(
                    "No node-exporter metrics found in Prometheus. Check list_scrape_targets to verify node-exporter is scraped.");
        }
        return new DiagnosticModels.HostOverviewResult(window, snapshots, warnings);
    }

    private Map<String, Map<String, FsMetric>> buildFilesystems(
            PrometheusModels.InstantQueryResult fsSize,
            PrometheusModels.InstantQueryResult fsAvail) {
        Map<String, Map<String, FsMetric>> result = new LinkedHashMap<>();
        for (PrometheusModels.InstantSample s : fsSize.samples()) {
            String inst = s.labels().getOrDefault("instance", "unknown");
            String mount = s.labels().getOrDefault("mountpoint", "");
            String fstype = s.labels().getOrDefault("fstype", "");
            if (mount.isEmpty() || s.value() == null || s.value() <= 0) {
                continue;
            }
            result.computeIfAbsent(inst, k -> new LinkedHashMap<>())
                    .computeIfAbsent(mount, m -> new FsMetric(mount, fstype)).totalBytes = s.value();
        }
        for (PrometheusModels.InstantSample s : fsAvail.samples()) {
            String inst = s.labels().getOrDefault("instance", "unknown");
            String mount = s.labels().getOrDefault("mountpoint", "");
            if (mount.isEmpty() || s.value() == null) {
                continue;
            }
            Map<String, FsMetric> mounts = result.get(inst);
            if (mounts != null) {
                FsMetric existing = mounts.get(mount);
                if (existing != null) {
                    existing.availBytes = s.value();
                }
            }
        }
        return result;
    }

    private DiagnosticModels.FilesystemUsage toFilesystemUsage(FsMetric m) {
        Double totalGb = m.totalBytes != null ? round2(m.totalBytes / BYTES_PER_GB) : null;
        Double availGb = m.availBytes != null ? round2(m.availBytes / BYTES_PER_GB) : null;
        Double usedGb = (m.totalBytes != null && m.availBytes != null)
                ? round2((m.totalBytes - m.availBytes) / BYTES_PER_GB)
                : null;
        Double pct = (m.totalBytes != null && m.availBytes != null && m.totalBytes > 0)
                ? round2(((m.totalBytes - m.availBytes) / m.totalBytes) * 100.0)
                : null;
        return new DiagnosticModels.FilesystemUsage(m.mountpoint, m.fstype, totalGb, usedGb, availGb, pct);
    }

    private Map<String, Double> byInstance(PrometheusModels.InstantQueryResult result) {
        Map<String, Double> map = new LinkedHashMap<>();
        if (result != null && result.error() == null) {
            for (PrometheusModels.InstantSample sample : result.samples()) {
                String inst = sample.labels().getOrDefault("instance", "unknown");
                if (sample.value() != null) {
                    map.put(inst, sample.value());
                }
            }
        }
        return map;
    }

    private void collectErrors(List<String> warnings, PrometheusModels.InstantQueryResult... results) {
        for (PrometheusModels.InstantQueryResult result : results) {
            if (result != null && result.error() != null && !warnings.contains(result.error())) {
                warnings.add(result.error());
            }
        }
    }

    private Double roundOrNull(Double val) {
        return val == null ? null : round2(val);
    }

    private double round2(double value) {
        return Math.round(value * 100.0) / 100.0;
    }

    private static final class FsMetric {
        final String mountpoint;
        final String fstype;
        Double totalBytes;
        Double availBytes;

        FsMetric(String mountpoint, String fstype) {
            this.mountpoint = mountpoint;
            this.fstype = fstype;
        }
    }
}