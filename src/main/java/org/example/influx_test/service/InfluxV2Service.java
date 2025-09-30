package org.example.influx_test.service;

import com.influxdb.client.*;
import com.influxdb.client.domain.InfluxQLQuery;
import com.influxdb.client.domain.WritePrecision;
import com.influxdb.client.write.Point;
import com.influxdb.client.write.events.BackpressureEvent;
import com.influxdb.client.write.events.WriteErrorEvent;
import com.influxdb.client.write.events.WriteSuccessEvent;
import com.influxdb.query.FluxRecord;
import com.influxdb.query.FluxTable;
import com.influxdb.query.InfluxQLQueryResult;
import lombok.extern.slf4j.Slf4j;
import org.example.influx_test.model.EssResult;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.io.FileWriter;
import java.io.IOException;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
@Slf4j

public class InfluxV2Service {

    private final InfluxDBClient client;
    private WriteApi writeApi;
    private final QueryApi queryApi;
    private final InfluxQLQueryApi influxQLQueryApi;
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final Random random = new Random();

    public InfluxV2Service(@Value("${server.ip}") String SERVER,
                           @Value("${token.influx.v2}") String TOKEN) {
        String org = "default";
        String bucket = "ess_raw";
        String url = SERVER + ":8086";

        InfluxDBClientOptions opts = InfluxDBClientOptions.builder()
                .url(url)
                .org(org)                         // 실제 org
                .bucket(bucket)              // DB/RP 매핑된 버킷 표기
                .authenticateToken(TOKEN.toCharArray()) // ★ 토큰 인증 (username/password 아님)
                .build();
        this.client = InfluxDBClientFactory.create(opts);
        this.queryApi = client.getQueryApi();
        this.influxQLQueryApi = client.getInfluxQLQueryApi();
    }

    public void write() {
        WriteOptions writeOptions = WriteOptions.builder()
                .batchSize(10_000)          // 10,000건 쌓이면 전송
                .flushInterval(1000)      // 1초마다 자동 플러시
                .jitterInterval(50)      // 지터(부하분산)
                .retryInterval(5_000)     // 실패시 5초 간격 재시도
                .bufferLimit(200_000)      // 내부 큐 최대
                .build();
        this.writeApi = client.makeWriteApi(writeOptions);

        // 이벤트 콜백(선택)
        this.writeApi.listenEvents(WriteSuccessEvent.class, e ->
                log.info("WriteSuccessEvent : {}", e.getLineProtocol().length()));
        this.writeApi.listenEvents(WriteErrorEvent.class, e ->
            log.info("WriteErrorEvent : {}", e.getThrowable().getMessage()));
        this.writeApi.listenEvents(BackpressureEvent.class, e ->
                log.info("BackpressureEvent : {}", e.getReason()));

        running.set(true);
        log.info("=== ESS Data Async Generator Started ===");

        while(running.get()) {
            generateBatch();
        }
    }

    private void generateLoop() {
        log.info("=== ESS Data Generator Started ===");
        try {
            while (running.get()) {
                Instant time = Instant.now();

                for (int ess = 1; ess <= 3; ess++) {
                    String essId = "ESS-" + ess;
                    String siteId = "Site-" + (ess % 2 + 1);

                    double soc = 40 + random.nextDouble() * 60;
                    double health = 80 + random.nextDouble() * 20;
                    double voltage = 350 + random.nextDouble() * 20;
                    double current = -50 + random.nextDouble() * 100;
                    double temperature = 20 + random.nextDouble() * 25;

                    String status = random.nextBoolean() ? "CHG" : "DISCHG";
                    boolean alarm = random.nextDouble() < 0.1;

                    Point point = Point.measurement("ess_data")
                            .addTag("ess_id", essId)
                            .addTag("site_id", siteId)
                            .addField("soc", soc)
                            .addField("health", health)
                            .addField("voltage", voltage)
                            .addField("current", current)
                            .addField("temperature", temperature)
                            .addField("status", status)
                            .addField("alarm", alarm)
                            .time(time, WritePrecision.S);

                    client.getWriteApiBlocking().writePoint(point);
                }

                // 1초마다 생성
                Thread.sleep(1000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            log.warn("Generator interrupted");
        } finally {
            log.info("=== ESS Data Generator Stopped ===");
        }
    }

    private void generateBatch() {
        if (!running.get()) return;

        List<Point> batch = new ArrayList<>();

        for (int ess = 1; ess <= 3; ess++) {
            String essId = "ESS-" + ess;
            String siteId = "Site-" + (ess % 2 + 1);

            double soc = 40 + random.nextDouble() * 60;
            double health = 80 + random.nextDouble() * 20;
            double voltage = 350 + random.nextDouble() * 20;
            double current = -50 + random.nextDouble() * 100;
            double temperature = 20 + random.nextDouble() * 25;

            String status = random.nextBoolean() ? "CHG" : "DISCHG";
            boolean alarm = random.nextDouble() < 0.1;

            Point point = Point.measurement("ess_data")
                    .addTag("ess_id", essId)
                    .addTag("site_id", siteId)
                    .addField("soc", soc)
                    .addField("health", health)
                    .addField("voltage", voltage)
                    .addField("current", current)
                    .addField("temperature", temperature)
                    .addField("status", status)
                    .addField("alarm", alarm)
                    .time(Instant.now(), WritePrecision.S);

            batch.add(point);
        }

        // 비동기 배치 전송
        writeApi.writePoints(batch);
    }

    public List<?> getDataByFluxRawData() {

        String q = """
                from(bucket: "ess_raw")
                  |> range(start: 2025-09-17T05:00:00Z, stop: 2025-09-17T08:00:00Z)
                  |> filter(fn: (r) => r["_measurement"] == "ess_data")
                  |> filter(fn: (r) => r["_field"] == "current" or r["_field"] == "soc")
                  |> filter(fn: (r) => r["ess_id"] == "ESS-1")
                  |> filter(fn: (r) => r["site_id"] == "Site-2")""";
        List<FluxTable> raw = queryApi.query(q, "default");
        List<FluxRecord> records = raw.stream().flatMap(table -> table.getRecords().stream()).toList();
        log.info("Records: {}", records);
        records.getFirst().getValues().get("_time");
        records.getFirst().getValues().get("ess_id");


        return records;
    }

    public List<EssResult> getDataByFluxSql() throws IOException {

        String queryStr = """
                            SELECT * FROM ess_data
                            WHERE time >= '2025-09-17T05:00:00Z' AND time < '2025-09-17T08:00:00Z'
                              AND ess_id = 'ESS-1'
                              AND site_id = 'Site-2'
                          """;
        InfluxQLQuery query = new InfluxQLQuery(queryStr, "ess_raw");
        query.setRetentionPolicy("autogen");
        InfluxQLQueryResult result = influxQLQueryApi.query(query);
        log.info("Result: {}", result);
        if(result.getResults().isEmpty() || result.getResults().getFirst().getSeries().isEmpty()) {
            log.info("뭔가 비었다");
            return new ArrayList<>();
        }

        List<EssResult> resultList = new ArrayList<>();
        Map<String, Integer> columns = result.getResults().getFirst().getSeries().getFirst().getColumns();
        result.getResults().getFirst().getSeries().getFirst().getValues().forEach(i -> {
            Object[] values = i.getValues();
            EssResult essResult = new EssResult(columns, values);
            resultList.add(essResult);
        });

        exportToCsv(resultList);
        return resultList;

    }

    public List<EssResult> getDataByAgg1m() throws IOException {

        String queryStr = """
                            SELECT * FROM ess_data
                            WHERE time >= '2025-09-17T05:00:00Z' AND time < '2025-09-17T08:00:00Z'
                              AND ess_id = 'ESS-1'
                              AND site_id = 'Site-2'
                          """;
        InfluxQLQuery query = new InfluxQLQuery(queryStr, "ess_1m_agg");
        query.setRetentionPolicy("autogen");
        InfluxQLQueryResult result = influxQLQueryApi.query(query);
        log.info("Result: {}", result);
        if(result.getResults().isEmpty() || result.getResults().getFirst().getSeries().isEmpty()) {
            log.info("뭔가 비었다");
            return new ArrayList<>();
        }

        List<EssResult> resultList = new ArrayList<>();
        Map<String, Integer> columns = result.getResults().getFirst().getSeries().getFirst().getColumns();
        result.getResults().getFirst().getSeries().getFirst().getValues().forEach(i -> {
            Object[] values = i.getValues();
            EssResult essResult = new EssResult(columns, values);
            resultList.add(essResult);
        });

        exportToCsv(resultList);
        return resultList;

    }

    public void exportToCsv(List<EssResult> resultList) throws IOException {
        String filePath = "C:\\Users\\pooh1\\Downloads\\" + LocalDateTime.now().toEpochSecond(ZoneOffset.UTC) + ".csv";
        try (FileWriter writer = new FileWriter(filePath)) {
            // CSV 헤더 작성
            writer.append("time,alarm,current,ess_id,health,site_id,soc,status,temperature,voltage\n");

            for (EssResult dto : resultList) {
                writer.append(dto.getTime() != null ? dto.getTime().toString() : "").append(",")
                        .append(dto.getAlarm() != null ? dto.getAlarm().toString() : "").append(",")
                        .append(dto.getCurrent() != null ? dto.getCurrent().toString() : "").append(",")
                        .append(dto.getEssId() != null ? dto.getEssId() : "").append(",")
                        .append(dto.getHealth() != null ? dto.getHealth().toString() : "").append(",")
                        .append(dto.getSiteId() != null ? dto.getSiteId() : "").append(",")
                        .append(dto.getSoc() != null ? dto.getSoc().toString() : "").append(",")
                        .append(dto.getStatus() != null ? dto.getStatus() : "").append(",")
                        .append(dto.getTemperature() != null ? dto.getTemperature().toString() : "").append(",")
                        .append(dto.getVoltage() != null ? dto.getVoltage().toString() : "")
                        .append("\n");
            }
        }
    }

    public List<?> getDataByFluxSqlTest() {

        InfluxQLQueryApi influxQLQueryApi = client.getInfluxQLQueryApi();

        String queryStr = "SELECT * FROM ess_data WHERE time >= now() - 1h AND site_id = 'Site-1' LIMIT 5";
        InfluxQLQuery query = new InfluxQLQuery(queryStr, "ess_raw");
        query.setRetentionPolicy("autogen");

        query.setPrecision(InfluxQLQuery.InfluxQLPrecision.SECONDS); // 결과 포맷만 영향


        InfluxQLQueryResult result = influxQLQueryApi.query(query);
        log.info("Result: {}", result);
        return result.getResults();
    }

    public List<?> getDataByFluxTest() {
        QueryApi influxQueryApi = client.getQueryApi();
        String q = """
                        from(bucket: "ess_raw")
                          |> range(start: 2025-09-17T00:00:00Z, stop: 2025-09-18T00:00:00Z)
                          |> filter(fn: (r) => r["_measurement"] == "ess_data")
                          |> filter(fn: (r) => r["ess_id"] == "ESS-1")
                          |> filter(fn: (r) => r["site_id"] == "Site-2")
                          |> filter(fn: (r) => r["_field"] == "current" or r["_field"] == "soc")  |> limit(n: 5)
                  """;
        return influxQueryApi.query(q, "default");
    }
}
