package org.example.influx_test.controller;

import lombok.RequiredArgsConstructor;
import org.example.influx_test.model.EssResult;
import org.example.influx_test.service.InfluxV2Service;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.util.List;

@RestController
@RequiredArgsConstructor
@RequestMapping("/test")
public class TestController {

    private final InfluxV2Service service;

    @GetMapping("/")
    public String test() {
        return "Hello Spring!";
    }

    @GetMapping("/fluxSql")
    public List<EssResult> getDataByFluxSql() throws IOException {
        return service.getDataByFluxSql();
    }

    @GetMapping("/fluxSql/1m")
    public List<EssResult> getDataByAgg1m() throws IOException {
        return service.getDataByAgg1m();
    }

    @GetMapping("/flux")
    public List<?> getDataByFlux() {
        return service.getDataByFluxRawData();
    }

    @GetMapping("/insert")
    public String writeMockData() {
        service.write();
        return "start V2";
    }
}
