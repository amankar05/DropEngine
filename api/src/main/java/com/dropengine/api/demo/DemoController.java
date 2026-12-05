package com.dropengine.api.demo;

import com.dropengine.api.event.EventDtos;
import com.dropengine.api.ops.OpsService;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;
import java.util.UUID;

@RestController
@RequestMapping("/api/demo")
@Profile("demo")
public class DemoController {

    private final DemoControlService demoService;

    public DemoController(DemoControlService demoService) {
        this.demoService = demoService;
    }

    @PostMapping("/load-run")
    public OpsService.LoadRunResultDto runLoadSimulation(@RequestBody LoadRunRequest request) {
        int buyers = request == null || request.buyers() == null ? 500 : request.buyers();
        UUID eventId = request == null ? null : request.eventId();
        return demoService.runLoadSimulation(buyers, eventId);
    }

    @PostMapping("/worker/pause")
    public Map<String, Object> pauseWorker() {
        return demoService.pauseWorker();
    }

    @PostMapping("/worker/resume")
    public Map<String, Object> resumeWorker() {
        return demoService.resumeWorker();
    }

    @PostMapping("/worker/replay-last-payment")
    public Map<String, Object> replayLastPayment() {
        return demoService.replayLastPayment();
    }

    @PostMapping("/fresh-run")
    public EventDtos.EventSummaryDto startFreshRun() {
        return demoService.startFreshDemoRun();
    }

    public record LoadRunRequest(Integer buyers, UUID eventId) {}
}
