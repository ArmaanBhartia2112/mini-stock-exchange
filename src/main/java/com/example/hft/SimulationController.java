package com.example.hft;

import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/simulation")
public final class SimulationController {
    private final SimulationService simulationService;

    public SimulationController(SimulationService simulationService) {
        this.simulationService = simulationService;
    }

    @PostMapping("/start")
    public SimulationStatus start(@RequestParam(defaultValue = "100000") long ordersPerSecond) {
        return simulationService.start(ordersPerSecond);
    }

    @PostMapping("/stop")
    public SimulationStatus stop() {
        return simulationService.stop();
    }
}
