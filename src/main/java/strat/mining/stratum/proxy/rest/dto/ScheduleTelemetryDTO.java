package strat.mining.stratum.proxy.rest.dto;

import java.util.ArrayList;
import java.util.List;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public class ScheduleTelemetryDTO {
    private Long capturedAt;
    private Integer slotDurationSeconds;
    private List<Worker> workers = new ArrayList<Worker>();

    public Long getCapturedAt() { return capturedAt; }
    public void setCapturedAt(Long capturedAt) { this.capturedAt = capturedAt; }
    public Integer getSlotDurationSeconds() { return slotDurationSeconds; }
    public void setSlotDurationSeconds(Integer slotDurationSeconds) { this.slotDurationSeconds = slotDurationSeconds; }
    public List<Worker> getWorkers() { return workers; }
    public void setWorkers(List<Worker> workers) { this.workers = workers; }

    public static class Worker {
        private String workerId;
        private String currentRoute;
        private Long cycleSeconds;
        private Long observedSeconds;
        private List<Route> routes = new ArrayList<Route>();

        public String getWorkerId() { return workerId; }
        public void setWorkerId(String workerId) { this.workerId = workerId; }
        public String getCurrentRoute() { return currentRoute; }
        public void setCurrentRoute(String currentRoute) { this.currentRoute = currentRoute; }
        public Long getCycleSeconds() { return cycleSeconds; }
        public void setCycleSeconds(Long cycleSeconds) { this.cycleSeconds = cycleSeconds; }
        public Long getObservedSeconds() { return observedSeconds; }
        public void setObservedSeconds(Long observedSeconds) { this.observedSeconds = observedSeconds; }
        public List<Route> getRoutes() { return routes; }
        public void setRoutes(List<Route> routes) { this.routes = routes; }
    }

    public static class Route {
        private String key;
        private String name;
        private Integer weight;
        private Double expectedPercent;
        private Double observedPercent;
        private Long observedSeconds;
        private Boolean available;

        public String getKey() { return key; }
        public void setKey(String key) { this.key = key; }
        public String getName() { return name; }
        public void setName(String name) { this.name = name; }
        public Integer getWeight() { return weight; }
        public void setWeight(Integer weight) { this.weight = weight; }
        public Double getExpectedPercent() { return expectedPercent; }
        public void setExpectedPercent(Double expectedPercent) { this.expectedPercent = expectedPercent; }
        public Double getObservedPercent() { return observedPercent; }
        public void setObservedPercent(Double observedPercent) { this.observedPercent = observedPercent; }
        public Long getObservedSeconds() { return observedSeconds; }
        public void setObservedSeconds(Long observedSeconds) { this.observedSeconds = observedSeconds; }
        public Boolean getAvailable() { return available; }
        public void setAvailable(Boolean available) { this.available = available; }
    }
}
