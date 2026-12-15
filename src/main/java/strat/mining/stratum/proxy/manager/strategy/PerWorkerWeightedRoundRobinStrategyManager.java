/**
 * stratum-proxy is a proxy supporting the crypto-currency stratum pool mining
 * protocol.
 * Copyright (C) 2014-2015  Stratehm (stratehm@hotmail.com)
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License as published by
 * the Free Software Foundation; either version 3 of the License, or
 * (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with multipool-stats-backend. If not, see <http://www.gnu.org/licenses/>.
 */
package strat.mining.stratum.proxy.manager.strategy;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import strat.mining.stratum.proxy.configuration.ConfigurationManager;
import strat.mining.stratum.proxy.exception.AuthorizationException;
import strat.mining.stratum.proxy.exception.ChangeExtranonceNotSupportedException;
import strat.mining.stratum.proxy.exception.NoPoolAvailableException;
import strat.mining.stratum.proxy.exception.TooManyWorkersException;
import strat.mining.stratum.proxy.json.MiningAuthorizeRequest;
import strat.mining.stratum.proxy.manager.ProxyManager;
import strat.mining.stratum.proxy.pool.Pool;
import strat.mining.stratum.proxy.utils.Timer;
import strat.mining.stratum.proxy.worker.WorkerConnection;

/** A weighted round-robin scheduler whose schedule is independent for each worker connection. */
public class PerWorkerWeightedRoundRobinStrategyManager implements PoolSwitchingStrategyManager {
    public static final String NAME = "perWorkerWeightedRoundRobin";
    private static final Logger LOGGER = LoggerFactory.getLogger(PerWorkerWeightedRoundRobinStrategyManager.class);
    private final ProxyManager proxyManager;
    private final Map<WorkerConnection, Map<String, Integer>> pendingWeights =
            new ConcurrentHashMap<WorkerConnection, Map<String, Integer>>();
    private final Map<WorkerConnection, WorkerSchedule> schedules =
            new ConcurrentHashMap<WorkerConnection, WorkerSchedule>();

    public PerWorkerWeightedRoundRobinStrategyManager(ProxyManager proxyManager) {
        this.proxyManager = proxyManager;
    }

    public Pool getPoolForConnection(WorkerConnection connection) throws NoPoolAvailableException {
        Pool bitcoin = getPoolByScheduleKey("btc");
        if (bitcoin != null && bitcoin.isReady()) {
            return bitcoin;
        }
        for (Pool pool : proxyManager.getPools()) {
            if (pool.isReady()) {
                return pool;
            }
        }
        throw new NoPoolAvailableException("No pool is ready for an initial worker subscription.");
    }

    public void validateWorkerAuthorization(WorkerConnection connection, MiningAuthorizeRequest request) throws AuthorizationException {
        try {
            List<String> keys = getConfiguredKeys();
            String override = WorkerPoolWeights.getWeightsFromPassword(request.getPassword());
            String specification = override == null ? ConfigurationManager.getInstance().getDefaultPerWorkerWeights() : override;
            Map<String, Integer> parsed = WorkerPoolWeights.parse(specification, keys);
            if (schedules.containsKey(connection)) {
                WorkerSchedule current = schedules.get(connection);
                if (current != null && !current.weights.equals(parsed)) {
                    throw new IllegalArgumentException("A connection cannot change its weights after authorization.");
                }
            }
            pendingWeights.put(connection, parsed);
        } catch (IllegalArgumentException e) {
            throw new AuthorizationException("Invalid weights parameter: " + e.getMessage());
        }
    }

    public void onWorkerAuthorized(WorkerConnection connection, MiningAuthorizeRequest request) {
        if (schedules.containsKey(connection)) {
            return;
        }
        Map<String, Integer> weights = pendingWeights.get(connection);
        if (weights == null) {
            return;
        }
        try {
            List<Pool> slots = resolveSlots(weights);
            if (slots.isEmpty()) {
                LOGGER.warn("No weighted pool routes are ready for worker {}.", connection.getConnectionName());
                connection.close();
                return;
            }
            WorkerSchedule schedule = new WorkerSchedule(connection, weights, slots);
            WorkerSchedule previous = schedules.put(connection, schedule);
            if (previous != null) {
                previous.cancel();
            }
            Pool firstPool = schedule.slots.get(0);
            if (connection.getPool() != firstPool) {
                switchConnection(schedule, firstPool);
            }
            if (schedules.get(connection) == schedule && connection.isConnected()) {
                scheduleNext(schedule);
            }
            LOGGER.info("Worker {} uses schedule {} across {} 30-second slots.", connection.getConnectionName(),
                    formatWeights(weights), schedule.slots.size());
        } catch (Exception e) {
            LOGGER.error("Failed to start weighted schedule for worker {}.", connection.getConnectionName(), e);
            connection.close();
        }
    }

    public void onWorkerDisconnection(WorkerConnection connection) {
        WorkerSchedule schedule = schedules.remove(connection);
        if (schedule != null) {
            schedule.cancel();
        }
        pendingWeights.remove(connection);
    }

    public void onPoolAdded(Pool pool) {
        refreshSchedules();
    }

    public void onPoolRemoved(Pool pool) {
        handlePoolUnavailable(pool);
        refreshSchedules();
    }

    public void onPoolUpdated(Pool pool) {
        refreshSchedules();
    }

    public void onPoolDown(Pool pool) {
        handlePoolUnavailable(pool);
    }

    public void onPoolUp(Pool pool) {
        // Wait for the stability callback before scheduling this route again.
    }

    public void onPoolStable(Pool pool) {
        refreshSchedules();
    }

    public void stop() {
        for (WorkerSchedule schedule : schedules.values()) {
            schedule.cancel();
        }
        schedules.clear();
        pendingWeights.clear();
    }

    public Map<String, String> getConfigurationParameters() {
        Map<String, String> result = new HashMap<String, String>();
        result.put("Slot duration", Integer.toString(ConfigurationManager.getInstance().getPerWorkerSlotDurationSeconds()) + " seconds");
        result.put("Default weights", ConfigurationManager.getInstance().getDefaultPerWorkerWeights());
        return result;
    }

    public Map<String, String> getDetails() {
        Map<String, String> result = new HashMap<String, String>();
        result.put("Schedule mode", "Per-worker weighted round robin");
        result.put("Workers with schedules", Integer.toString(schedules.size()));
        return result;
    }

    public String getName() {
        return NAME;
    }

    public String getDescription() {
        return "Each worker's weights control its own repeating pool schedule. Weights are time-slot counts; route changes preserve a stable downstream extranonce.";
    }

    public void setParameter(String parameterKey, String value) {
        // This strategy has no runtime API parameters.
    }

    private List<String> getConfiguredKeys() {
        List<String> keys = new ArrayList<String>();
        for (Pool pool : proxyManager.getPools()) {
            String key = pool.getScheduleKey();
            if (key != null && !key.isEmpty()) {
                if (keys.contains(key)) {
                    throw new IllegalArgumentException("Duplicate scheduleKey configured: " + key);
                }
                keys.add(key);
            }
        }
        return keys;
    }

    private Pool getPoolByScheduleKey(String key) {
        for (Pool pool : proxyManager.getPools()) {
            if (key.equals(pool.getScheduleKey())) {
                return pool;
            }
        }
        return null;
    }

    private List<Pool> resolveSlots(Map<String, Integer> weights) {
        List<String> keys = WorkerPoolWeights.plan(weights);
        Map<String, Pool> poolsByKey = new LinkedHashMap<String, Pool>();
        for (Pool pool : proxyManager.getPools()) {
            if (pool.getScheduleKey() != null) {
                poolsByKey.put(pool.getScheduleKey(), pool);
            }
        }
        List<Pool> result = new ArrayList<Pool>();
        for (String key : keys) {
            Pool pool = poolsByKey.get(key);
            if (pool != null && pool.isReady()) {
                result.add(pool);
            }
        }
        return result;
    }

    private void switchConnection(WorkerSchedule schedule, Pool pool) {
        try {
            proxyManager.switchPoolForConnection(schedule.connection, pool);
            updateActivePools();
        } catch (TooManyWorkersException e) {
            LOGGER.warn("Could not switch worker {} to pool {}: pool is full.", schedule.connection.getConnectionName(), pool.getName());
        } catch (ChangeExtranonceNotSupportedException e) {
            LOGGER.error("Could not preserve worker extranonce while switching {} to {}. Closing connection.",
                    schedule.connection.getConnectionName(), pool.getName(), e);
            schedule.connection.close();
            onWorkerDisconnection(schedule.connection);
        }
    }

    private void scheduleNext(final WorkerSchedule schedule) {
        Timer.Task task = new Timer.Task() {
            public void run() {
                advance(schedule);
            }
        };
        task.setName("PerWorkerPoolSchedule-" + schedule.connection.getConnectionName());
        schedule.task = task;
        int seconds = ConfigurationManager.getInstance().getPerWorkerSlotDurationSeconds();
        Timer.getInstance().schedule(task, Math.max(1, seconds) * 1000L);
    }

    private void advance(WorkerSchedule schedule) {
        synchronized (schedule) {
            if (schedules.get(schedule.connection) != schedule || !schedule.connection.isConnected()) {
                onWorkerDisconnection(schedule.connection);
                return;
            }
            if (schedule.slots.isEmpty()) {
                return;
            }
            int checked = 0;
            Pool next = schedule.connection.getPool();
            while (checked < schedule.slots.size()) {
                schedule.index = (schedule.index + 1) % schedule.slots.size();
                Pool candidate = schedule.slots.get(schedule.index);
                if (candidate.isReady()) {
                    next = candidate;
                    break;
                }
                checked++;
            }
            if (next != null && next.isReady() && schedule.connection.getPool() != next) {
                switchConnection(schedule, next);
            }
            if (schedules.get(schedule.connection) == schedule && schedule.connection.isConnected()) {
                scheduleNext(schedule);
            }
        }
    }

    private void handlePoolUnavailable(Pool unavailable) {
        for (WorkerSchedule schedule : schedules.values()) {
            if (schedule.connection.getPool() == unavailable) {
                synchronized (schedule) {
                    int checked = 0;
                    while (checked < schedule.slots.size()) {
                        schedule.index = (schedule.index + 1) % schedule.slots.size();
                        Pool candidate = schedule.slots.get(schedule.index);
                        if (candidate != unavailable && candidate.isReady()) {
                            switchConnection(schedule, candidate);
                            break;
                        }
                        checked++;
                    }
                }
            }
        }
    }

    private void refreshSchedules() {
        for (WorkerSchedule schedule : schedules.values()) {
            synchronized (schedule) {
                Pool current = schedule.connection.getPool();
                List<Pool> refreshed = resolveSlots(schedule.weights);
                if (!refreshed.isEmpty()) {
                    schedule.slots = refreshed;
                    int currentIndex = refreshed.indexOf(current);
                    schedule.index = currentIndex >= 0 ? currentIndex : 0;
                }
            }
        }
    }

    private void updateActivePools() {
        for (Pool pool : proxyManager.getPools()) {
            pool.setIsActive(proxyManager.getNumberOfWorkerConnectionsOnPool(pool.getName()) > 0);
        }
    }

    private String formatWeights(Map<String, Integer> weights) {
        StringBuilder result = new StringBuilder();
        for (Map.Entry<String, Integer> entry : weights.entrySet()) {
            if (entry.getValue().intValue() > 0) {
                if (result.length() > 0) {
                    result.append('/');
                }
                result.append(entry.getKey()).append(':').append(entry.getValue());
            }
        }
        return result.toString();
    }

    private static final class WorkerSchedule {
        private final WorkerConnection connection;
        private final Map<String, Integer> weights;
        private volatile List<Pool> slots;
        private volatile int index;
        private volatile Timer.Task task;

        private WorkerSchedule(WorkerConnection connection, Map<String, Integer> weights, List<Pool> slots) {
            this.connection = connection;
            this.weights = weights;
            this.slots = slots;
            this.index = 0;
        }

        private void cancel() {
            Timer.Task currentTask = task;
            if (currentTask != null) {
                currentTask.cancel();
            }
        }
    }
}
