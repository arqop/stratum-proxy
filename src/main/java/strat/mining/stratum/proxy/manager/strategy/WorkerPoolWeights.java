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
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** Parses per-worker pool weights and expands them into 30-second schedule slots. */
public final class WorkerPoolWeights {
    private WorkerPoolWeights() {
    }

    public static Map<String, Integer> parse(String specification, List<String> configuredKeys) {
        if (specification == null || specification.trim().isEmpty()) {
            throw new IllegalArgumentException("Weight specification is empty.");
        }
        Map<String, Integer> weights = new LinkedHashMap<String, Integer>();
        for (String key : configuredKeys) {
            if (key != null && !key.trim().isEmpty()) {
                weights.put(key.trim().toLowerCase(), Integer.valueOf(0));
            }
        }

        int total = 0;
        Set<String> seenKeys = new HashSet<String>();
        String[] entries = specification.split("/");
        for (String entry : entries) {
            String[] pair = entry.trim().split(":", -1);
            if (pair.length != 2) {
                throw new IllegalArgumentException("Each weight must use key:value syntax.");
            }
            String key = pair[0].trim().toLowerCase();
            if (!weights.containsKey(key)) {
                throw new IllegalArgumentException("Unknown pool weight key: " + key);
            }
            int weight;
            try {
                weight = Integer.parseInt(pair[1].trim());
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Weight for " + key + " must be an integer.");
            }
            if (weight < 0 || weight > 100) {
                throw new IllegalArgumentException("Weight for " + key + " must be between 0 and 100.");
            }
            if (!seenKeys.add(key)) {
                throw new IllegalArgumentException("Pool weight key is repeated: " + key);
            }
            weights.put(key, Integer.valueOf(weight));
            total += weight;
        }
        if (total < 1 || total > 100) {
            throw new IllegalArgumentException("Weights must total between 1 and 100.");
        }
        return Collections.unmodifiableMap(weights);
    }

    public static List<String> plan(Map<String, Integer> weights) {
        int total = 0;
        for (Integer value : weights.values()) {
            total += value.intValue();
        }
        if (total < 1 || total > 100) {
            throw new IllegalArgumentException("Weights must total between 1 and 100.");
        }

        Map<String, Integer> current = new LinkedHashMap<String, Integer>();
        for (String key : weights.keySet()) {
            current.put(key, Integer.valueOf(0));
        }
        List<String> slots = new ArrayList<String>();
        for (int slot = 0; slot < total; slot++) {
            String selected = null;
            int selectedCurrent = Integer.MIN_VALUE;
            for (Map.Entry<String, Integer> entry : weights.entrySet()) {
                int weight = entry.getValue().intValue();
                if (weight == 0) {
                    continue;
                }
                int updated = current.get(entry.getKey()).intValue() + weight;
                current.put(entry.getKey(), Integer.valueOf(updated));
                if (updated > selectedCurrent) {
                    selected = entry.getKey();
                    selectedCurrent = updated;
                }
            }
            current.put(selected, Integer.valueOf(current.get(selected).intValue() - total));
            slots.add(selected);
        }

        // Start on Bitcoin when it participates; this matches the proxy's
        // subscribe-time default route while keeping exact slot counts.
        int bitcoinIndex = slots.indexOf("btc");
        if (bitcoinIndex > 0) {
            List<String> rotated = new ArrayList<String>();
            rotated.addAll(slots.subList(bitcoinIndex, slots.size()));
            rotated.addAll(slots.subList(0, bitcoinIndex));
            slots = rotated;
        }
        return Collections.unmodifiableList(slots);
    }

    public static String getWeightsFromPassword(String password) {
        if (password == null) {
            return null;
        }
        String found = null;
        String[] parts = password.split("[;,]");
        for (String part : parts) {
            int separator = part.indexOf('=');
            if (separator <= 0 || !"weights".equalsIgnoreCase(part.substring(0, separator).trim())) {
                continue;
            }
            if (found != null) {
                throw new IllegalArgumentException("weights parameter is repeated.");
            }
            found = part.substring(separator + 1).trim();
        }
        return found;
    }
}
