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

import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.Assert;
import org.junit.Test;

public class WorkerPoolWeightsTest {
    private final List<String> keys = Arrays.asList("btc", "aur", "joule", "bul");

    @Test
    public void defaultScheduleHasNinetyPercentBitcoinAndEvenAltSlots() {
        Map<String, Integer> weights = WorkerPoolWeights.parse("btc:27/aur:1/joule:1/bul:1", keys);
        List<String> slots = WorkerPoolWeights.plan(weights);
        Assert.assertEquals(30, slots.size());
        Assert.assertEquals("btc", slots.get(0));
        Assert.assertEquals(27, count(slots, "btc"));
        Assert.assertEquals(1, count(slots, "aur"));
        Assert.assertEquals(1, count(slots, "joule"));
        Assert.assertEquals(1, count(slots, "bul"));
    }

    @Test
    public void equalScheduleIncludesEachPoolOnce() {
        Map<String, Integer> weights = WorkerPoolWeights.parse("btc:1/aur:1/joule:1/bul:1", keys);
        List<String> slots = WorkerPoolWeights.plan(weights);
        Assert.assertEquals(Arrays.asList("btc", "aur", "joule", "bul"), slots);
    }

    @Test
    public void omittedRoutesHaveZeroWeight() {
        Map<String, Integer> weights = WorkerPoolWeights.parse("btc:3/aur:1", keys);
        Assert.assertEquals(Integer.valueOf(0), weights.get("bul"));
        Assert.assertEquals(Arrays.asList("btc", "btc", "aur", "btc"), WorkerPoolWeights.plan(weights));
    }

    @Test
    public void readsWeightsAlongsideExistingPayoutSelectors() {
        Assert.assertEquals("btc:9/aur:1",
                WorkerPoolWeights.getWeightsFromPassword("aur=DUMMY,joule=POOL,weights=btc:9/aur:1"));
    }

    @Test
    public void rejectsUnknownRepeatedInvalidAndOverweightEntries() {
        assertInvalid("btc:1/nope:1");
        assertInvalid("btc:1/btc:1");
        assertInvalid("btc:-1");
        assertInvalid("btc:90/aur:11");
        assertInvalid("btc:0");
    }

    private int count(List<String> values, String wanted) {
        int result = 0;
        for (String value : values) {
            if (wanted.equals(value)) {
                result++;
            }
        }
        return result;
    }

    private void assertInvalid(String specification) {
        try {
            WorkerPoolWeights.parse(specification, keys);
            Assert.fail("Expected invalid weights: " + specification);
        } catch (IllegalArgumentException expected) {
            // Expected.
        }
    }
}
