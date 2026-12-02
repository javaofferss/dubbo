/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.dubbo.rpc.cluster.support.registry.dynamic;

import org.apache.dubbo.common.config.Environment;
import org.apache.dubbo.common.config.configcenter.ConfigChangedEvent;
import org.apache.dubbo.common.config.configcenter.ConfigurationListener;
import org.apache.dubbo.common.config.configcenter.DynamicConfiguration;
import org.apache.dubbo.common.logger.Logger;
import org.apache.dubbo.common.logger.LoggerFactory;
import org.apache.dubbo.common.utils.StringUtils;
import org.apache.dubbo.rpc.model.ScopeModel;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 *
 *
 * Backed by dynamic configuration.
 * The key is {@code com.foo.BarService::.cluster-traffic}; in ZK this maps to the node
 * {@code /dubbo/config/dubbo/com.foo.BarService::.cluster-traffic}, whose content is e.g.:
 * backup:30 # traffic limit for the whole room/interface
 * findOrder.backup:50 # method-level traffic limit
 * createOrder.backup:0
 * Note: "backup" here stands for a registry id such as "ak". See {@link PreferredTrafficCluster}
 * for a full example.
 *
 */
public class DynamicConfigurationRoomWeightProvider implements RoomWeightProvider, ConfigurationListener {

    public static final String WEIGHT_CONFIG_GROUP = DynamicConfiguration.DEFAULT_GROUP;

    private static final Logger logger = LoggerFactory.getLogger(DynamicConfigurationRoomWeightProvider.class);

    // key: xxx.xxIface::.cluster-traffic
    // value: the room traffic configuration for that key.
    private final Map<String, RoomWeightConfig> cache = new ConcurrentHashMap<>();

    // tracks which keys have already been listened to
    private final Map<String, Boolean> registered = new ConcurrentHashMap<>();

    /**
     *
     * @param configKey  the config key, e.g. com.foo.BarService::.cluster-traffic
     * @param scopeModel also used to subscribe to data changes for the configKey.
     * @return
     */
    @Override
    public RoomWeightConfig getRoomWeights(String configKey, ScopeModel scopeModel) {
        if (StringUtils.isEmpty(configKey) || scopeModel == null) {
            return RoomWeightConfig.EMPTY;
        }
        // start listening to the key: register a listener if not already listening; never register twice.
        ensureListener(configKey, scopeModel);
        // read the room traffic configuration from the cache.
        RoomWeightConfig cached = cache.get(configKey);
        return cached == null ? RoomWeightConfig.EMPTY : cached;
    }

    private void ensureListener(String configKey, ScopeModel scopeModel) {
        // if already registered, no need to listen again.
        if (registered.putIfAbsent(configKey, Boolean.TRUE) != null) {
            return;
        }
        // obtain the current service's environment.
        Environment env = scopeModel.modelEnvironment();
        if (env == null) {
            registered.remove(configKey);
            return;
        }
        DynamicConfiguration dynamicConfiguration =
                env.getDynamicConfiguration().orElse(null);
        if (dynamicConfiguration == null) {
            // No config center configured: weights stay empty, 100% preferred. Re-attempt
            // wiring only on a fresh key (common case: config center set at startup).
            registered.remove(configKey);
            return;
        }
        try {
            String content = dynamicConfiguration.getConfig(configKey, WEIGHT_CONFIG_GROUP, 0L);
            cache.put(configKey, parse(content));
            dynamicConfiguration.addListener(configKey, WEIGHT_CONFIG_GROUP, this);
        } catch (Exception e) {
            logger.warn("Failed to read room weights for key " + configKey + " from dynamic configuration: "
                    + e.getMessage());
            registered.remove(configKey);
        }
    }

    @Override
    public void process(ConfigChangedEvent event) {
        if (event == null || StringUtils.isEmpty(event.getKey())) {
            return;
        }
        RoomWeightConfig parsed = parse(event.getContent());
        cache.put(event.getKey(), parsed);
        if (logger.isInfoEnabled()) {
            logger.info("Room weights refreshed for " + event.getKey() + ": " + parsed);
        }
    }

    /**
     * Parse the node content into a {@link RoomWeightConfig}.
     *
     * <p>Entries may be separated by commas and/or newlines. Each entry is one of:
     * <ul>
     *   <li>{@code registryId:weight} — interface-level default</li>
     *   <li>{@code methodName.registryId:weight} — method-level override</li>
     * </ul>
     * <p>Examples:
     * <pre>{@code
     *   backup:30
     *   findOrder.backup:50
     *   createOrder.backup:0
     * }</pre>
     * Note: "backup" here stands for a registry id such as c3 or ak.
     * or equivalently on one line: {@code backup:30,findOrder.backup:50,createOrder.backup:0}
     */
    static RoomWeightConfig parse(String content) {
        if (StringUtils.isEmpty(content)) {
            return RoomWeightConfig.EMPTY;
        }
        // entries may be separated by newlines and/or commas.
        String[] entries = content.split("[,\\r\\n]+");
        // interface-level weights
        Map<String, Integer> interfaceWeights = new LinkedHashMap<>();
        // method-level weights
        Map<String, Map<String, Integer>> methodWeights = new LinkedHashMap<>();
        for (String raw : entries) {
            String entry = raw.trim();
            // skip comment lines
            if (entry.isEmpty() || entry.startsWith("#")) {
                continue;
            }
            int colon = entry.lastIndexOf(':');
            if (colon <= 0 || colon == entry.length() - 1) {
                logger.warn("Skip malformed room weight entry: " + raw);
                continue;
            }
            String left = entry.substring(0, colon).trim();
            String weightStr = entry.substring(colon + 1).trim();
            int weight;
            try {
                weight = Integer.parseInt(weightStr);
            } catch (NumberFormatException e) {
                logger.warn("Skip non-numeric room weight for " + left + ": " + weightStr);
                continue;
            }
            if (weight < 0) {
                logger.warn("Skip negative room weight for " + left + ": " + weight);
                continue;
            }
            int dot = left.indexOf('.');
            if (dot > 0) {
                String method = left.substring(0, dot).trim();
                String registryId = left.substring(dot + 1).trim();
                if (method.isEmpty() || registryId.isEmpty()) {
                    logger.warn("Skip malformed room weight entry: " + raw);
                    continue;
                }
                methodWeights
                        .computeIfAbsent(method, k -> new LinkedHashMap<>())
                        .put(registryId, weight);
            } else {
                if (left.isEmpty()) {
                    logger.warn("Skip malformed room weight entry: " + raw);
                    continue;
                }
                interfaceWeights.put(left, weight);
            }
        }
        // freeze to read-only
        Map<String, Map<String, Integer>> frozenMethods = new LinkedHashMap<>();
        for (Map.Entry<String, Map<String, Integer>> e : methodWeights.entrySet()) {
            frozenMethods.put(e.getKey(), Collections.unmodifiableMap(e.getValue()));
        }
        return new RoomWeightConfig(
                Collections.unmodifiableMap(interfaceWeights), Collections.unmodifiableMap(frozenMethods));
    }
}
