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
 * Default {@link RoomWeightProvider} that reads per-interface room weights from the
 * application's {@link DynamicConfiguration} (Apollo / Nacos / Zookeeper / etc. —
 * whichever config-center Dubbo is wired to) and refreshes each interface's cache on
 * config change, so ratio adjustments take effect <b>without restart</b>.
 *
 * <h3>Config layout (per interface)</h3>
 * <ul>
 *   <li>key: {@code <colonSeparatedServiceKey>.cluster-traffic}, e.g.
 *       {@code com.foo.BarService::.cluster-traffic} (empty version/group). This matches
 *       Dubbo's governance-rule key convention ({@code .condition-router},
 *       {@code .tag-router}, ...) so the config lives alongside other per-service rules
 *       under {@code /dubbo/config/dubbo/} and is addressable by dubbo-admin.</li>
 *   <li>group: {@value #WEIGHT_CONFIG_GROUP} ({@code dubbo}) — the DynamicConfiguration default group</li>
 *   <li>content: comma- and/or newline-separated entries, each one of:
 *     <ul>
 *       <li>{@code registryId:weight} — interface-level default (all methods)</li>
 *       <li>{@code methodName.registryId:weight} — method-level override</li>
 *     </ul>
 *     e.g. {@code backup:30\nfindOrder.backup:50\ncreateOrder.backup:0}</li>
 * </ul>
 *
 * <p>ZK path resolves to {@code /<rootPath>/<group>/<key>}, i.e.
 * {@code /dubbo/config/dubbo/com.foo.BarService::.cluster-traffic} by default.
 *
 * <p>Only non-preferred rooms should be listed. A weight entry whose id matches the
 * {@code preferred=true} registry is silently ignored by the invoker. Method-level entries
 * take precedence over the interface-level default; methods not listed inherit the default.
 *
 * <p>Push example: under key {@code com.foo.BarService::.cluster-traffic}, content
 * {@code backup:30} routes 30% of that interface's traffic to the {@code backup} registry;
 * the remaining 70% stays on the preferred registry. Adding
 * {@code findOrder.backup:50} raises the {@code findOrder} method's backup share to 50%
 * (preferred drops to 50% for that method only). To drain backup entirely, push
 * {@code backup:0}.
 */
public class DynamicConfigurationRoomWeightProvider implements RoomWeightProvider, ConfigurationListener {

    public static final String WEIGHT_CONFIG_GROUP = DynamicConfiguration.DEFAULT_GROUP;

    private static final Logger logger = LoggerFactory.getLogger(DynamicConfigurationRoomWeightProvider.class);

    //key: xxx.xxIface::.cluster-traffic
    //value: 机房的流量配置信息.
    private final Map<String, RoomWeightConfig> cache = new ConcurrentHashMap<>();

    //记录一下哪些 key 被监听了
    private final Map<String, Boolean> registered = new ConcurrentHashMap<>();

    @Override
    public RoomWeightConfig getRoomWeights(String configKey, ScopeModel scopeModel) {
        if (StringUtils.isEmpty(configKey) || scopeModel == null) {
            return RoomWeightConfig.EMPTY;
        }
        //开始进行监听key. 如果没有监听则进行监听。监听过了则不会重复监听.
        ensureListener(configKey, scopeModel);
        //从缓冲中获取机房的流量配置信息.
        RoomWeightConfig cached = cache.get(configKey);
        return cached == null ? RoomWeightConfig.EMPTY : cached;
    }

    private void ensureListener(String configKey, ScopeModel scopeModel) {
        //如果已经存在了则不需要再次监听.
        if (registered.putIfAbsent(configKey, Boolean.TRUE) != null) {
            return;
        }
        //获取当前服务的环境信息.
        Environment env = scopeModel.modelEnvironment();
        if (env == null) {
            registered.remove(configKey);
            return;
        }
        DynamicConfiguration dynamicConfiguration = env.getDynamicConfiguration().orElse(null);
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
            logger.warn(
                    "Failed to read room weights for key " + configKey
                            + " from dynamic configuration: " + e.getMessage());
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
     * Lines starting with {@code #} (after trimming) are treated as comments and skipped.
     * Malformed entries are skipped (warned) rather than failing the whole set.
     *
     * <p>Examples:
     * <pre>{@code
     *   backup:30
     *   findOrder.backup:50
     *   createOrder.backup:0
     * }</pre>
     * or equivalently on one line: {@code backup:30,findOrder.backup:50,createOrder.backup:0}
     */
    static RoomWeightConfig parse(String content) {
        if (StringUtils.isEmpty(content)) {
            return RoomWeightConfig.EMPTY;
        }
        // normalize: split on commas and/or newlines
        String[] entries = content.split("[,\\r\\n]+");
        Map<String, Integer> interfaceWeights = new LinkedHashMap<>();
        Map<String, Map<String, Integer>> methodWeights = new LinkedHashMap<>();
        for (String raw : entries) {
            String entry = raw.trim();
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
        // freeze
        Map<String, Map<String, Integer>> frozenMethods = new LinkedHashMap<>();
        for (Map.Entry<String, Map<String, Integer>> e : methodWeights.entrySet()) {
            frozenMethods.put(e.getKey(), Collections.unmodifiableMap(e.getValue()));
        }
        return new RoomWeightConfig(
                Collections.unmodifiableMap(interfaceWeights),
                Collections.unmodifiableMap(frozenMethods));
    }
}
