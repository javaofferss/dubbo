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
 * 支持动态配置.
 * key为 com.foo.BarService::.cluster-traffic  那么在zk的配置就是.
 * zk：/dubbo/config/dubbo/com.foo.BarService::.cluster-traffic
 * backup:30 # 整个机房的限流
 * findOrder.backup:50 #支持方法级别的限流
 * createOrder.backup:0
 * 注意：这里的backup 可以看作 ak . 例子可看 {@link PreferredTrafficCluster}
 *
 */
public class DynamicConfigurationRoomWeightProvider implements RoomWeightProvider, ConfigurationListener {

    public static final String WEIGHT_CONFIG_GROUP = DynamicConfiguration.DEFAULT_GROUP;

    private static final Logger logger = LoggerFactory.getLogger(DynamicConfigurationRoomWeightProvider.class);

    //key: xxx.xxIface::.cluster-traffic
    //value: 机房的流量配置信息.
    private final Map<String, RoomWeightConfig> cache = new ConcurrentHashMap<>();

    //记录一下哪些 key 被监听了
    private final Map<String, Boolean> registered = new ConcurrentHashMap<>();

    /**
     *
     * @param configKey  配置key:  com.foo.BarService::.cluster-traffic
     * @param scopeModel 同时用于对 configKey 进行数据监听.
     * @return
     */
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
     * <p>Examples:
     * <pre>{@code
     *   backup:30
     *   findOrder.backup:50
     *   createOrder.backup:0
     * }</pre>
     * 注意：这里的backup 可以看作 c3 或者ak 等.
     * or equivalently on one line: {@code backup:30,findOrder.backup:50,createOrder.backup:0}
     */
    static RoomWeightConfig parse(String content) {
        if (StringUtils.isEmpty(content)) {
            return RoomWeightConfig.EMPTY;
        }
        // 支持换行符分隔。同时也支持逗号分隔.
        String[] entries = content.split("[,\\r\\n]+");
        //接口级别的权重
        Map<String, Integer> interfaceWeights = new LinkedHashMap<>();
        //方法级别的权重
        Map<String, Map<String, Integer>> methodWeights = new LinkedHashMap<>();
        for (String raw : entries) {
            String entry = raw.trim();
            //忽略注释行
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
        // 设置为只读
        Map<String, Map<String, Integer>> frozenMethods = new LinkedHashMap<>();
        for (Map.Entry<String, Map<String, Integer>> e : methodWeights.entrySet()) {
            frozenMethods.put(e.getKey(), Collections.unmodifiableMap(e.getValue()));
        }
        return new RoomWeightConfig(
                Collections.unmodifiableMap(interfaceWeights),
                Collections.unmodifiableMap(frozenMethods));
    }
}
