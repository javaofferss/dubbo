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

import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.extension.SPI;
import org.apache.dubbo.rpc.model.ScopeModel;

/**
 * Supplies <b>per-interface</b> room (registry) traffic weights at runtime, so that
 * primary/backup traffic can be split by ratio <b>without restarting</b>.
 *
 * <h3>Contract</h3>
 * <ul>
 *   <li>The map key is the <em>registry cluster id</em> — the value of the
 *       {@code REGISTRY_CLUSTER} url parameter on each sub {@code ClusterInvoker}'s
 *       {@code getRegistryUrl()} (from {@code RegistryConfig#getId()}, e.g.
 *       {@code "backup"}).</li>
 *   <li>The value is the traffic percentage (out of 100) to route to that room.</li>
 *   <li><b>Only non-preferred rooms may appear.</b> A weight for the
 *       {@code preferred=true} room is ignored by the caller — the preferred room
 *       always absorbs the remainder ({@code 100 - sum(configured)}).</li>
 *   <li>{@link #getRoomWeights(String)} must be cheap and thread-safe: called on every
 *       invocation. It is a pure cache read — wiring and initial load happen once in
 *       {@link #init(String, ScopeModel)}.</li>
 * </ul>
 *
 * <p>The {@code configKey} follows Dubbo's governance-rule convention:
 * {@code <colonSeparatedServiceKey>.cluster-traffic}, e.g.
 * {@code com.foo.BarService::.cluster-traffic} (empty version/group). It is used both as
 * the dynamic-configuration key and as the cache key.
 *
 * <p>用法：每个 {@code PreferredTrafficClusterInvoker} 实例在构造时调用一次
 * {@link #init(String, ScopeModel)} 注册监听并同步预加载初始配置；之后每次调用走
 * {@link #getRoomWeights(String)} 纯读 cache。
 *
 * 主要用于动态感知机房的流量配置信息.
 *
 * @see PreferredTrafficClusterInvoker
 */
@SPI("dynamic-configuration")
public interface RoomWeightProvider {

    /**
     * 初始化配置信息, 监听配置信息更改.
     *
     * @param serviceKey  配置key:  com.foo.BarService:: {@link URL#getColonSeparatedKey()}.
     *                    此key会被处理为 configKey = serviceKey.cluster-traffic. 通过configKey查询配置信息
     * @param scopeModel 用于定位动态配置并注册监听.
     */
    void init(String serviceKey, ScopeModel scopeModel);

    /**
     * 获取权重信息
     * @param serviceKey {@link URL#getColonSeparatedKey()}.
     * @return RoomWeightConfig
     */
    RoomWeightConfig getRoomWeights(String serviceKey);
}
