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
 *   <li>Implementations must be cheap and thread-safe: called on every invocation.</li>
 * </ul>
 *
 * <p>The {@code configKey} follows Dubbo's governance-rule convention:
 * {@code <colonSeparatedServiceKey>.cluster-traffic}, e.g.
 * {@code com.foo.BarService::.cluster-traffic} (empty version/group). It is used both as
 * the dynamic-configuration key and as the cache key.
 *
 * Mainly used to dynamically pick up the room traffic configuration.
 *
 * @see PreferredTrafficClusterInvoker
 */
@SPI("dynamic-configuration")
public interface RoomWeightProvider {

    /**
     * @param configKey  the dynamic-configuration key for this interface's room weights,
     *                   e.g. {@code com.foo.BarService::.cluster-traffic}.
     * @param scopeModel scope used to locate the application's dynamic configuration;
     *                   also used to subscribe to data changes for the configKey.
     * @return RoomWeightConfig
     */
    RoomWeightConfig getRoomWeights(String configKey, ScopeModel scopeModel);
}
