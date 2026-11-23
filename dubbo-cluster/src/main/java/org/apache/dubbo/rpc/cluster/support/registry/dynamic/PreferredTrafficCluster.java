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

import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.cluster.Directory;
import org.apache.dubbo.rpc.cluster.support.AbstractClusterInvoker;
import org.apache.dubbo.rpc.cluster.support.wrapper.AbstractCluster;

/**
 * 参考：{@link org.apache.dubbo.rpc.cluster.support.registry.ZoneAwareCluster}
 * Cluster SPI ({@code preferred-traffic}) for {@link PreferredTrafficClusterInvoker}.
 *
 * <p>
 * dubbo:
 *   application:
 *     name: ${spring.application.name}
 *
 *   registries:
 *     c3:                                   # 主机房（primary）
 *       address: zookeeper://127.0.0.1:2181
 *       timeout: 30000
 *       cluster: preferred-traffic          # 多注册中心选路走本实现
 *       preferred: true                     # 主机房：吃剩余流量, 如果备用机房没有设置，则主机房是全部流量.
 *       use-as-config-center: true          # 让这台 ZK 兼任配置中心，切流规则存在这台
 *     ak:                                   # 备机房（backup）
 *       address: zookeeper://127.0.0.1:2182
 *       timeout: 30000
 *       cluster: preferred-traffic
 *       # preferred / weight 都不用设；权重只来自 ZK 配置
 *
 *   consumer:
 *     registry: c3,ak                       # 逗号分隔 = 同时订阅两个机房
 *   provider:
 *     registry: c3                          # provider 只注册到主机房
 * </p>
 */
public class PreferredTrafficCluster extends AbstractCluster {

    //实现类可以看  ReferenceConfig
    public static final String NAME = "preferred-traffic";

    @Override
    protected <T> AbstractClusterInvoker<T> doJoin(Directory<T> directory) throws RpcException {
        return new PreferredTrafficClusterInvoker<>(directory);
    }
}
