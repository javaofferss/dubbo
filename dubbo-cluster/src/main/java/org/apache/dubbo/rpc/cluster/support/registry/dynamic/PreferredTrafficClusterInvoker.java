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
import org.apache.dubbo.common.extension.ExtensionLoader;
import org.apache.dubbo.common.logger.Logger;
import org.apache.dubbo.common.logger.LoggerFactory;
import org.apache.dubbo.common.utils.StringUtils;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.Result;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.cluster.ClusterInvoker;
import org.apache.dubbo.rpc.cluster.Directory;
import org.apache.dubbo.rpc.cluster.LoadBalance;
import org.apache.dubbo.rpc.cluster.support.AbstractClusterInvoker;

import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

import static org.apache.dubbo.common.constants.CommonConstants.PREFERRED_KEY;
import static org.apache.dubbo.common.constants.RegistryConstants.REGISTRY_CLUSTER_KEY;
import static org.apache.dubbo.rpc.cluster.support.registry.dynamic.RoomWeightConfig.DEFAULT_SC;

/**
 * 机房分流. 最大100. 主机房默认是100. 采用最近机房分流策略. 不是精确分流.
 * 支持接口和方法级别。方法级别的优先级高于接口.
 * 配置方式：com.xiaomi.XX::.cluster-traffic 这个是key, value如下：只需要配置备用机房的信息即可.
 * <p>
 * backup:30  #备用机房的接口负责的流量
 * findOrder.backup:50 #更新粒度接口方法级别的流量配置
 * </p>
 *
 * @see DynamicConfigurationRoomWeightProvider
 */
public class PreferredTrafficClusterInvoker<T> extends AbstractClusterInvoker<T> {

    private static final Logger logger = LoggerFactory.getLogger(PreferredTrafficClusterInvoker.class);

    private static final int TOTAL = 100;

    /**
     * Suffix appended to the colon-separated service key to form the dynamic-configuration
     * key, mirroring Dubbo's governance-rule convention ({@code .condition-router},
     * {@code .tag-router}, ...). The resulting ZK path is
     * {@code /dubbo/config/dubbo/<serviceKey>.cluster-traffic}.
     */
    public static final String CLUSTER_TRAFFIC_SUFFIX = ".cluster-traffic";

    private RoomWeightProvider weightProvider;

    public PreferredTrafficClusterInvoker(Directory<T> directory) {
        super(directory);
        ExtensionLoader<RoomWeightProvider> loader = directory
                .getConsumerUrl()
                .getOrDefaultApplicationModel()
                .getExtensionLoader(RoomWeightProvider.class);
        if (loader.hasExtension("dynamic-configuration")) {
            weightProvider = loader.getExtension("dynamic-configuration");
        }
    }

    /**
     * Test-friendly constructor: injects a {@link RoomWeightProvider} directly, bypassing
     * SPI resolution and the config center so selection logic can be exercised in isolation.
     */
    PreferredTrafficClusterInvoker(Directory<T> directory, RoomWeightProvider weightProvider) {
        super(directory);
        this.weightProvider = weightProvider;
    }

    @Override
    @SuppressWarnings({"unchecked", "rawtypes"})
    public Result doInvoke(Invocation invocation, List<Invoker<T>> invokers, LoadBalance loadbalance)
            throws RpcException {
        if (invokers == null || invokers.isEmpty()) {
            throw new RpcException("No provider available for interface "
                    + getInterface().getName() + ", invokers is empty.");
        }

        String serviceKey = getUrl().getColonSeparatedKey();
        String configKey = serviceKey + CLUSTER_TRAFFIC_SUFFIX;
        RoomWeightConfig weights = weightProvider == null
                ? RoomWeightConfig.EMPTY
                : weightProvider.getRoomWeights(configKey, getUrl().getOrDefaultApplicationModel());

        // 方法级别高于接口级别 : method-level override > interface-level default > 0
        String methodName = invocation.getMethodName();

        //主机房 invoker.
        ClusterInvoker<T> preferredInvoker = null;

        //sc 取值范围 1-100
        int sc = ThreadLocalRandom.current().nextInt(TOTAL) + 1;
        ClusterInvoker<T> chosedInvoker = null;
        int chosedWeight = Integer.MAX_VALUE;
        for (Invoker<T> invoker : invokers) {
            ClusterInvoker<T> clusterInvoker = (ClusterInvoker<T>) invoker;
            URL registryUrl = clusterInvoker.getRegistryUrl();
            //标记preferred 作为主 机房，用于兜底流量. preferred 机房的权重 = 100
            if (registryUrl.getParameter(PREFERRED_KEY, false)) {
                // remember the preferred room; its weight is resolved after the sum
                if (preferredInvoker != null && logger.isWarnEnabled()) {
                    logger.warn("Multiple preferred registries found for " + serviceKey + "; the last one wins: "
                            + registryUrl);
                }
                preferredInvoker = clusterInvoker;
                continue;
            }
            //集群id. 即 dubbo.refistries.xxId , xxId 你自己随便写。只要保持唯一即可, 比如c3 或 ak 等
            String clusterId = registryUrl.getParameter(REGISTRY_CLUSTER_KEY);
            //获取权重
            int w = StringUtils.isNotEmpty(clusterId) ? weights.resolveWeight(methodName, clusterId) : DEFAULT_SC;
            // 注意：这里的机制是 最近 只要满足得分就可以。比如A机房设置的50， B机房设置的30，他俩加起来并不会用占用80的流量.
            // 而是B机房的30流量会从A机房的50流量中分出去. 也就是说A机房只负责20的流量了，即21-50的sc.
            // 注意：不要设置两个机房的数字一样。否则其中的一个永远得不到流量.
            if (sc <= w && chosedWeight > w) {
                chosedInvoker = clusterInvoker;
                chosedWeight = w;
            }

        }
        //主机房必须存在.
        if (preferredInvoker == null) {
            throw new RpcException("No preferred registry (preferred=true) configured for service "
                    + serviceKey
                    + "; preferred-traffic cluster requires exactly one preferred room.");
        }

        //选择最近的invoker
        if(chosedInvoker !=  null){
            return chosedInvoker.invoke(invocation);
        }

        // 这里和老rpc架构保持一致。即使机房下的实例不可用，依然会打进去流量。这时业务层会收到错误.
        return preferredInvoker.invoke(invocation);
    }

    //这里不用精确权重了。因为每次都要new int[] . 高qps场景下 young gc 理论会有开销.
//    @SuppressWarnings("unchecked")
//    private Invoker<T> weightedRandomPick(List<Invoker<T>> invokers, int[] weights) {
//        int total = 0;
//        for (int w : weights) {
//            if (w > 0) {
//                total += w;
//            }
//        }
//        if (total <= 0) {
//            // 兜底，如果所有机房的流量权重为0，则用主机房
//            for (int i = 0; i < invokers.size(); i++) {
//                ClusterInvoker<T> ci = (ClusterInvoker<T>) invokers.get(i);
//                if (ci.getRegistryUrl().getParameter(PREFERRED_KEY, false)) {
//                    return (Invoker<T>) ci;
//                }
//            }
//            //如果没有指定主机房，默认第一个作为主机房.
//            return (Invoker<T>) invokers.get(0);
//        }
//        int cursor = ThreadLocalRandom.current().nextInt(total);
//        int acc = 0;
//        for (int i = 0; i < invokers.size(); i++) {
//            if (weights[i] <= 0) {
//                continue;
//            }
//            acc += weights[i];
//            if (cursor < acc) {
//                return (Invoker<T>) invokers.get(i);
//            }
//        }
//        return (Invoker<T>) invokers.get(invokers.size() - 1);
//    }
}
