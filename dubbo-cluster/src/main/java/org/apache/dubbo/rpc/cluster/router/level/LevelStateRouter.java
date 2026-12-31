package org.apache.dubbo.rpc.cluster.router.level;

import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.utils.CollectionUtils;
import org.apache.dubbo.common.utils.Holder;
import org.apache.dubbo.common.utils.StringUtils;
import org.apache.dubbo.rpc.Invocation;
import org.apache.dubbo.rpc.Invoker;
import org.apache.dubbo.rpc.RpcException;
import org.apache.dubbo.rpc.cluster.router.RouterSnapshotNode;
import org.apache.dubbo.rpc.cluster.router.state.AbstractStateRouter;
import org.apache.dubbo.rpc.cluster.router.state.BitList;

import java.util.ArrayList;

import static org.apache.dubbo.common.constants.CommonConstants.LEVEL_KEY;
import static org.apache.dubbo.common.constants.CommonConstants.TAG_KEY;

/**
 * 支持小米自定义的level级别.
 * 该级别在{@link org.apache.dubbo.rpc.cluster.router.tag.TagStateRouter} 之后。
 * 先通过tag 或者 backup.tag 选出invoker. 然后再通过level选出.
 * create by cmj
 */
public class LevelStateRouter<T> extends AbstractStateRouter<T> {

    public static final int DEFAULT_LEVEL = 10;

    public LevelStateRouter(URL url) {
        super(url);
    }

    @Override
    protected BitList<Invoker<T>> doRoute(
            BitList<Invoker<T>> invokers,
            URL url,
            Invocation invocation,
            boolean needToPrintMessage,
            Holder<RouterSnapshotNode<T>> routerSnapshotNodeHolder,
            Holder<String> messageHolder) throws RpcException {
        if (CollectionUtils.isEmpty(invokers)) {
            if (needToPrintMessage) {
                messageHolder.set("Directly Return. Reason: Invokers from previous router is empty.");
            }
            return invokers;
        }
        Object requestLevelObj = invocation.getObjectAttachment(LEVEL_KEY) == null ?
                url.getParameter(LEVEL_KEY) : invocation.getObjectAttachment(LEVEL_KEY);
        int requestLevel = DEFAULT_LEVEL;
        if(requestLevelObj instanceof Number) {
            requestLevel = ((Number) requestLevelObj).intValue();
        }
        if (requestLevelObj instanceof String
                && StringUtils.isNotBlank((String)requestLevelObj)
                && StringUtils.isNumber((String)requestLevelObj)) {
            requestLevel = StringUtils.parseInteger((String)requestLevelObj);
        }

        //查找最近大于requestLevel的invoker.
        //将invoker按照provider 端的 level进行分组. 这里不用TreeMap分组了。直接最近线性查找性能更好.
        ArrayList<Invoker<T>> minLevels = new ArrayList<>();
        int minLevel = Integer.MAX_VALUE;
        for (Invoker<T> invoker : invokers) {
            //获取提供者的leve. 如果没有配置则默认为10. 最大值目前没有做限制.
            int invokerLevel = invoker.getUrl().getParameter(LEVEL_KEY, DEFAULT_LEVEL);
            //如果requestLevel <= invokerLevel < minLevel 则重置 minLevel = invokerLevel
            if (requestLevel <= invokerLevel && invokerLevel < minLevel) {
                minLevel = invokerLevel;
                minLevels.clear();
            }

            if (invokerLevel == minLevel) {
                minLevels.add(invoker);
            }
        }

        return new BitList<>(minLevels);
    }

}
