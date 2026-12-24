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
        String requestLevelStr = StringUtils.isEmpty(invocation.getAttachment(LEVEL_KEY))
                ? url.getParameter(LEVEL_KEY)
                : invocation.getAttachment(LEVEL_KEY);
        int requestLevel = DEFAULT_LEVEL;
        if(StringUtils.isNotBlank(requestLevelStr) && StringUtils.isNumber(requestLevelStr)){
            requestLevel = StringUtils.parseInteger(requestLevelStr);
        }

        //将invoker按照provider 端的 level进行分组.
        for(Invoker<T> invoker : invokers){
            int invokerLevel = invoker.getUrl().getParameter(LEVEL_KEY, DEFAULT_LEVEL);

        }

        return null;
    }


}
