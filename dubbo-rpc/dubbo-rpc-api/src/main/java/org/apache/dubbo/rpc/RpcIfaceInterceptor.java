package org.apache.dubbo.rpc;

import org.apache.dubbo.common.constants.CommonConstants;

import java.util.Map;

/**
 * RpcIface 拦截器.
 * 虽然没有属性-暂时先不做单例模式.
 */
public class RpcIfaceInterceptor {

    /**
     * 执行之前放入上下文数据.
     * @param context
     */
    public void before(Map<String, Object> context){
        if(context != null){
            context.forEach((k,v)->{
                if(k!= null && v != null){
                    RpcContext.getClientAttachment().setAttachment(k, v);
                }
            });
        }
    }

    /**
     * 执行之后移除上下文数据.
     * @param context
     */
    public void over(Map<String, Object> context){
        if(context != null){
            context.forEach((k,v)->{
                if(k != null && v != null) {
                    RpcContext.getClientAttachment().removeAttachment(k);
                }
            });
        }
    }
}
