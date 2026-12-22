package org.apache.dubbo.rpc;

import org.apache.dubbo.common.constants.CommonConstants;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * create by cmj on 00:31
 * 此类的作用：将 RpcContext.getClientAttachment().setAttachment(k, v);功能进行了
 * 内部封装。并且此类的优先级高于  RpcContext.getClientAttachment().setAttachment(k, v);
 * 在调用setDubboTag时等价于调用 RpcContext.getClientAttachment().setAttachment("dubbo.tag", xx);
 *
 * 并且此类可以作为单例对象。提前设置好上下文信息。在每次调用rpc方法时会将提前设置好的上下文信息进行填充.
 *
 */
public class RpcIface<T> {

    //dubbo生成的客户端bean
    private T reference;

    //Iface原始接口类
    private Class orgIface;

    //上下文构造器.
    private RpcIfaceBuilder rpcIfaceBuilder;

    private RpcIface(T reference, Class orgIface) {
        this.reference = reference;
        this.orgIface = orgIface;
        this.rpcIfaceBuilder = RpcIfaceDirectProxy.getProxyObject(orgIface, Collections.EMPTY_MAP, reference);
    }

    private RpcIface() {}

    public RpcIface<T> setTimeOut(long timeOut) {
        RpcIfaceProxy rpcIfaceProxy = new RpcIfaceProxy(reference,this.rpcIfaceBuilder);
        rpcIfaceProxy.setTimeOut(timeOut);
        return rpcIfaceProxy;
    }

    public RpcIface<T> setDubboTag(String tag){
        RpcIfaceProxy rpcIfaceProxy = new RpcIfaceProxy(reference, this.rpcIfaceBuilder);
        rpcIfaceProxy.setDubboTag(tag);
        return rpcIfaceProxy;
    }

    /**
     * 这个是无上下文的dubbo原始client.
     * @return
     */
    public T rpcCall(){
        return reference;
    }

    static class RpcIfaceProxy<T> extends RpcIface<T>{
        //存上文信息.
        private Map<String, Object> context = new HashMap<>();
        //每次执行rpcCall时创建一个新的rpc包装对象。将上下文信息封装进去不可变.
        private RpcIfaceBuilder rpcIfaceBuilder;
        //真正的rpc dubbo 客户端对象.
        private Object reference;

        private RpcIfaceProxy(T reference, RpcIfaceBuilder rpcIfaceBuilder) {
            this.reference = reference;
            this.rpcIfaceBuilder = rpcIfaceBuilder;
        }

        @Override
        public RpcIface<T> setTimeOut(long timeOut) {
            context.put(CommonConstants.TIMEOUT_KEY, timeOut);
            return this;
        }

        @Override
        public RpcIface<T> setDubboTag(String tag) {
            context.put(CommonConstants.TAG_KEY, tag);
            return this;
        }

        @Override
        public T rpcCall() {
            //由builder创建真实的rpc代理
            return (T) rpcIfaceBuilder.buildRpcIface_XGCMJ(Collections.unmodifiableMap(context), this.reference);
        }
    }
}
