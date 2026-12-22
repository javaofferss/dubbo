package org.apache.dubbo.rpc;

import java.util.Map;

/**
 * 避免每次反射创建对象.
 */
public interface RpcIfaceBuilder {

    /**
     * 类似于clone.
     * 注意：这里的方法名字后主故意加了一个下划线 _XGCMJ , 主要就是担心和 thrift Iface中 的方法重名.
     * 
     * @param content
     * @param client
     * @return
     */
    RpcIfaceBuilder buildRpcIface_XGCMJ(Map content, Object client);

}
