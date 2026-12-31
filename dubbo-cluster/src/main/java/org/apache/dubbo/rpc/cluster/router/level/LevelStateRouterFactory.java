package org.apache.dubbo.rpc.cluster.router.level;

import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.extension.Activate;
import org.apache.dubbo.rpc.cluster.router.state.CacheableStateRouterFactory;
import org.apache.dubbo.rpc.cluster.router.state.StateRouter;

/**
 * 支持level选取invoker.
 * 排序要在TagStateRouterFactory的后面。即当TagStateRouterFactory执行完毕之后才能
 * 执行LevelStateRouter.
 */
@Activate(order = 120)
public class LevelStateRouterFactory extends CacheableStateRouterFactory {

    @Override
    protected <T> StateRouter<T> createRouter(Class<T> interfaceClass, URL url) {
        return new LevelStateRouter<>(url);
    }
}
