package org.apache.dubbo.xiaomi;

import com.xiaomi.miliao.zookeeper.EnvironmentType;
import com.xiaomi.miliao.zookeeper.ZKSettings;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * 工具类。用于与小米的ZK 工具兼容.
 * 实现类参考：{@link com.xiaomi.miliao.zookeeper.ZKFacade}
 */
public class XiaomiZkUtils {
    private static final ZKSettings SETTINGS = new ZKSettings();
    /**
     * 存储一下zk别名. 比如 ak 映射为 aksrv.
     * 只在类加载时机初始化. 不对外提供写的操作方法，这里就不用 unmodifiableMap 了.
     */
    private static final Map<String, String> ALIAS = new HashMap<>();
    static {
        //提前加载项目中的默认配置. 比如默认的zk 名称 (通常在zookeeper.properties中的zookeeper.host=xx).
        SETTINGS.loadSettings();
        ALIAS.put("ak", "aksrv");
    }

    /**
     * 获取小米项目中默认配置的zk.
     * (通常在zookeeper.properties中的zookeeper.host=xx).
     * @return zk 的名称
     */
    public static String getDefaultZkName() {
        return SETTINGS.getDefaultHost();
    }

    /**
     * 通过zk的名称获取。这个名字指 {@link com.xiaomi.miliao.zookeeper.EnvironmentType} 中的name.
     * 本质上是小米jar包中的 zookeeper_services.properties文件中内容的前缀.比如 c3 这个名称对应
     * c3.zookeeper.domain=c3srv.zk.hadoop.srv:11000 这条数据.
     * c3.zookeeper.domain 这个为key. 前缀为c3. 而zookeeper.domain 为公共后缀.
     * @param zkName c3
     * @return servers
     */
    public static String getZkServersByName(String zkName){
        return SETTINGS.getZKServers(EnvironmentType.valueOf(ALIAS.getOrDefault(zkName, zkName)));
    }

    /**
     * 获取项目中默认配置的zk服务地址.
     * (通常在自己项目中的 zookeeper.properties中的zookeeper.host=xx).
     * @return servers
     */
    public static String getDefaultZkServers(){
        return getZkServersByName(getDefaultZkName());
    }

}
