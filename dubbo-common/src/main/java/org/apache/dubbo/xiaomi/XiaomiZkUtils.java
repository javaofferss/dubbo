package org.apache.dubbo.xiaomi;

import com.xiaomi.miliao.zookeeper.EnvironmentType;
import com.xiaomi.miliao.zookeeper.ZKSettings;

import org.apache.dubbo.xiaomi.XiaomiRegisterCenterAddress.XiaomiNacosAddress;
import org.apache.dubbo.xiaomi.XiaomiRegisterCenterAddress.XiaomiZookeeperAddress;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * 工具类。用于注册中心别名转换.
 * 实现类参考：{@link com.xiaomi.miliao.zookeeper.ZKFacade}
 */
public class XiaomiZkUtils {

    private static Map<String, String> REGISTER_ADDRESS = new HashMap<>();

    static {
        //遍历，填充进去.
        for (XiaomiRegisterCenterAddress centerAddress : XiaomiRegisterCenterAddress.ALL) {
            if (REGISTER_ADDRESS.put(centerAddress.getName().toUpperCase(), centerAddress.getAddress()) != null) {
                throw new RuntimeException("Duplicate keys appeared " + centerAddress.getName());
            }
        }

        //...其他的注册中心地址...将来可以在这里写.

        //声明不可修改.
        REGISTER_ADDRESS = Collections.unmodifiableMap(REGISTER_ADDRESS);

    }

    public static String getAddressOrDefault(String address, String defaultAddress){
        return REGISTER_ADDRESS.getOrDefault(address, defaultAddress);
    }
}
