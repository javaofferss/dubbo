package org.apache.dubbo.xiaomi;

import org.apache.dubbo.common.utils.StringUtils;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * 工具类。用于注册中心别名转换.
 * 实现类参考：{@link com.xiaomi.miliao.zookeeper.ZKFacade}
 */
public class XiaomiRegistryAddressUtils {

    private static Map<String, String> REGISTER_ADDRESS = new HashMap<>();

    static {
        //遍历，填充进去.
        for (XiaomiRegisterCenterAddress centerAddress : XiaomiRegisterCenterAddress.ALL) {
            if (REGISTER_ADDRESS.put(centerAddress.getName().toUpperCase(), centerAddress.getAddress()) != null) {
                throw new RuntimeException("Duplicate keys appeared " + centerAddress.getName());
            }
        }
        //声明不可修改.
        REGISTER_ADDRESS = Collections.unmodifiableMap(REGISTER_ADDRESS);
    }

    /**
     * 从缓存中找注册地址.
     * @param address address
     * @param defaultAddress defaultAddress
     * @return address
     */
    public static String getAddressOrDefault(String address, String defaultAddress){
        if(StringUtils.isBlank(address)){
            return address;
        }
        return REGISTER_ADDRESS.getOrDefault(address.toUpperCase(), defaultAddress);
    }
}
