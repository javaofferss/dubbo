package org.apache.dubbo.common.constants;

/**
 * create by cmj
 * thrift5 公共常量
 */
public interface Thrift5Constants {

    public static final int DEFAULT_PORT = 40880;
    public static final String NAME = "thrift5";
    public static final String THRIFT_ASYNC_IFACE_OPEN = "AsyncIface";
    public static final String THRIFT_IFACE = "$Iface";
    // 注意早期的0.5版本AsyncIface只支持客户端使用。服务端不支持实现.
    public static final String THRIFT_ASYNC_IFACE = "$AsyncIface";
    public static final String THRIFT_PROCESSOR = "$Processor";
    public static final String THRIFT_CLIENT = "$Client";
    // AsyncClient
    public static final String THRIFT_ASYNC_CLIENT = "$AsyncClient";
}
