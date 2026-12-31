package org.apache.dubbo.common.constants;

/**
 * create by cmj
 * thrift5 公共常量
 */
public interface Thrift5Constants {

     int DEFAULT_PORT = 40880;
     String NAME = "thrift5";
     String THRIFT_ASYNC_IFACE_OPEN = "AsyncIface";
     String THRIFT_IFACE = "$Iface";
    // 注意早期的0.5版本AsyncIface只支持客户端使用。服务端不支持实现.
     String THRIFT_ASYNC_IFACE = "$AsyncIface";
     String THRIFT_PROCESSOR = "$Processor";
     String THRIFT_CLIENT = "$Client";
    // AsyncClient
    String THRIFT_ASYNC_CLIENT = "$AsyncClient";

    /**
     * 支持小米自定义的tace-id传输.
     */
    String TRACE_ID = "xiami-trace-id";
}
