package org.apache.dubbo.xiaomi;

import com.google.common.collect.Lists;

import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * 小米的注册中心地址. 逻辑参考实现类参考：{@code com.xiaomi.miliao.zookeeper.ZKFacade}
 * 小米的 xiaomi-common-zookeeper jar包里面的技术已经淘汰了(github 官方都停止维护了).
 *
 * TIP: 本质上这部分不应该维护在rpc框架里的。本应该有专门的xiaomi维护团队 打成环境变量给使用zk的团队自动集成.
 * 在项目中不需要写显示地址，直接使用环境变量即可。比如 address: ${c3}. 但是这部分能力目前没有.
 * 当前使用spring-cloud的新项目已经直接使用了显示地址了，比如c3的地址：c3srv.zk.hadoop.srv:11000.
 * 但是有部分古老项目使用的是别名，比如c3, 然后工具类通过小米工具包查询出地址是 c3srv.zk.hadoop.srv:11000.
 * 我觉得直接写地址和开源对齐挺好的。但宝哥担心老项目在使用dubbo-rpc时写显示地址容易出错, 最终决定将这部分别名转换放到rpc框架中.
 * 特别需要关注：后续有新的zk、nacos等新的注册地址。要记得在此类上进行添加别名。否则无法使用. 切记、切记、切记。
 *
 * 注意在此类中定义的所有 KEY 要全局唯一. 不允许有任何重复. 这里的枚举类只是用作模块划分. 不同枚举之间的key也不要相同.
 * 比如：XiaomiZookeeperAddress 中有C3. 则XiaomiNacosAddress中就不允许有C3了
 */
public interface XiaomiRegisterCenterAddress {

    //全部都在这里.
    List<XiaomiRegisterCenterAddress> ALL = Stream
            .concat(Arrays.stream(XiaomiZookeeperAddress.values()),
                    Arrays.stream(XiaomiNacosAddress.values()))
            .collect(Collectors.toList());

    /**
     * 获取地址.
     * @return 地址
     */
    String getAddress();

    /**
     * 获取别名.
     * @return 别名
     */
    String getName();

    /**
     * 定义小米的zookeeper地址.
     * 这里的数据来自 xiaomi-common-zookeeper jar包中的 zookeeper_servers.properties. 这个文件已经不维护了
     * 最全的在这里： https://zkview.d.xiaomi.net/ . 不在的枚举的可以自己补充.
     * 注意：dubbo中没有保留原xiaomi-common-zookeeper包中的自动配接后缀.zk.hadoop.srv:11000这个逻辑。
     * 因为dubbo 不止面向的是zk。 还有nacos、ectl等.
     */
     enum XiaomiZookeeperAddress implements XiaomiRegisterCenterAddress {
        ONEBOX("zookeeper://tjwqonebox.zk.hadoop.srv:2182"),
        STAGING("zookeeper://tjwqstaging.zk.hadoop.srv:2181"),
        STRESS("zookeeper://wccstress.zk.hadoop.srv:2181"),
        LUGU("zookeeper://lgsrv.zk.hadoop.srv:11000"),
        AWS_OR("zookeeper://azorsrv.zk.hadoop.srv:11000"),
        AWS_SGP("zookeeper://azsgsrv.zk.hadoop.srv:11000"),
        C3("zookeeper://c3srv.zk.hadoop.srv:11000"),
        AWS_BJ("zookeeper://azbjsrv.zk.hadoop.srv:11000"),
        C3_TST("zookeeper://c3tst.zk.hadoop.srv:11000"),
        KS_YZ1("zookeeper://ksyzsrv.zk.hadoop.srv:11000"),
        AWS_DE("zookeeper://azdesrv.zk.hadoop.srv:11000"),
        C301_PRC("zookeeper://c301prc.zk.hadoop.srv:11000"),
        C4("zookeeper://c401srv.zk.hadoop.srv:11000"),
        TJ_KSCN_HUYU("zookeeper://tjhysrv.zk.hadoop.srv:11000"),
        MSSHMICLOUDSRV("zookeeper://msshmicloudsrv.zk.hadoop.srv:11000"),
        TJ_STAGING("zookeeper://tjwqstaging.zk.hadoop.srv:11000"),
        C4_TST("zookeeper://c4tst.zk.hadoop.srv:11000"),
        C3_SRV("zookeeper://c3srv.zk.hadoop.srv:11000"),
        C3_SRV_OBSERVER("zookeeper://c3srv.observer.zk.hadoop.srv:11000"),
        C3_MICLOUDSRV("zookeeper://c3micloudsrv.zk.hadoop.srv:11000"),
        C3_MIUISRV("zookeeper://c3miuisrv.zk.hadoop.srv:11000"),
        C3_CLOUDSRV("zookeeper://c3cloudsrv.zk.hadoop.srv:11000"),
        C3_HUYUSRV("zookeeper://c3huyusrv.zk.hadoop.srv:11000"),
        C3_PRC_OBSERVER("zookeeper://c3prc.observer.zk.hadoop.srv:11000"),
        C303_PRC("zookeeper://c303prc.zk.hadoop.srv:11000"),
        C401_SRV("zookeeper://c401srv.zk.hadoop.srv:11000"),
        C4_MIUISRV("zookeeper://c4miuisrv.zk.hadoop.srv:11000"),
        C4_MICLOUDSRV("zookeeper://c4micloudsrv.zk.hadoop.srv:11000"),
        C4_CLOUDSRV("zookeeper://c4cloudsrv.zk.hadoop.srv:11000"),
        C4_HUYUSRV("zookeeper://c4huyusrv.zk.hadoop.srv:11000"),
        ALSG_STAGING("zookeeper://alsgstaging.zk.hadoop.srv:11000"),
        ALSG_COMMONSRV("zookeeper://alsgcommonsrv.zk.hadoop.srv:11000"),
        ALSG_MIUISRV("zookeeper://alsgmiuisrv.zk.hadoop.srv:11000"),
        ALSG_CLOUDSRV("zookeeper://alsgcloudsrv.zk.hadoop.srv:11000"),
        TJWQ_STAGING("zookeeper://tjwqstaging.zk.hadoop.srv:11000"),
        XNS_C3XNSSRV("zookeeper://c3xnssrv.zk.hadoop.srv:11000"),
        XNS_C4XNSSRV("zookeeper://c4xnssrv.zk.hadoop.srv:11000"),
        XNS_TJWQXNSSRV("zookeeper://tjwqxnssrv.zk.hadoop.srv:11000"),
        AZVRUSRV("zookeeper://azvrusrv.zk.hadoop.srv:11000"),
        AZVRUPRC("zookeeper://azvruprc.zk.hadoop.srv:11000"),
        C3_PRC("zookeeper://c3prc.zk.hadoop.srv:11000"),
        KSCN_TJ("zookeeper://tjwqsrv.zk.hadoop.srv:11000"),
        AZVRUCLOUDSRV("zookeeper://azvrucloudsrv.zk.hadoop.srv:11000"),
        AZMBCOMMONPRC("zookeeper://azmbcommonprc.zk.hadoop.srv:11000"),
        AZMBCLOUDSRV("zookeeper://azmbcloudsrv.zk.hadoop.srv:11000"),
        AZMBMIUISRV("zookeeper://azmbmiuisrv.zk.hadoop.srv:11000"),
        AZMBKAFKASRV("zookeeper://azmbkafkasrv.zk.hadoop.srv:11000"),
        AZMBSTORMPRC("zookeeper://azmbstormprc.zk.hadoop.srv:11000"),
        AKSRV("zookeeper://aksrv.zk.hadoop.srv:11000"),
        ;

        /**
         * 定义小米的zookeeper地址.
         */
        private String address;

        XiaomiZookeeperAddress(String address) {
            this.address = address;
        }

        @Override
        public String getAddress() {
            return this.address;
        }

        @Override
        public String getName() {
            return this.name();
        }
    }

    /**
     * Nacos配置
     */
    enum XiaomiNacosAddress implements XiaomiRegisterCenterAddress{

        ;

        /**
         * 定义小米的nacos地址.
         */
        private String address;

        XiaomiNacosAddress(String address) {
            this.address = address;
        }

        @Override
        public String getAddress() {
            return this.address;
        }

        @Override
        public String getName() {
            return this.name();
        }
    }

    //....其他的注册中心... 后续可以在下面追加.
}
