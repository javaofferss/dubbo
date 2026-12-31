/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.dubbo.rpc;

import org.apache.dubbo.common.URL;
import org.apache.dubbo.common.compiler.support.JavassistCompiler;

import java.io.IOException;
import java.io.StringReader;
import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.BiFunction;

import org.apache.dubbo.common.utils.ClassUtils;

import org.codehaus.commons.compiler.CompileException;
import org.codehaus.janino.SimpleCompiler;

import static org.apache.dubbo.common.constants.Thrift5Constants.*;

/**
 * 直接代理.
 */
public class RpcIfaceDirectProxy {

    //做一个缓存.
    static final Map<ClassLoader, Map<String, Class>> CACHE = new ConcurrentHashMap<>();

    static String PACKAGE = "package %s; \n";
    static String DEFAULT_IMPORT =
                      "import org.apache.dubbo.rpc.*;\n"
                    + "import java.util.concurrent.*;\n"
                    + "import java.util.*;\n"
                    + "import java.lang.*;\n";

    static String IMPORT = "import %s; \n";
    static String CLASS = "public class RpcIfaceDirectProxy$%s implements RpcIfaceBuilder, %s { \n";
    static String PRO1 = "java.util.Map context;\n";
    static String PRO2 = "Object client;\n";
    static String PRO3 = "RpcIfaceInterceptor rpcInterceptor = new RpcIfaceInterceptor();\n";

    static String C =
                    "public RpcIfaceDirectProxy$%s(java.util.Map context, Object client) { \n"
                    + "        this.context = context;"
                    +"         this.client = client;"
                    + " }";

    static String METHOD_BUILDER =
                "    public RpcIfaceBuilder buildRpcIface_XGCMJ(Map context, Object client) {"
                + "    return new RpcIfaceDirectProxy$%s(context, client);  "
                  + "}";

    static String METHOD = "\npublic %s %s( %s )";
    static String METHOD_E = " {";
    static String METHOD_I =
              " try { \n"
            + "     rpcInterceptor.before(context);\n";

    static String METHOD_I_RETURN =
              "     return ((%s)client).%s( %s ) ; \n";

    static String METHOD_I_VOID =
              "     ((%s)client).%s( %s ); \n";

    static String METHOD_I3 =
            "  } catch (Exception e) {\n"
            + "     throw new RuntimeException(e);\n"
            + " } finally {\n"
            + "     rpcInterceptor.over(context);\n"
            + " }";
    static String METHOD_END = "}";

    static String CLASS_END = "}";

    public static Class directProxy(Class type) throws Throwable {
        String typeName = type.getName();
        String packageName = type.getPackage().getName();
        int idx = Math.max(typeName.indexOf(THRIFT_ASYNC_IFACE), typeName.indexOf(THRIFT_IFACE));
        String serviceClassName = typeName.substring(0, idx);
        String simpleClassName = serviceClassName.substring(serviceClassName.lastIndexOf(".") + 1);

        String syncIfaceClassName = serviceClassName + THRIFT_IFACE;
        Class<?> syncIfaceClass = Class.forName(syncIfaceClassName);
        //转成导入类全命名
        String syncIfaceClassNameCode = syncIfaceClassName.replace("$", ".");

        // 生产代码.
        StringBuilder code = new StringBuilder();
        code.append(String.format(PACKAGE, packageName));
        code.append(DEFAULT_IMPORT);
        code.append(String.format(IMPORT, syncIfaceClassNameCode));
        code.append(String.format(CLASS, simpleClassName, syncIfaceClassNameCode));

        //添加属性
        code.append(PRO1);
        code.append(PRO2);
        code.append(PRO3);

        code.append(String.format(C, simpleClassName));
        code.append(String.format(METHOD_BUILDER,simpleClassName));

        // 实现抽象方法
        List<Method> declaredMethods = ClassUtils.getMethods(syncIfaceClass);
        processMethods(declaredMethods, code, syncIfaceClassNameCode);

        code.append(CLASS_END);
        SimpleCompiler compiler = new SimpleCompiler();
        compiler.setParentClassLoader(type.getClassLoader());
        Map<String, Class> stringClassMap = CACHE.computeIfAbsent(type.getClassLoader(), key -> new ConcurrentHashMap<>());
        return stringClassMap.computeIfAbsent(code.toString(), codeKey-> {
            System.out.println(codeKey);
            try {
                // 编译源代码
                compiler.cook(new StringReader(code.toString()));
                // 加载编译后的类
                Class<?> proxyClass =
                        compiler.getClassLoader().loadClass(packageName + ".RpcIfaceDirectProxy$" + simpleClassName);
                return proxyClass;
            }catch (Exception throwable){
                throw new RuntimeException(throwable);
            }
        });
    }

    private static void processMethods(List<Method> declaredMethods, StringBuilder code, String faceClassNameCode) {
        for (Method method : declaredMethods) {
            if (Modifier.isAbstract(method.getModifiers())) {
                String throwsClause = ClassUtils.getThrowsClause(method);
                // 获取返回类型;
                Class<?> returnType = method.getReturnType();
                String methodName = method.getName();
                // 获取参数类型
                Class<?>[] parameterTypes = method.getParameterTypes();
                StringBuilder pcs = new StringBuilder();
                StringBuilder pcObjs = new StringBuilder();
                String arg = "arg";
                int position = 0;
                for (Class pc : parameterTypes) {
                    if (position != 0) {
                        pcs.append(",");
                        pcObjs.append(",");
                    }
                    pcs.append("final ");
                    pcs.append(pc.getName());
                    pcs.append(" ");
                    pcs.append(arg);
                    pcs.append(position);

                    pcObjs.append(arg);
                    pcObjs.append(position);

                    position++;
                }
                // 拼装代码
                code.append(String.format(METHOD, returnType.getName(), methodName, pcs));
                code.append(METHOD_E);
                code.append(METHOD_I);
                if (returnType == Void.class || returnType == void.class) {
                    code.append(
                            String.format(METHOD_I_VOID, faceClassNameCode, methodName, pcObjs));
                } else {
                    code.append(String.format(
                            METHOD_I_RETURN,
                            faceClassNameCode,
                            methodName,
                            pcObjs));
                }
                code.append(String.format(METHOD_I3));
                code.append(METHOD_END);
            }
        }
    }

    public static <T> T getProxyObject(Class clazz, Map context, Object client) {
        try {
            Class proxyClass = directProxy(clazz);
            Constructor declaredConstructors = proxyClass.getDeclaredConstructor(
                    Map.class, Object.class);
            Object o = declaredConstructors.newInstance(context, client);
            return (T) o;
        } catch (Throwable throwable) {
            // 这里可以退化成动态代理
            throwable.printStackTrace();
        }
        return getJdkProxyObject(clazz, context, client);
    }

    public static <T> T getJdkProxyObject(Class clazz, Map context, Object client){
        Class<?>[] interfaces = null;
        if (clazz.isInterface()) {
            interfaces = new Class<?>[] {clazz};
        } else {
            interfaces = clazz.getInterfaces();
        }
        Class<?>[] ins = new Class[interfaces.length+1];
        for(int i=0; i< interfaces.length; i++){
            ins[i] = interfaces[i];
        }
        ins[ins.length-1] = RpcIfaceBuilder.class;

        RpcIfaceJdkProxy proxy = new RpcIfaceJdkProxy(clazz, context, client);
        return (T) Proxy.newProxyInstance(clazz.getClassLoader(), ins, proxy);
    }

    /**
     * jdk 动态代理作为直接代理兜底. 如果直接代理创建成功不会走这里.
     */
    static class RpcIfaceJdkProxy implements InvocationHandler, RpcIfaceBuilder{
        private Map context;
        private Object client;
        private Class ifaceClass;
        private RpcIfaceInterceptor rpcIfaceInterceptor = new RpcIfaceInterceptor();

        public RpcIfaceJdkProxy(Class ifaceClass, Map context, Object client) {
            this.context = context;
            this.client = client;
            this.ifaceClass = ifaceClass;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if("buildRpcIface_XGCMJ".equals(method.getName())){
                //这里就不做类型校验了。如果有错直接throw 即可.
                return buildRpcIface_XGCMJ((Map)args[0], args[1]);
            }

            //下面才是真实的rpc
            try {
                this.rpcIfaceInterceptor.before(this.context);
                return method.invoke(client, args);
            }catch (Exception e) {
                throw  e;
            }finally {
                this.rpcIfaceInterceptor.over(this.context);
            }
        }

        @Override
        public RpcIfaceBuilder buildRpcIface_XGCMJ(Map context, Object client) {
            return getJdkProxyObject(ifaceClass,  context,  client);
        }
    }

}
