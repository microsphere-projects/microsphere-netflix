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
package io.microsphere.netflix.eureka.client.spring.cloud.autoconfigure;

import com.netflix.appinfo.ApplicationInfoManager;
import com.netflix.appinfo.InstanceInfo;
import com.netflix.discovery.AbstractDiscoveryClientOptionalArgs;
import com.netflix.discovery.DiscoveryClient;
import com.netflix.discovery.EurekaClient;
import com.netflix.discovery.EurekaClientConfig;
import com.netflix.discovery.shared.Application;
import com.netflix.discovery.shared.Applications;
import com.netflix.discovery.shared.transport.jersey.TransportClientFactories;
import io.microsphere.netflix.eureka.client.spring.cloud.condition.ConditionalOnEurekaClientAvailable;
import org.aopalliance.intercept.MethodInterceptor;
import org.aopalliance.intercept.MethodInvocation;
import org.springframework.aop.PointcutAdvisor;
import org.springframework.aop.support.NameMatchMethodPointcutAdvisor;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfigureAfter;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.cloud.client.ConditionalOnDiscoveryEnabled;
import org.springframework.cloud.client.discovery.event.InstanceRegisteredEvent;
import org.springframework.cloud.netflix.eureka.CloudEurekaClient;
import org.springframework.cloud.netflix.eureka.EurekaClientConfigBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Role;
import org.springframework.context.event.EventListener;

import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static io.microsphere.netflix.eureka.client.constants.PropertyConstants.EUREKA_CLIENT_MULTIPLE_PROPERTY_NAME;
import static io.microsphere.netflix.eureka.client.spring.cloud.autoconfigure.MultipleEurekaClientAutoConfiguration.EurekaClientMethodInterceptor.GET_APPLICATIONS_METHOD_NAME;
import static io.microsphere.netflix.eureka.client.spring.cloud.autoconfigure.MultipleEurekaClientAutoConfiguration.EurekaClientMethodInterceptor.GET_INSTANCES_BY_VIP_ADDRESS_METHOD_NAME;
import static org.springframework.aop.support.AopUtils.isAopProxy;
import static org.springframework.beans.BeanUtils.copyProperties;
import static org.springframework.beans.factory.config.BeanDefinition.ROLE_INFRASTRUCTURE;
import static org.springframework.cloud.netflix.eureka.EurekaClientConfigBean.DEFAULT_ZONE;

/**
 * Auto-Configuration class to support multiple {@link EurekaClient} instances
 *
 * @author <a href="mailto:mercyblitz@gmail.com">Mercy</a>
 * @see org.springframework.cloud.netflix.eureka.EurekaClientAutoConfiguration
 * @see org.springframework.cloud.netflix.eureka.config.DiscoveryClientOptionalArgsConfiguration
 * @since 1.0.0
 */
@Configuration(proxyBeanMethods = false)
@ConditionalOnDiscoveryEnabled
@ConditionalOnEurekaClientAvailable
@ConditionalOnProperty(name = EUREKA_CLIENT_MULTIPLE_PROPERTY_NAME)
@AutoConfigureAfter(name = {
        "org.springframework.cloud.netflix.eureka.EurekaClientAutoConfiguration",
        "org.springframework.cloud.netflix.eureka.config.DiscoveryClientOptionalArgsConfiguration"
})
@Import(value = {
        MultipleEurekaClientAutoConfiguration.EventConfig.class
})
public class MultipleEurekaClientAutoConfiguration {

    private final ObjectProvider<ApplicationInfoManager> applicationInfoManager;

    private final ObjectProvider<EurekaClientConfig> eurekaClientConfig;

    private final ObjectProvider<TransportClientFactories> transportClientFactories;

    private final ObjectProvider<AbstractDiscoveryClientOptionalArgs<?>> optionalArgs;

    private final ObjectProvider<EurekaClient> eurekaClientObjectProvider;

    private List<EurekaClient> eurekaClients; // The EurekaClient list used as local storage

    public MultipleEurekaClientAutoConfiguration(ObjectProvider<ApplicationInfoManager> applicationInfoManager,
                                                 ObjectProvider<EurekaClientConfig> eurekaClientConfig,
                                                 ObjectProvider<TransportClientFactories> transportClientFactories,
                                                 ObjectProvider<AbstractDiscoveryClientOptionalArgs<?>> optionalArgs,
                                                 ObjectProvider<EurekaClient> eurekaClientObjectProvider) {
        this.applicationInfoManager = applicationInfoManager;
        this.eurekaClientConfig = eurekaClientConfig;
        this.transportClientFactories = transportClientFactories;
        this.optionalArgs = optionalArgs;
        this.eurekaClientObjectProvider = eurekaClientObjectProvider;
    }

    @Bean
    @Role(ROLE_INFRASTRUCTURE)
    public PointcutAdvisor eurekaClientAdvisor() {
        NameMatchMethodPointcutAdvisor advisor = new NameMatchMethodPointcutAdvisor();
        advisor.setClassFilter(clazz -> CloudEurekaClient.class.isAssignableFrom(clazz));
        advisor.addMethodName(GET_APPLICATIONS_METHOD_NAME);
        advisor.addMethodName(GET_INSTANCES_BY_VIP_ADDRESS_METHOD_NAME);
        advisor.setAdvice(new EurekaClientMethodInterceptor());
        return advisor;
    }

    class EurekaClientMethodInterceptor implements MethodInterceptor {

        public static final String GET_APPLICATIONS_METHOD_NAME = "getApplications";

        public static final String GET_INSTANCES_BY_VIP_ADDRESS_METHOD_NAME = "getInstancesByVipAddress";

        @Override
        public Object invoke(MethodInvocation invocation) throws Throwable {
            initEurekaClients();
            Method method = invocation.getMethod();
            String methodName = method.getName();
            switch (methodName) {
                case GET_APPLICATIONS_METHOD_NAME:
                    return doGetApplications(invocation, method);
                case GET_INSTANCES_BY_VIP_ADDRESS_METHOD_NAME:
                    return doGetInstancesByVipAddress(invocation, method);
                default:
                    return invocation.proceed();
            }
        }

        private Object doGetApplications(MethodInvocation invocation, Method method) throws Throwable {
            Applications combinedApplications = new Applications();
            for (EurekaClient eurekaClient : eurekaClients) {
                final Applications applications;
                if (isAopProxy(eurekaClient)) {
                    applications = (Applications) invocation.proceed();
                } else {
                    Object[] args = invocation.getArguments();
                    applications = (Applications) method.invoke(eurekaClient, args);
                }
                for (Application application : applications.getRegisteredApplications()) {
                    combinedApplications.addApplication(application);
                }
            }

            return combinedApplications;
        }

        private Object doGetInstancesByVipAddress(MethodInvocation invocation, Method method) throws Throwable {
            List<InstanceInfo> combinedInstances = new ArrayList<>();
            for (EurekaClient eurekaClient : eurekaClients) {
                final List<InstanceInfo> infos;
                if (isAopProxy(eurekaClient)) {
                    infos = (List<InstanceInfo>) invocation.proceed();
                } else {
                    Object[] args = invocation.getArguments();
                    infos = (List<InstanceInfo>) method.invoke(eurekaClient, args);
                }
                combinedInstances.addAll(infos);
            }
            return combinedInstances;
        }
    }

    @ConditionalOnClass(InstanceRegisteredEvent.class)
    class EventConfig {

        @EventListener(InstanceRegisteredEvent.class)
        public void onInstanceRegisteredEvent(InstanceRegisteredEvent event) {
            initEurekaClients();
        }
    }

    private void initEurekaClients() {
        if (eurekaClients == null) {
            EurekaClientConfig eurekaClientConfig = this.eurekaClientConfig.getIfAvailable();
            List<String> serviceUrls = eurekaClientConfig.getEurekaServerServiceUrls(DEFAULT_ZONE);
            eurekaClients = new ArrayList<>(serviceUrls.size());
            eurekaClients.add(eurekaClientObjectProvider.getIfAvailable());
            // Add the customized EurekaClients
            for (int i = 1; i < serviceUrls.size(); i++) {
                eurekaClients.add(createCustomizedEurekaClient(eurekaClientConfig, i));
            }
        }
    }

    private EurekaClient createCustomizedEurekaClient(EurekaClientConfig eurekaClientConfig, int index) {
        EurekaClientConfig customizedEurekaClientConfig = customizeEurekaClientConfig(eurekaClientConfig, index);
        EurekaClient eurekaClient = new DiscoveryClient(this.applicationInfoManager.getIfAvailable(),
                customizedEurekaClientConfig, this.transportClientFactories.getIfAvailable(), this.optionalArgs.getIfAvailable());
        return eurekaClient;
    }

    private EurekaClientConfig customizeEurekaClientConfig(EurekaClientConfig eurekaClientConfig, int index) {
        EurekaClientConfigBean copy = new EurekaClientConfigBean();
        copyProperties(eurekaClientConfig, copy);
        // Reset service URL
        Map<String, String> serviceUrlsMap = copy.getServiceUrl();
        for (Map.Entry<String, String> entry : serviceUrlsMap.entrySet()) {
            String zone = entry.getKey();
            List<String> serviceUrls = eurekaClientConfig.getEurekaServerServiceUrls(zone);
            String serviceUrl = serviceUrls.get(index);
            entry.setValue(serviceUrl);
        }
        return copy;
    }

    public List<EurekaClient> getEurekaClients() {
        return eurekaClients;
    }
}
