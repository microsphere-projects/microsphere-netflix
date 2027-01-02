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
package io.microsphere.netflix.eureka.server.spring.cloud.tomcat.servlet.listener;

import com.netflix.appinfo.EurekaInstanceConfig;
import com.netflix.appinfo.InstanceInfo;
import com.netflix.discovery.converters.wrappers.CodecWrapper;
import com.netflix.eureka.EurekaServerContext;
import com.netflix.eureka.registry.PeerAwareInstanceRegistry;
import com.netflix.eureka.registry.PeerAwareInstanceRegistryImpl.Action;
import com.netflix.eureka.resources.ServerCodecs;
import io.microsphere.logging.Logger;
import io.microsphere.netflix.eureka.server.spring.cloud.EurekaServerProperties;
import jakarta.servlet.ServletContext;
import jakarta.servlet.ServletContextEvent;
import jakarta.servlet.ServletContextListener;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.cloud.netflix.eureka.server.event.EurekaInstanceCanceledEvent;
import org.springframework.cloud.netflix.eureka.server.event.EurekaInstanceRegisteredEvent;
import org.springframework.cloud.netflix.eureka.server.event.EurekaInstanceRenewedEvent;
import org.springframework.context.event.EventListener;

import java.io.IOException;
import java.util.Map;

import static com.netflix.eureka.registry.PeerAwareInstanceRegistryImpl.Action.Cancel;
import static com.netflix.eureka.registry.PeerAwareInstanceRegistryImpl.Action.Heartbeat;
import static com.netflix.eureka.registry.PeerAwareInstanceRegistryImpl.Action.Register;
import static io.microsphere.logging.LoggerFactory.getLogger;
import static java.lang.Thread.sleep;

/**
 * Customized Eureka Server listener
 *
 * @author <a href="mailto:mercyblitz@gmail.com">Mercy</a>
 * @see ReplicatedInstanceListener
 * @since 1.0.0
 */
public class EurekaServerListener implements ServletContextListener, DisposableBean {

    private static final Logger logger = getLogger(EurekaServerListener.class);

    private final EurekaInstanceConfig eurekaInstanceConfig;

    private final CodecWrapper codecWrapper;

    private final PeerAwareInstanceRegistry registry;

    private ServletContext servletContext;

    private final String instanceNamePrefix;

    private final String actionMetadataKey;

    private final long deregistrationDelay;

    volatile boolean deregistered = false;

    public EurekaServerListener(EurekaServerContext eurekaServerContext, EurekaInstanceConfig eurekaInstanceConfig,
                                EurekaServerProperties eurekaServerProperties) {
        this.eurekaInstanceConfig = eurekaInstanceConfig;
        this.codecWrapper = getCodecWrapper(eurekaServerContext);
        this.registry = getPeerAwareInstanceRegistry(eurekaServerContext);
        this.instanceNamePrefix = eurekaServerProperties.getInstanceNamePrefix();
        this.actionMetadataKey = eurekaServerProperties.getActionKey();
        this.deregistrationDelay = eurekaServerProperties.getDeregistrationDelay();
    }

    @Override
    public void contextInitialized(ServletContextEvent event) {
        this.servletContext = event.getServletContext();
    }

    @Override
    public void contextDestroyed(ServletContextEvent event) {
        destroy();
    }

    @Override
    public void destroy() {
        deregister();
    }

    public void deregister() {
        if (deregistered) {
            return;
        }
        String appName = eurekaInstanceConfig.getAppname().toUpperCase();
        String id = eurekaInstanceConfig.getInstanceId();
        InstanceInfo instance = registry.getInstanceByAppAndId(appName, id);
        if (instance == null) {
            logger.warn("No InstanceInfo was found by appName : {} and id : {}!", appName, id);
            return;
        }
        try {
            doReplicateInstance(instance, Cancel);
            sleep(deregistrationDelay);
            logger.info("The current instance [appName : '{}', id : '{}'] was deregistered after {}ms!", appName, id, deregistrationDelay);
        } catch (Throwable e) {
            logger.error(e.getMessage(), e);
        }
        deregistered = true;
    }

    @EventListener(EurekaInstanceRegisteredEvent.class)
    public void onEurekaInstanceRegisteredEvent(EurekaInstanceRegisteredEvent event) throws Throwable {
        if (event.isReplication()) {
            logger.trace("[Replication] The {} will be ignored!", event);
            return;
        }
        InstanceInfo instance = event.getInstanceInfo();
        replicateInstance(instance, Register);
    }

    @EventListener(EurekaInstanceCanceledEvent.class)
    public void onEurekaInstanceCanceledEvent(EurekaInstanceCanceledEvent event) throws Throwable {
        if (event.isReplication()) {
            logger.trace("[Replication] The {} will be ignored!", event);
            return;
        }
        String appName = event.getAppName();
        String serviceInstanceId = event.getServerId();
        InstanceInfo instance = registry.getInstanceByAppAndId(appName, serviceInstanceId);
        replicateInstance(instance, Cancel);
    }

    @EventListener(EurekaInstanceRenewedEvent.class)
    public void onEurekaInstanceRenewedEvent(EurekaInstanceRenewedEvent event) throws Throwable {
        if (event.isReplication()) {
            logger.trace("[Replication] The {} will be ignored!", event);
            return;
        }
        InstanceInfo instance = event.getInstanceInfo();
        replicateInstance(instance, Heartbeat);
    }

    static CodecWrapper getCodecWrapper(EurekaServerContext eurekaServerContext) {
        ServerCodecs serverCodecs = eurekaServerContext.getServerCodecs();
        CodecWrapper codecWrapper = serverCodecs.getFullJsonCodec();
        logger.info("The CodecWrapper was obtained : {}", codecWrapper);
        return codecWrapper;
    }

    static PeerAwareInstanceRegistry getPeerAwareInstanceRegistry(EurekaServerContext eurekaServerContext) {
        PeerAwareInstanceRegistry registry = eurekaServerContext.getRegistry();
        logger.info("The PeerAwareInstanceRegistry was obtained : {}", registry);
        return registry;
    }

    private void replicateInstance(InstanceInfo instance, Action action) throws IOException {
        if (instance == null) {
            return;
        }
        doReplicateInstance(instance, action);
        logger.info("[Action : '{}'] {} is about to be replicated!", action, instance);
    }

    void doReplicateInstance(InstanceInfo instance, Action action) throws IOException {
        Map<String, String> metadata = instance.getMetadata();
        metadata.put(this.actionMetadataKey, action.name());

        ServletContext servletContext = this.servletContext;
        String json = this.codecWrapper.encode(instance);
        String name = this.instanceNamePrefix + instance.getId();
        servletContext.setAttribute(name, json);
        // remove "action" metadata and attribute after replication
        metadata.remove(this.actionMetadataKey);
        servletContext.removeAttribute(name);
    }
}
