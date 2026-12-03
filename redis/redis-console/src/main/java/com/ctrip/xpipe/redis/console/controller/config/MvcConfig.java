package com.ctrip.xpipe.redis.console.controller.config;

import com.ctrip.xpipe.api.network.OfficeNetworkService;
import com.ctrip.xpipe.redis.console.config.ConsoleConfig;
import com.ctrip.xpipe.redis.console.service.ClusterService;
import com.ctrip.xpipe.redis.core.meta.MetaCache;
import com.ctrip.xpipe.spring.AbstractController;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.config.annotation.InterceptorRegistry;
import org.springframework.web.servlet.config.annotation.WebMvcConfigurer;


/**
 * @author wenchao.meng
 *         <p>
 *         Apr 06, 2017
 */
@Component
public class MvcConfig implements WebMvcConfigurer {

    @Autowired
    private MetaCache metaCache;

    @Autowired
    private ClusterService clusterService;

    @Autowired
    private ConsoleConfig config;


    @Override
    public void addInterceptors(InterceptorRegistry registry) {
        registry.addInterceptor(new LogInterceptor());
        registry.addInterceptor(new OfficeNetworkAccessInterceptor(config, OfficeNetworkService.DEFAULT))
                .addPathPatterns(AbstractController.API_PREFIX + "/**");
        registry.addInterceptor(new ClusterCheckInterceptor(metaCache, clusterService));
        if(config.disableDb()) {
            registry.addInterceptor(new DisableConsoleInterceptor());
        }
    }

}
