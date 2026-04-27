package com.yizhaoqi.smartpai.config;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.concurrent.ThreadPoolTaskExecutor;

@Configuration
public class AsyncExecutorConfig {

    @Bean(name = "chatMonitorExecutor")
    public ThreadPoolTaskExecutor chatMonitorExecutor() {
        ThreadPoolTaskExecutor executor = new ThreadPoolTaskExecutor();
        executor.setThreadNamePrefix("chat-monitor-");
        executor.setCorePoolSize(4); // 任务队列未达到队列容量时，最大可以同时运行的线程数
        executor.setMaxPoolSize(16); // 线程池最大线程数
        executor.setQueueCapacity(200);  // 任务队列容量
        executor.setAwaitTerminationSeconds(10); // 线程池关闭时，等待线程运行结束的时间
        executor.setWaitForTasksToCompleteOnShutdown(true); // 线程池关闭时，等待线程运行结束
        executor.initialize(); // 初始化
        return executor;
    }
}
