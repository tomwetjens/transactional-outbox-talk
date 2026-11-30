package com.example

import net.javacrumbs.shedlock.core.LockProvider
import net.javacrumbs.shedlock.provider.jdbctemplate.JdbcTemplateLockProvider
import net.javacrumbs.shedlock.spring.annotation.EnableSchedulerLock
import org.springframework.boot.autoconfigure.SpringBootApplication
import org.springframework.boot.runApplication
import org.springframework.context.annotation.Bean
import org.springframework.jdbc.core.JdbcTemplate
import org.springframework.kafka.annotation.EnableKafka
import org.springframework.scheduling.annotation.EnableScheduling


@SpringBootApplication
@EnableKafka
@EnableScheduling
@EnableSchedulerLock(defaultLockAtMostFor = "PT60S")
class ExampleApplication {

    @Bean
    fun lockProvider(jdbcTemplate: JdbcTemplate): LockProvider {
        return JdbcTemplateLockProvider(jdbcTemplate)
    }

}

fun main(args: Array<String>) {
    runApplication<ExampleApplication>(*args)
}
