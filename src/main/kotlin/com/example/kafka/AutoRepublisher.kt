package com.example.kafka

import net.javacrumbs.shedlock.spring.annotation.SchedulerLock
import org.springframework.modulith.events.IncompleteEventPublications
import org.springframework.modulith.events.ResubmissionOptions
import org.springframework.scheduling.annotation.Scheduled
import org.springframework.stereotype.Component

@Component
class AutoRepublisher(
    private val incompleteEventPublications: IncompleteEventPublications
) {

    @Scheduled(fixedDelay = 1000)
    @SchedulerLock(name = "republish")
    fun republish() {
        incompleteEventPublications.resubmitIncompletePublications(ResubmissionOptions.defaults())
    }

}